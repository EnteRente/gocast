package runner

import (
	"context"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"

	"github.com/tum-dev/gocast/runner/config"
	"github.com/tum-dev/gocast/runner/pkg/actions"
	"github.com/tum-dev/gocast/runner/pkg/ffmpeg"
	"github.com/tum-dev/gocast/runner/pkg/metrics"
	"github.com/tum-dev/gocast/runner/pkg/ptr"
	"github.com/tum-dev/gocast/runner/protobuf"
)

type audioFollowupManager struct {
	protobuf.RunnerManagerServiceClient
	source  string
	results chan *protobuf.AudioVODFinishedNotification
}

func (m *audioFollowupManager) Notify(_ context.Context, n *protobuf.Notification, _ ...grpc.CallOption) (*protobuf.NotificationResponse, error) {
	reply := &protobuf.NotificationResponse{}
	if vod := n.GetVodReady(); vod != nil && vod.GetUrl() == m.source {
		reply.GenerateAudio = &protobuf.AudioVODJob{
			StreamId: vod.GetStream().Id, Version: vod.StreamVersion, Generation: vod.SourceRevision,
		}
	}
	if result := n.GetAudioVodFinished(); result != nil {
		m.results <- result
	}
	return reply, nil
}

func (m *audioFollowupManager) ResolveAudioVODSource(context.Context, *protobuf.AudioVODJob, ...grpc.CallOption) (*protobuf.AudioVODSource, error) {
	return &protobuf.AudioVODSource{PlaylistUrl: ptr.Take(m.source)}, nil
}

func TestAutomaticAudioForRecordingAndReplacement(t *testing.T) {
	for _, tool := range []string{"ffprobe", "ffmpeg"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is required", tool)
		}
	}
	storage, edge := config.Config.StoragePath, config.Config.EdgeServer
	config.Config.StoragePath, config.Config.EdgeServer = t.TempDir(), "http://edge.test"
	t.Cleanup(func() { config.Config.StoragePath, config.Config.EdgeServer = storage, edge })
	version := protobuf.StreamVersion_STREAM_VERSION_CAMERA.String()
	source := config.Config.EdgeServer + "/vod/7/" + version + "/playlist.m3u8"
	manager := &audioFollowupManager{source: source, results: make(chan *protobuf.AudioVODFinishedNotification, 2)}
	r := newManagerTestRunner(t, manager)
	r.Metrics = &metrics.Broker{ConvertingProgresses: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "converting"}, []string{"stream_id"})}
	r.notifications = make(chan *protobuf.Notification)
	go r.handleNotifications(t.Context())
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	run := func(action actions.Action, data map[string]any) *protobuf.AudioVODFinishedNotification {
		t.Helper()
		data["streamID"], data["streamVersion"] = uint64(7), version
		id := r.RunAction([]actions.Action{action}, nil, data, r.log)
		select {
		case result := <-manager.results:
			if result.GetJob().GetGeneration() != id {
				t.Fatalf("audio generation %q for video job %q", result.GetJob().GetGeneration(), id)
			}
			assertIdle(t, waitIdleAsync(r))
			return result
		case <-ctx.Done():
			t.Fatal("timed out waiting for the published video's audio result")
			return nil
		}
	}
	recording := t.TempDir()
	videoInput := []string{"-v", "error", "-f", "lavfi", "-i", "color=s=64x48:r=5"}
	recordInput := append([]string{}, videoInput...)
	recordInput = append(recordInput, "-f", "lavfi", "-i", "sine", "-t", "1", "-c:v", "libx264", "-c:a", "aac", "-f", "hls", filepath.Join(recording, "playlist.m3u8"))
	if out, err := exec.CommandContext(ctx, "ffmpeg", recordInput...).CombinedOutput(); err != nil {
		t.Fatalf("recording fixture: %v: %s", err, out)
	}
	result := run(actions.MkVOD, map[string]any{"recordingDir": recording})
	audio := filepath.Join(config.Config.StoragePath, strings.TrimPrefix(result.GetPlaylistUrl(), config.Config.EdgeServer+"/vod/"))
	probe, err := ffmpeg.Probe(ctx, audio)
	if err != nil || probe.Codec("audio") != "aac" || probe.Codec("video") != "" {
		t.Fatalf("expected AAC-only playlist at %q: %v", result.GetPlaylistUrl(), err)
	}

	upload := filepath.Join(t.TempDir(), "silent.mp4")
	if out, err := exec.CommandContext(ctx, "ffmpeg", append(videoInput, "-t", "1", "-c:v", "libx264", upload)...).CombinedOutput(); err != nil {
		t.Fatalf("upload fixture: %v: %s", err, out)
	}
	if result := run(actions.ImportVOD, map[string]any{"uploadPath": upload}); result.GetNoAudio() == nil {
		t.Fatalf("silent replacement reported %v", result)
	}
	probe, err = ffmpeg.Probe(ctx, filepath.Join(config.Config.StoragePath, "7", version, "playlist.m3u8"))
	if err != nil || probe.Codec("video") != "h264" || probe.Codec("audio") != "" {
		t.Fatalf("expected playable silent replacement at %q: %v", source, err)
	}
}
