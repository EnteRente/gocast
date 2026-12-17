package actions

import (
	"context"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tum-dev/gocast/runner/config"
	"github.com/tum-dev/gocast/runner/pkg/ffmpeg"
	"github.com/tum-dev/gocast/runner/protobuf"
)

// fakeFFmpeg puts an ffmpeg on PATH that records its arguments and exits with the given code.
func fakeFFmpeg(t *testing.T, exit string, writeSegment ...bool) (argsFile string) {
	t.Helper()
	dir := t.TempDir()
	argsFile = filepath.Join(dir, "args")
	script := "#!/bin/sh\necho \"$@\" > " + argsFile + "\n"
	if len(writeSegment) > 0 && writeSegment[0] {
		// the last argument is the playlist path, like a real ffmpeg that received data
		script += "for a; do last=$a; done\ntouch \"$(dirname \"$last\")/00000.ts\"\n"
	}
	script += "exit " + exit + "\n"
	if err := os.WriteFile(filepath.Join(dir, "ffmpeg"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return argsFile
}

func setStreamDirectory(t *testing.T) {
	t.Helper()
	previous := config.Config.SegmentPath
	t.Cleanup(func() { config.Config.SegmentPath = previous })
	// A space in the path catches splitting the playlist or segment pattern into multiple arguments.
	config.Config.SegmentPath = filepath.Join(t.TempDir(), "live segments")
}

func runStream(t *testing.T, d map[string]any) error {
	t.Helper()
	setStreamDirectory(t)
	setLiveAudio(t, false)
	d["streamID"] = uint64(1)
	d["streamVersion"] = "STREAM_VERSION_COMBINED"
	d["input"] = "rtmp://ingest/slug-1"
	notify := make(chan *protobuf.Notification, 8)
	return Stream(t.Context(), slog.New(slog.NewTextHandler(io.Discard, nil)), notify, d, testBroker())
}

func TestStreamDurationOnlyForScheduledSources(t *testing.T) {
	for _, self := range []bool{false, true} {
		args := fakeFFmpeg(t, "0")
		_ = runStream(t, map[string]any{"streamEnd": time.Now().Add(time.Hour), "selfStream": self})
		got, err := os.ReadFile(args)
		if err != nil {
			t.Fatal(err)
		}
		if has := strings.Contains(string(got), "-t "); has == self {
			t.Errorf("selfStream=%v: has -t = %v, args: %s", self, has, got)
		}
	}
}

func TestSelfStreamRetriesAfterScheduledEndWithinGrace(t *testing.T) {
	fakeFFmpeg(t, "1")
	err := runStream(t, map[string]any{
		"streamEnd":        time.Now().Add(-time.Minute),
		"selfStream":       true,
		selfStreamLastLive: time.Now().Add(-5 * time.Minute),
	})
	if err == nil || IsAbortingError(err) {
		t.Fatalf("want a retryable error while the publisher may come back, got %v", err)
	}
}

func TestSelfStreamEndsAfterScheduledEndOnceGraceIsOver(t *testing.T) {
	args := fakeFFmpeg(t, "1")
	err := runStream(t, map[string]any{
		"streamEnd":        time.Now().Add(-time.Hour),
		"selfStream":       true,
		selfStreamLastLive: time.Now().Add(-selfStreamGrace - time.Minute),
	})
	if err != nil {
		t.Fatalf("want nil, got %v", err)
	}
	if _, statErr := os.Stat(args); statErr == nil {
		t.Error("ffmpeg ran although the grace was over")
	}
}

func TestSelfStreamRetriesWhenPublisherDisconnectsBeforeEnd(t *testing.T) {
	fakeFFmpeg(t, "0")
	err := runStream(t, map[string]any{"streamEnd": time.Now().Add(time.Hour), "selfStream": true})
	if err == nil {
		t.Fatal("a clean ffmpeg exit before the end must be retried")
	}
}

func TestSelfStreamShortConnectionRefreshesGrace(t *testing.T) {
	fakeFFmpeg(t, "1", true)
	d := map[string]any{
		"streamEnd":        time.Now().Add(-time.Hour),
		"selfStream":       true,
		selfStreamLastLive: time.Now().Add(-selfStreamGrace + time.Minute),
	}
	if err := runStream(t, d); err == nil {
		t.Fatal("want a retryable error")
	}
	if got := d[selfStreamLastLive].(time.Time); time.Since(got) > time.Minute {
		t.Errorf("a connection that delivered segments did not refresh lastLive: %v ago", time.Since(got))
	}
}

func TestSelfStreamFailedConnectionKeepsLastLive(t *testing.T) {
	fakeFFmpeg(t, "1")
	last := time.Now().Add(-5 * time.Minute)
	d := map[string]any{"streamEnd": time.Now().Add(-time.Hour), "selfStream": true, selfStreamLastLive: last}
	_ = runStream(t, d)
	if got := d[selfStreamLastLive].(time.Time); !got.Equal(last) {
		t.Errorf("lastLive moved to %v without any data", got)
	}
}

func setLiveAudio(t *testing.T, enabled bool) {
	t.Helper()
	previous := config.Config.LiveAudioEnabled
	t.Cleanup(func() { config.Config.LiveAudioEnabled = previous })
	config.Config.LiveAudioEnabled = enabled
}

func TestLiveAudioFallback(t *testing.T) {
	dir := t.TempDir()
	output := strings.Fields("-c:v copy -c:a copy")
	setLiveAudio(t, false)
	primary := liveHLSOutput(testLogger(), dir, output)
	if slices.Contains(primary, "tee") {
		t.Fatal("live audio should be opt-in")
	}
	setLiveAudio(t, true)
	for _, opts := range []string{"", "-c:v copy -c:a copy -map 0", "-c:v copy -c:a copy -an"} {
		if got := liveHLSOutput(testLogger(), dir, strings.Fields(opts)); !slices.Equal(got, primary) {
			t.Errorf("changed HLS output for %q: %v", opts, got)
		}
	}
	if got := liveHLSOutput(testLogger(), dir+"|other", output); slices.Contains(got, "tee") {
		t.Error("unsafe path passed to tee")
	}
	if err := os.WriteFile(filepath.Join(dir, "audio"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got := liveHLSOutput(testLogger(), dir, output); !slices.Equal(got, primary) {
		t.Errorf("failed to fall back when audio directory is unavailable: %v", got)
	}
}

func liveAudioTestContext(t *testing.T) context.Context {
	t.Helper()
	for _, tool := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not available", tool)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestLiveAudioKeepsPrimary(t *testing.T) {
	setLiveAudio(t, true)
	for _, tc := range []struct {
		name       string
		videoOnly  bool
		blockAudio bool
	}{
		{name: "with audio"},
		{name: "video only", videoOnly: true},
		{name: "audio write fails", blockAudio: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := liveAudioTestContext(t)
			codecs := []string{"-c:v", "libx264", "-pix_fmt", "yuv420p", "-g", "10", "-c:a", "aac"}
			if tc.videoOnly {
				codecs = append(codecs, "-an")
			}
			input := makeUpload(t, "input.mp4", codecs...)
			dir := t.TempDir()
			output := strings.Fields("-c:v copy -c:a copy")
			args := []string{"-nostdin", "-y", "-v", "error", "-i", input}
			args = append(args, output...)
			args = append(args, liveHLSOutput(testLogger(), dir, output)...)
			if wroteSince(dir, time.Time{}) {
				t.Fatal("creating the audio directory refreshed the self-stream grace period")
			}
			audio := filepath.Join(dir, "audio")
			if tc.blockAudio {
				// Fail after setup to exercise FFmpeg's handling of an audio write error.
				if err := os.Remove(audio); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(audio, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if out, err := exec.CommandContext(ctx, "ffmpeg", args...).CombinedOutput(); err != nil {
				t.Fatalf("capture: %v (%s)", err, out)
			}
			primary, err := ffmpeg.Probe(ctx, filepath.Join(dir, "playlist.m3u8"))
			if err != nil || primary.Codec("video") != "h264" || primary.Duration() < 2.9 {
				t.Fatalf("incomplete primary recording: %v (%v)", primary, err)
			}
			if tc.videoOnly {
				if _, err := os.Stat(filepath.Join(audio, "playlist.m3u8")); !os.IsNotExist(err) {
					t.Errorf("video-only source produced an audio playlist: %v", err)
				}
				return
			}
			if primary.Codec("audio") != "aac" {
				t.Fatal("primary recording lost its audio")
			}
			if !tc.blockAudio {
				probe, err := ffmpeg.Probe(ctx, filepath.Join(audio, "playlist.m3u8"))
				if err != nil || probe.Codec("audio") != "aac" || probe.Codec("video") != "" {
					t.Fatalf("expected audio-only HLS: %v (%v)", probe, err)
				}
			}
		})
	}
}

func TestLiveAudioReconnect(t *testing.T) {
	ctx := liveAudioTestContext(t)
	setLiveAudio(t, true)
	setStreamDirectory(t)
	input := makeUpload(t, "input.mp4", "-c:v", "libx264", "-pix_fmt", "yuv420p", "-bf", "2", "-g", "10", "-c:a", "aac")
	data := map[string]any{
		"streamID":      uint64(1),
		"streamVersion": "STREAM_VERSION_COMBINED",
		"streamEnd":     time.Now().Add(time.Hour),
		"selfStream":    true,
		"input":         input,
	}
	notify := make(chan *protobuf.Notification, 2)
	segments := make(map[string]int)
	for attempt := 1; attempt <= 2; attempt++ {
		err := Stream(ctx, testLogger(), notify, data, testBroker())
		if err == nil || IsAbortingError(err) {
			t.Fatalf("want a retryable disconnect, got %v", err)
		}
		if len(notify) != 1 {
			t.Fatalf("got %d notifications, want one stream start", len(notify))
		}
		if url := (<-notify).GetStreamStart().GetUrl(); !strings.HasSuffix(url, "/1/STREAM_VERSION_COMBINED/playlist.m3u8") {
			t.Fatalf("changed live URL: %q", url)
		}
		dir := data["recordingDir"].(string)
		video := filepath.Join(dir, "playlist.m3u8")
		audio := filepath.Join(dir, "audio", "playlist.m3u8")
		for _, file := range []string{video, audio} {
			b, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			playlist := string(b)
			count := strings.Count(playlist, "#EXTINF:")
			if !strings.Contains(playlist, "#EXT-X-PLAYLIST-TYPE:EVENT") || !strings.Contains(playlist, "#EXT-X-ENDLIST") ||
				count <= segments[file] {
				t.Fatalf("unexpected playlist after connection %d: %s", attempt, playlist)
			}
			segments[file] = count
		}
		// Audio frames and video keyframes cut segments at different times.
		// Compare the encoded audio and its presentation timestamps across the whole event.
		if liveAudioPackets(ctx, t, video) != liveAudioPackets(ctx, t, audio) {
			t.Fatalf("audio packets or timestamps differ after connection %d", attempt)
		}
	}
}

func liveAudioPackets(ctx context.Context, t *testing.T, file string) string {
	t.Helper()
	out, err := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-select_streams", "a:0",
		"-show_packets", "-show_data_hash", "sha256", "-show_entries", "packet=pts,data_hash:packet_side_data=",
		"-of", "compact=p=0:nk=1", file).Output()
	if err != nil || len(out) == 0 {
		t.Fatalf("missing audio packets in %s: %v", file, err)
	}
	return string(out)
}
