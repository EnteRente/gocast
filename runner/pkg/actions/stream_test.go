package actions

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tum-dev/gocast/runner/config"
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
