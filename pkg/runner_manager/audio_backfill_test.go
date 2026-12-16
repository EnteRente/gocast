package runner_manager

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"github.com/tum-dev/gocast/runner/config"
	"github.com/tum-dev/gocast/runner/pkg/actions"
	"github.com/tum-dev/gocast/runner/pkg/ffmpeg"
	"github.com/tum-dev/gocast/runner/pkg/ptr"
	"github.com/tum-dev/gocast/runner/protobuf"

	"github.com/TUM-Dev/gocast/dao"
	"github.com/TUM-Dev/gocast/model"
	"github.com/TUM-Dev/gocast/tools"
)

func backfillTestManager(t *testing.T, streams ...model.Stream) *Manager {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "archive.db")))
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	// SQLite cannot migrate Stream's MariaDB full-text indexes.
	require.NoError(t, db.Exec(`CREATE TABLE streams (id INTEGER PRIMARY KEY, deleted_at DATETIME,
		course_id INTEGER, recording BOOLEAN, live_now BOOLEAN, playlist_url TEXT, playlist_url_cam TEXT, playlist_url_pres TEXT)`).Error)
	require.NoError(t, db.AutoMigrate(&model.AudioRendition{}))
	for _, s := range streams {
		require.NoError(t, db.Exec("INSERT INTO streams VALUES (?, NULL, ?, ?, ?, ?, ?, ?)",
			s.ID, s.CourseID, s.Recording, s.LiveNow, s.PlaylistUrl, s.PlaylistUrlCAM, s.PlaylistUrlPRES).Error)
	}
	old := dao.DB
	dao.DB = db
	d := dao.NewStreamsDao()
	dao.DB = old
	return New(dao.DaoWrapper{StreamsDao: d})
}

func TestAudioBackfillInterruptAndResume(t *testing.T) {
	stream := model.Stream{
		Model: gorm.Model{ID: 1}, Recording: true,
		PlaylistUrl: "https://legacy.example/upload/playlist.m3u8", PlaylistUrlCAM: "https://edge.example/cam.m3u8",
	}
	m := backfillTestManager(t, stream)
	var report bytes.Buffer
	b := audioBackfill{
		AudioBackfillOptions: AudioBackfillOptions{Apply: true, Wait: 10 * time.Millisecond},
		streams:              m.dao.StreamsDao, log: slog.New(slog.NewJSONHandler(&report, nil)),
	}
	var jobs []model.AudioJob
	lostReply := errors.New("runner reply lost")
	b.dispatch = func(_ context.Context, job model.AudioJob) error {
		jobs = append(jobs, job)
		return lostReply // the runner may have accepted it
	}
	require.ErrorIs(t, b.run(t.Context()), lostReply)
	require.Len(t, jobs, 1)
	require.Equal(t, model.COMB, jobs[0].Version)
	require.ErrorIs(t, b.run(t.Context()), context.DeadlineExceeded)
	require.Len(t, jobs, 1, "resuming must wait for the pending generation before submitting another view")
	require.Contains(t, report.String(), jobs[0].Generation)

	// The operator verified that this runner lost its job. A targeted retry can
	// finish this generation without touching the camera or trusting a late reply.
	b.StreamID, b.RetryPending = stream.ID, jobs[0].Generation
	b.dispatch = func(ctx context.Context, job model.AudioJob) error {
		jobs = append(jobs, job)
		return b.streams.FinishAudioVOD(ctx, job, model.AudioAbsent, "")
	}
	require.NoError(t, b.run(t.Context()))
	require.Len(t, jobs, 2)
	require.NotEqual(t, jobs[0].Generation, jobs[1].Generation)
	require.ErrorContains(t, b.run(t.Context()), "no matching")
	require.NoError(t, b.streams.FinishAudioVOD(t.Context(), jobs[0], model.AudioReady, "obsolete"))
	b.RetryPending = ""
	require.NoError(t, b.run(t.Context()))
	require.Len(t, jobs, 3)
	require.Equal(t, model.CAM, jobs[2].Version)
}

func TestArchiveAudioPlayback(t *testing.T) {
	for _, tool := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is required", tool)
		}
	}
	const edge = "https://edge.example"
	oldStorage, oldEdge := config.Config.StoragePath, config.Config.EdgeServer
	storage := t.TempDir()
	config.Config.StoragePath, config.Config.EdgeServer = storage, edge
	t.Cleanup(func() { config.Config.StoragePath, config.Config.EdgeServer = oldStorage, oldEdge })
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	t.Cleanup(tools.SetJWTKeyForTest(key))

	videoDir := filepath.Join("7", protobuf.StreamVersion_STREAM_VERSION_COMBINED.String())
	silentDir := filepath.Join("7", protobuf.StreamVersion_STREAM_VERSION_CAMERA.String())
	brokenDir := filepath.Join("7", protobuf.StreamVersion_STREAM_VERSION_PRESENTATION.String())
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	fixture := func(dir string, audio bool) {
		t.Helper()
		require.NoError(t, os.MkdirAll(filepath.Join(storage, dir), 0o755))
		args := []string{"-v", "error", "-f", "lavfi", "-i", "color=s=64x48:r=5"}
		if audio {
			args = append(args, "-f", "lavfi", "-i", "sine", "-c:a", "aac")
		}
		args = append(args, "-y", "-t", "1", "-c:v", "libx264", "-f", "hls", filepath.Join(storage, dir, "playlist.m3u8"))
		out, err := exec.CommandContext(ctx, "ffmpeg", args...).CombinedOutput()
		require.NoError(t, err, "%s", out)
	}
	fixture(videoDir, true)
	fixture(silentDir, false)
	require.NoError(t, os.MkdirAll(filepath.Join(storage, brokenDir), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(storage, brokenDir, "playlist.m3u8"), []byte("damaged archive"), 0o644))
	stream := model.Stream{
		Model: gorm.Model{ID: 7}, CourseID: 5, Recording: true,
		PlaylistUrl: edge + "/vod/" + videoDir + "/playlist.m3u8", PlaylistUrlCAM: edge + "/vod/" + silentDir + "/playlist.m3u8",
		PlaylistUrlPRES: edge + "/vod/" + brokenDir + "/playlist.m3u8",
	}
	m := backfillTestManager(t, stream,
		model.Stream{Model: gorm.Model{ID: 8}, CourseID: 5, Recording: true, PlaylistUrl: "rtmp://unsupported/old"})
	var report bytes.Buffer
	b := audioBackfill{
		AudioBackfillOptions: AudioBackfillOptions{CourseID: 5, Wait: time.Minute},
		streams:              m.dao.StreamsDao, log: slog.New(slog.NewJSONHandler(&report, nil)),
	}
	require.NoError(t, b.run(ctx)) // dry run, no runner configured
	require.Contains(t, report.String(), `"would_queue":3`)
	require.Contains(t, report.String(), `"unsupported":1`)
	playlists, err := b.streams.GetAudioVODPlaylists(ctx, &stream)
	require.NoError(t, err)
	require.Empty(t, playlists)

	// Connect the runner action to the real manager and DAO in process. All
	// media and result notifications follow the same path as a dispatched job.
	var dispatched []model.StreamVersion
	b.dispatch = func(ctx context.Context, job model.AudioJob) error {
		dispatched = append(dispatched, job.Version)
		req := audioVODRequest(job)
		req.EdgeServer = ptr.Take(edge)
		notify := make(chan *protobuf.Notification, 1)
		action := actions.GenerateAudioVOD(req, func(ctx context.Context, req *protobuf.AudioVODJob) (string, error) {
			src, err := m.ResolveAudioVODSource(ctx, req)
			return src.GetPlaylistUrl(), err
		})
		actionErr := action(ctx, b.log, notify, nil, nil)
		select {
		case n := <-notify:
			_, err := m.Notify(ctx, n)
			return err
		default:
			return errors.Join(errors.New("runner did not report a result"), actionErr)
		}
	}
	b.Apply = true
	require.ErrorContains(t, b.run(ctx), "need attention")
	require.Equal(t, []model.StreamVersion{model.COMB, model.CAM, model.PRES}, dispatched)
	for _, outcome := range []string{"ready", "no_audio", "failed", "unsupported"} {
		require.Contains(t, report.String(), `"outcome":"`+outcome+`"`)
	}
	playlists, err = b.streams.GetAudioVODPlaylists(ctx, &stream)
	require.NoError(t, err)
	require.Len(t, playlists, 1)
	playlist := playlists[model.COMB]
	require.True(t, strings.HasPrefix(playlist, edge+"/vod/"))
	file := filepath.Join(storage, strings.TrimPrefix(playlist, edge+"/vod/"))
	probe, err := ffmpeg.Probe(ctx, file)
	require.NoError(t, err)
	require.Equal(t, "aac", probe.Codec("audio"))
	require.Empty(t, probe.Codec("video"))
	out, err := exec.CommandContext(ctx, "ffmpeg", "-v", "error", "-i", file, "-f", "null", "-").CombinedOutput()
	require.NoError(t, err, "%s", out)

	fixture(brokenDir, true)
	b.StreamID = stream.ID
	dispatched = nil
	require.NoError(t, b.run(ctx))
	require.Equal(t, []model.StreamVersion{model.PRES}, dispatched)
	dispatched = nil
	require.NoError(t, b.run(ctx))
	require.Empty(t, dispatched)
	playlists, err = b.streams.GetAudioVODPlaylists(ctx, &stream)
	require.NoError(t, err)
	require.Len(t, playlists, 2)
	require.Equal(t, playlist, playlists[model.COMB])
}
