package dao

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"

	"github.com/TUM-Dev/gocast/model"
)

// SQLite can't migrate the full stream model's MySQL FULLTEXT indexes.
type audioTestStream struct {
	gorm.Model
	CourseID                                     uint
	PlaylistUrl, PlaylistUrlCAM, PlaylistUrlPRES string
	Recording, LiveNow, Private                  bool
}

// TEST_MYSQL_DSN also exercises the row locks on MariaDB using uniquely prefixed tables.
func audioTestDAO(t *testing.T) (streamsDao, *gorm.DB) {
	t.Helper()
	var dialect gorm.Dialector = sqlite.Open(filepath.Join(t.TempDir(), "audio.db"))
	opts := &gorm.Config{}
	dsn := os.Getenv("TEST_MYSQL_DSN")
	if dsn != "" {
		dialect = mysql.Open(dsn)
		opts.NamingStrategy = schema.NamingStrategy{TablePrefix: fmt.Sprintf("audio_%d_", time.Now().UnixNano())}
	}
	db, err := gorm.Open(dialect, opts)
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	table := db.NamingStrategy.TableName("Stream")
	if dsn == "" {
		sqlDB.SetMaxOpenConns(1) // SQLite serializes writers.
	} else {
		t.Cleanup(func() {
			require.NoError(t, db.Migrator().DropTable(&model.RetiredVODRevision{}, &model.AudioRendition{}, table))
		})
	}
	streams := db.Table(table).Session(&gorm.Session{})
	require.NoError(t, streams.AutoMigrate(&audioTestStream{}))
	require.NoError(t, db.AutoMigrate(&model.AudioRendition{}, &model.RetiredVODRevision{}))
	return streamsDao{db: db}, streams
}

func TestAudioVODResults(t *testing.T) {
	d, streams := audioTestDAO(t)
	ctx := t.Context()
	require.NoError(t, streams.Create(&audioTestStream{Model: gorm.Model{ID: 1}, CourseID: 7, Recording: true,
		PlaylistUrl: "combined", PlaylistUrlCAM: "camera", PlaylistUrlPRES: "presentation"}).Error)
	for v, playlist := range map[model.StreamVersion]string{model.COMB: "combined", model.CAM: "camera", model.PRES: "presentation"} {
		job := model.AudioJob{StreamID: 1, Version: v, Generation: "first"}
		require.NoError(t, d.BeginAudioVOD(ctx, job))
		got, err := d.ResolveAudioVOD(ctx, job)
		require.NoError(t, err)
		require.Equal(t, AudioSource{CourseID: 7, PlaylistURL: playlist}, got)
		require.NoError(t, d.FinishAudioVOD(ctx, job, model.AudioReady, "audio/"+playlist))
		// A second runner finishing the same job can't replace the first result.
		require.NoError(t, d.BeginAudioVOD(ctx, job))
		require.NoError(t, d.FinishAudioVOD(ctx, job, model.AudioReady, "duplicate"))
		var row model.AudioRendition
		require.NoError(t, d.db.First(&row, "stream_id = ? AND version = ?", 1, v).Error)
		require.Equal(t, "audio/"+playlist, row.PlaylistURL)
		require.Equal(t, model.AudioReady, row.State)

		job.Generation = "retry"
		require.NoError(t, d.BeginAudioVOD(ctx, job))
		require.NoError(t, d.FinishAudioVOD(ctx, job, model.AudioFailed, ""))
		require.NoError(t, d.db.First(&row).Error)
		require.Equal(t, "audio/"+playlist, row.PlaylistURL)
		require.Equal(t, model.AudioFailed, row.State)

		job.Generation = "silent"
		require.NoError(t, d.BeginAudioVOD(ctx, job))
		require.NoError(t, d.FinishAudioVOD(ctx, job, model.AudioAbsent, ""))
		require.NoError(t, d.db.First(&row).Error)
		require.Empty(t, row.PlaylistURL)
		require.Equal(t, model.AudioAbsent, row.State)
	}
}

func saveTestVOD(ctx context.Context, d streamsDao, id uint, version model.StreamVersion, playlist, revision string, private bool) error {
	_, err := d.SaveVODSource(ctx, id, version, playlist, revision, private)
	return err
}

func TestPublishedVODQueuesAudio(t *testing.T) {
	d, streams := audioTestDAO(t)
	ctx := t.Context()
	stream := audioTestStream{LiveNow: true}
	require.NoError(t, streams.Create(&stream).Error)
	publish := func(revision string) *model.AudioJob {
		t.Helper()
		job, err := d.SaveVODSource(ctx, stream.ID, model.CAM, "camera", revision, false)
		require.NoError(t, err)
		return job
	}

	first := publish("first")
	require.Equal(t, &model.AudioJob{StreamID: stream.ID, Version: model.CAM, Generation: "first"}, first)
	require.Equal(t, first, publish("first"))
	// Another view is still live. The published camera view is already usable.
	require.ErrorIs(t, d.BeginAudioVOD(ctx, *first), gorm.ErrRecordNotFound)
	source, err := d.ResolveAudioVOD(ctx, *first)
	require.NoError(t, err)
	require.Equal(t, "camera", source.PlaylistURL)
	require.NoError(t, d.FinishAudioVOD(ctx, *first, model.AudioReady, "first-audio"))
	require.Nil(t, publish("first"))

	next := publish("replacement")
	require.Equal(t, &model.AudioJob{StreamID: stream.ID, Version: model.CAM, Generation: "replacement"}, next)
	require.NoError(t, d.FinishAudioVOD(ctx, *first, model.AudioReady, "delayed-audio"))
	require.NoError(t, d.FinishAudioVOD(ctx, *next, model.AudioAbsent, ""))
	require.Nil(t, publish("replacement"))
	playlists, err := d.GetAudioVODPlaylists(ctx, &model.Stream{Model: stream.Model, PlaylistUrlCAM: "camera"})
	require.NoError(t, err)
	require.Empty(t, playlists)
	require.NoError(t, streams.First(&stream, stream.ID).Error)
	require.Equal(t, "camera", stream.PlaylistUrlCAM)

	legacy := publish("")
	require.NotNil(t, legacy)
	require.NotEmpty(t, legacy.Generation)
	require.NotEqual(t, legacy, publish(""))
}

func TestAudioVODReplacementAndDeletion(t *testing.T) {
	d, streams := audioTestDAO(t)
	ctx := t.Context()
	require.NoError(t, streams.Create(&audioTestStream{Model: gorm.Model{ID: 1}, PlaylistUrlPRES: "slides"}).Error)
	require.NoError(t, saveTestVOD(ctx, d, 1, model.CAM, "camera", "v1", true))
	require.NoError(t, streams.Create(&audioTestStream{Model: gorm.Model{ID: 2}, PlaylistUrl: "camera", Recording: true}).Error)
	camera := model.AudioJob{StreamID: 1, Version: model.CAM, Generation: "camera-job"}
	slides := model.AudioJob{StreamID: 1, Version: model.PRES, Generation: "slides-job"}
	copyJob := model.AudioJob{StreamID: 2, Version: model.COMB, Generation: "copy-job"}
	for _, job := range []model.AudioJob{camera, slides, copyJob} {
		require.NoError(t, d.BeginAudioVOD(ctx, job))
	}
	require.NoError(t, d.FinishAudioVOD(ctx, camera, model.AudioReady, "old audio"))
	// Redelivery can arrive after an administrator has already generated the audio.
	require.NoError(t, saveTestVOD(ctx, d, 1, model.CAM, "camera", "v1", false))
	var cameraRow model.AudioRendition
	require.NoError(t, d.db.First(&cameraRow, "stream_id = ? AND version = ?", 1, model.CAM).Error)
	require.Equal(t, "old audio", cameraRow.PlaylistURL)

	camera.Generation = "queued-before-replacement"
	require.NoError(t, d.BeginAudioVOD(ctx, camera))
	done := make(chan error, 1)
	go func() { done <- d.FinishAudioVOD(ctx, copyJob, model.AudioReady, "racing audio") }()
	replaced := saveTestVOD(ctx, d, 1, model.CAM, "camera", "v2", false)
	require.NoError(t, <-done)
	require.NoError(t, replaced)
	for _, job := range []model.AudioJob{camera, copyJob} {
		_, err := d.ResolveAudioVOD(ctx, job)
		require.ErrorIs(t, err, gorm.ErrRecordNotFound)
		require.NoError(t, d.FinishAudioVOD(ctx, job, model.AudioReady, "late audio"))
		var row model.AudioRendition
		require.NoError(t, d.db.First(&row, "stream_id = ? AND version = ?", job.StreamID, job.Version).Error)
		require.Empty(t, row.PlaylistURL)
	}
	_, err := d.ResolveAudioVOD(ctx, slides)
	require.NoError(t, err)
	var stream audioTestStream
	require.NoError(t, streams.First(&stream, 1).Error)
	require.True(t, stream.Private)
	require.Equal(t, "slides", stream.PlaylistUrlPRES)

	require.NoError(t, streams.Delete(&stream).Error)
	require.NoError(t, d.FinishAudioVOD(ctx, slides, model.AudioReady, "deleted"))
	var row model.AudioRendition
	require.NoError(t, d.db.First(&row, "stream_id = ? AND version = ?", 1, model.PRES).Error)
	require.Empty(t, row.PlaylistURL)
	_, err = d.ResolveAudioVOD(ctx, slides)
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)
}

func TestSaveVODSourceKeepsStreamVisibility(t *testing.T) {
	d, streams := audioTestDAO(t)
	for _, tc := range []struct {
		name            string
		stream          audioTestStream
		courseIsPrivate bool
	}{
		{"already private before the first recording", audioTestStream{Private: true}, false},
		{"already public when another version arrives", audioTestStream{Recording: true}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, streams.Create(&tc.stream).Error)
			require.NoError(t, saveTestVOD(t.Context(), d, tc.stream.ID, model.COMB, "video", "v1", tc.courseIsPrivate))
			var saved audioTestStream
			require.NoError(t, streams.First(&saved, tc.stream.ID).Error)
			require.Equal(t, tc.stream.Private, saved.Private)
			require.True(t, saved.Recording)
		})
	}
}

func TestSaveVODSourceIgnoresSupersededRetry(t *testing.T) {
	const original = "edge/camera/playlist.m3u8"
	for _, tc := range []struct {
		name          string
		publisher     uint
		playlist      string
		finalRevision string
	}{
		{"same playlist", 1, original, "third"},
		{"moved playlist", 1, "edge/new/playlist.m3u8", "third"},
		{"shared playlist replaced by a copy", 2, original, "third"},
		{"replacement from an older runner", 1, original, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, streams := audioTestDAO(t)
			ctx := t.Context()
			require.NoError(t, streams.Create(&[]audioTestStream{
				{Model: gorm.Model{ID: 1}},
				{Model: gorm.Model{ID: 2}, Recording: true, PlaylistUrlCAM: original},
			}).Error)
			require.NoError(t, saveTestVOD(ctx, d, 1, model.CAM, original, "first", false))
			require.NoError(t, saveTestVOD(ctx, d, tc.publisher, model.CAM, tc.playlist, "second", false))
			require.NoError(t, saveTestVOD(ctx, d, tc.publisher, model.CAM, tc.playlist, tc.finalRevision, false))
			job := model.AudioJob{StreamID: 1, Version: model.CAM, Generation: "current"}
			require.NoError(t, d.BeginAudioVOD(ctx, job))
			require.NoError(t, d.FinishAudioVOD(ctx, job, model.AudioReady, "current audio"))
			job.Generation = "queued"
			require.NoError(t, d.BeginAudioVOD(ctx, job))
			if tc.finalRevision != "" {
				require.NoError(t, saveTestVOD(ctx, d, tc.publisher, model.CAM, tc.playlist, tc.finalRevision, false))
			}

			err := saveTestVOD(ctx, d, 1, model.CAM, original, "first", false)
			var current model.AudioRendition
			require.NoError(t, d.db.First(&current, "stream_id = ? AND version = ?", 1, model.CAM).Error)
			require.Equal(t, "current audio", current.PlaylistURL)
			source, resolveErr := d.ResolveAudioVOD(ctx, job)
			require.NoError(t, resolveErr)
			require.Equal(t, tc.playlist, source.PlaylistURL)
			require.ErrorIs(t, err, ErrRetiredVODRevision)
		})
	}
}

func TestGetAudioVODPlaylists(t *testing.T) {
	d, streams := audioTestDAO(t)
	ctx := t.Context()
	stream := model.Stream{Model: gorm.Model{ID: 1}, Recording: true, PlaylistUrlCAM: "camera", PlaylistUrlPRES: "presentation"}
	require.NoError(t, streams.Create(&audioTestStream{Model: stream.Model, Recording: true,
		PlaylistUrlCAM: stream.PlaylistUrlCAM, PlaylistUrlPRES: stream.PlaylistUrlPRES}).Error)
	check := func(want map[model.StreamVersion]string) {
		t.Helper()
		got, err := d.GetAudioVODPlaylists(ctx, &stream)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	empty := map[model.StreamVersion]string{}
	check(empty)
	cam := model.AudioJob{StreamID: stream.ID, Version: model.CAM, Generation: "first"}
	pres := model.AudioJob{StreamID: stream.ID, Version: model.PRES, Generation: "first"}
	require.NoError(t, d.BeginAudioVOD(ctx, cam))
	require.NoError(t, d.BeginAudioVOD(ctx, pres))
	require.NoError(t, d.FinishAudioVOD(ctx, pres, model.AudioAbsent, ""))
	check(empty)

	published := map[model.StreamVersion]string{model.CAM: "camera-audio"}
	require.NoError(t, d.FinishAudioVOD(ctx, cam, model.AudioReady, "camera-audio"))
	check(published)
	cam.Generation = "retry"
	require.NoError(t, d.BeginAudioVOD(ctx, cam))
	check(published)
	require.NoError(t, d.FinishAudioVOD(ctx, cam, model.AudioFailed, ""))
	check(published)

	stream.ID = 2
	check(empty)
	stream.ID, stream.PlaylistUrlCAM = 1, "replacement"
	check(empty)
}
