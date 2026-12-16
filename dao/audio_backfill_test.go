package dao

import (
	"testing"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/TUM-Dev/gocast/model"
)

func TestAudioBackfillPages(t *testing.T) {
	d, streams := audioTestDAO(t)
	ctx := t.Context()
	const source = "https://archive.example.org/old.mp4/playlist.m3u8"
	records := make([]audioTestStream, audioBackfillPageSize+1)
	for i := range records {
		records[i] = audioTestStream{Model: gorm.Model{ID: uint(i + 1)}, CourseID: 8, Recording: true, PlaylistUrlCAM: source}
	}
	last := &records[audioBackfillPageSize-1]
	last.PlaylistUrl, last.PlaylistUrlPRES = source, "rtmp://archive/old"
	require.NoError(t, streams.CreateInBatches(records, 25).Error)
	other := []audioTestStream{
		{CourseID: 3, Recording: true}, // recording with no known source
		{CourseID: 3, Recording: true, LiveNow: true, PlaylistUrl: source},
		{CourseID: 3, PlaylistUrl: source},
		{CourseID: 3, Recording: true, PlaylistUrl: source},
	}
	require.NoError(t, streams.Create(&other).Error)
	require.NoError(t, streams.Delete(&other[3]).Error)

	page, err := d.AudioBackfillPage(ctx, 8, 0, 0)
	require.NoError(t, err)
	require.Len(t, page, audioBackfillPageSize+2)
	boundary := page[len(page)-3:]
	require.Equal(t, []model.StreamVersion{model.COMB, model.CAM, model.PRES},
		[]model.StreamVersion{boundary[0].Version, boundary[1].Version, boundary[2].Version})
	require.Equal(t, AudioUnsupported, boundary[2].State)
	require.Equal(t, last.ID, boundary[2].StreamID)
	page, err = d.AudioBackfillPage(ctx, 8, 0, last.ID)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, records[audioBackfillPageSize].ID, page[0].StreamID)
	page, err = d.AudioBackfillPage(ctx, 3, 0, 0)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, other[0].ID, page[0].StreamID)
	require.Equal(t, AudioUnsupported, page[0].State)
	require.Empty(t, page[0].Version)
	var count int64
	require.NoError(t, d.db.Model(&model.AudioRendition{}).Count(&count).Error)
	require.Zero(t, count)
}

func TestClaimAudioBackfill(t *testing.T) {
	d, streams := audioTestDAO(t)
	ctx := t.Context()
	const playlist = "https://edge/vod/original/playlist.m3u8"
	s := audioTestStream{Recording: true, PlaylistUrlCAM: playlist, CourseID: 2}
	require.NoError(t, streams.Create(&s).Error)
	view := func() AudioBackfillView {
		t.Helper()
		p, err := d.AudioBackfillPage(ctx, 0, s.ID, 0)
		require.NoError(t, err)
		require.Len(t, p, 1)
		return p[0]
	}
	old := view()
	require.NoError(t, streams.Where("id = ?", s.ID).Update("course_id", 9).Error)
	got, err := d.ClaimAudioBackfill(ctx, old, "")
	require.NoError(t, err)
	require.Nil(t, got)
	old = view()
	type result struct {
		job *model.AudioJob
		err error
	}
	wins := make(chan result, 2)
	for range 2 {
		go func() {
			job, err := d.ClaimAudioBackfill(ctx, old, "")
			wins <- result{job, err}
		}()
	}
	var jobs []model.AudioJob
	for range 2 {
		r := <-wins
		require.NoError(t, r.err)
		if r.job != nil {
			jobs = append(jobs, *r.job)
		}
	}
	require.Len(t, jobs, 1)
	pending := view()
	require.Equal(t, jobs[0], pending.AudioJob)
	got, err = d.ClaimAudioBackfill(ctx, pending, "wrong generation")
	require.NoError(t, err)
	require.Nil(t, got)
	retry, err := d.ClaimAudioBackfill(ctx, pending, jobs[0].Generation)
	require.NoError(t, err)
	require.NotNil(t, retry)
	require.NotEqual(t, jobs[0].Generation, retry.Generation)
	require.NoError(t, d.FinishAudioVOD(ctx, jobs[0], model.AudioReady, "late"))
	require.Equal(t, model.AudioPending, view().State)
	require.NoError(t, d.FinishAudioVOD(ctx, *retry, model.AudioFailed, ""))
	failed := view()
	require.Equal(t, model.AudioFailed, failed.State)

	replacement, err := d.SaveVODSource(ctx, s.ID, model.CAM, playlist, "replacement", false)
	require.NoError(t, err)
	require.NotNil(t, replacement)
	got, err = d.ClaimAudioBackfill(ctx, failed, "")
	require.NoError(t, err)
	require.Nil(t, got)
	require.NoError(t, d.FinishAudioVOD(ctx, *replacement, model.AudioReady, "replacement-audio"))
	manual := model.AudioJob{StreamID: s.ID, Version: model.CAM, Generation: "manual"}
	require.NoError(t, d.BeginAudioVOD(ctx, manual))
	require.NoError(t, d.FinishAudioVOD(ctx, manual, model.AudioFailed, ""))
	require.Equal(t, model.AudioReady, view().State)
	// An archive edit can change the stored URL without issuing VODReady.
	require.NoError(t, streams.Where("id = ?", s.ID).Update("playlist_url_cam", playlist+"?new=1").Error)
	require.Empty(t, view().State)
}
