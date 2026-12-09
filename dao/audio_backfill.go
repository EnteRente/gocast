package dao

import (
	"bytes"
	"context"
	"errors"
	"uuid"

	"gorm.io/gorm"

	"github.com/TUM-Dev/gocast/model"
)

// AudioUnsupported is a scan result for missing or non-HTTP(S) sources.
// It is never written to the rendition table.
const AudioUnsupported model.AudioState = "unsupported"

const audioBackfillPageSize = 100

type AudioBackfillView struct {
	model.AudioJob
	State  model.AudioState
	source AudioSource
}

func (v AudioBackfillView) withRendition(row model.AudioRendition) AudioBackfillView {
	v.State, v.Generation = "", ""
	if bytes.Equal(row.SourceKey, audioSourceKey(v.source.PlaylistURL)) {
		v.Generation = row.Generation
		if row.PlaylistURL != "" {
			// A manual retry may have failed while the published playlist is still usable.
			v.State = model.AudioReady
			return v
		}
		if row.State != model.AudioReady {
			v.State = row.State
		}
	}
	if _, ok := v.source.HTTPURL(); !ok {
		v.State = AudioUnsupported
	}
	return v
}

// AudioBackfillPage reads all views of each selected stream together, so a
// stream-ID cursor never skips the camera or presentation at a page boundary.
func (d streamsDao) AudioBackfillPage(ctx context.Context, courseID, streamID, afterID uint) ([]AudioBackfillView, error) {
	db := d.db.WithContext(ctx)
	query := db.Model(&model.Stream{}).Select("id, course_id, playlist_url, playlist_url_cam, playlist_url_pres").
		Where("recording = ? AND live_now = ? AND id > ?", true, false, afterID)
	if courseID != 0 {
		query = query.Where("course_id = ?", courseID)
	}
	if streamID != 0 {
		query = query.Where("id = ?", streamID)
	}
	var streams []model.Stream
	if err := query.Order("id").Limit(audioBackfillPageSize).Find(&streams).Error; err != nil || len(streams) == 0 {
		return nil, err
	}
	ids := make([]uint, 0, len(streams))
	for i := range streams {
		ids = append(ids, streams[i].ID)
	}
	var rows []model.AudioRendition
	if err := db.Where("stream_id IN ?", ids).Find(&rows).Error; err != nil {
		return nil, err
	}
	type viewKey struct {
		id      uint
		version model.StreamVersion
	}
	renditions := make(map[viewKey]model.AudioRendition, len(rows))
	for _, row := range rows {
		renditions[viewKey{row.StreamID, row.Version}] = row
	}

	var views []AudioBackfillView
	for i := range streams {
		s := &streams[i]
		if s.PlaylistUrl == "" && s.PlaylistUrlCAM == "" && s.PlaylistUrlPRES == "" {
			views = append(views, AudioBackfillView{AudioJob: model.AudioJob{StreamID: s.ID}, State: AudioUnsupported})
			continue
		}
		for _, src := range []struct {
			version model.StreamVersion
			url     string
		}{{model.COMB, s.PlaylistUrl}, {model.CAM, s.PlaylistUrlCAM}, {model.PRES, s.PlaylistUrlPRES}} {
			if src.url != "" {
				view := AudioBackfillView{
					AudioJob: model.AudioJob{StreamID: s.ID, Version: src.version},
					source:   AudioSource{CourseID: s.CourseID, PlaylistURL: src.url},
				}
				views = append(views, view.withRendition(renditions[viewKey{s.ID, src.version}]))
			}
		}
	}
	return views, nil
}

// ClaimAudioBackfill compares the scan with the locked source. Another pass,
// an admin request, or a VOD publication can all win the race to this view.
// Only an explicitly identified pending generation may be superseded.
func (d streamsDao) ClaimAudioBackfill(ctx context.Context, view AudioBackfillView, retryPending string) (*model.AudioJob, error) {
	if retryPending != "" {
		if view.State != model.AudioPending || view.Generation != retryPending {
			return nil, nil
		}
	} else if view.State != "" && view.State != model.AudioFailed {
		return nil, nil
	}
	job := model.AudioJob{StreamID: view.StreamID, Version: view.Version, Generation: uuid.NewV4().String()}
	var claimed *model.AudioJob
	err := d.withAudioSource(ctx, job, true, func(tx *gorm.DB, source AudioSource) error {
		if source != view.source {
			return nil
		}
		key := audioSourceKey(source.PlaylistURL)
		row, err := lockRendition(tx, job.StreamID, job.Version, key)
		if err != nil {
			return err
		}
		if view.withRendition(row) != view {
			return nil
		}
		claimed = &job
		return queueAudio(tx, row, key, job)
	})
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return claimed, nil
}
