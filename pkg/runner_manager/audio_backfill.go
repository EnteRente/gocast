package runner_manager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/TUM-Dev/gocast/dao"
	"github.com/TUM-Dev/gocast/model"
)

type AudioBackfillOptions struct {
	CourseID, StreamID uint
	Apply              bool
	Wait               time.Duration
	RetryPending       string
}

type audioBackfill struct {
	AudioBackfillOptions
	streams  dao.StreamsDao
	dispatch func(context.Context, model.AudioJob) error
	log      *slog.Logger
	attempts int
}

func (m *Manager) BackfillAudio(ctx context.Context, opts AudioBackfillOptions) error {
	b := audioBackfill{AudioBackfillOptions: opts, streams: m.dao.StreamsDao, dispatch: m.dispatchAudioVOD, log: m.logger}
	return b.run(ctx)
}

func (b *audioBackfill) run(ctx context.Context) error {
	counts := make(map[string]int)
	b.attempts = 0
	defer func() {
		b.log.Info("audio backfill summary", "dry_run", !b.Apply, "dispatch_attempts", b.attempts, "outcomes", counts)
	}()
	var after uint
	for {
		page, err := b.streams.AudioBackfillPage(ctx, b.CourseID, b.StreamID, after)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			break
		}
		for _, view := range page {
			after = view.StreamID
			if b.RetryPending != "" && (view.State != model.AudioPending || view.Generation != b.RetryPending) {
				continue
			}
			outcome, err := b.process(ctx, view)
			counts[outcome]++
			b.log.Info("audio backfill view", "stream", view.StreamID, "version", view.Version, "outcome", outcome)
			if err != nil {
				return fmt.Errorf("stream %d %s: %w", view.StreamID, view.Version, err)
			}
		}
	}
	if len(counts) == 0 && b.RetryPending != "" {
		return fmt.Errorf("no matching pending generation for stream %d", b.StreamID)
	}
	if len(counts) == 0 && b.StreamID != 0 {
		return errors.New("no matching recorded view")
	}
	if b.Apply && counts["failed"]+counts["unsupported"]+counts["changed"] > 0 {
		return errors.New("see the backfill report for recording views that need attention")
	}
	return nil
}

func (b *audioBackfill) process(ctx context.Context, view dao.AudioBackfillView) (string, error) {
	switch view.State {
	case model.AudioReady:
		return "already_ready", nil
	case model.AudioAbsent, dao.AudioUnsupported:
		return string(view.State), nil
	}
	job := view.AudioJob
	if view.State == model.AudioPending && b.RetryPending == "" {
		b.log.Info("existing audio job", "stream", job.StreamID, "version", job.Version, "generation", job.Generation)
		if !b.Apply {
			return "pending", nil
		}
	} else {
		if !b.Apply {
			if view.State == model.AudioFailed {
				return "would_retry", nil
			}
			return "would_queue", nil
		}
		claimed, err := b.streams.ClaimAudioBackfill(ctx, view, b.RetryPending)
		if err != nil {
			return "claim_error", err
		}
		if claimed == nil {
			return "changed", nil
		}
		job = *claimed
		b.attempts++
		b.log.Info("dispatching archive audio", "stream", job.StreamID, "version", job.Version, "generation", job.Generation)
		if err := b.dispatch(ctx, job); err != nil {
			// A runner can accept work and lose its reply. Stop submitting and
			// let the next pass observe the persisted generation.
			return "dispatch_error", err
		}
	}
	return b.waitForResult(ctx, job)
}

func (b *audioBackfill) waitForResult(ctx context.Context, job model.AudioJob) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, b.Wait)
	defer cancel()
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		// Read just this stream. Removal, replacement and moves out of the
		// selected course must also end a wait for the old generation.
		views, err := b.streams.AudioBackfillPage(ctx, b.CourseID, job.StreamID, 0)
		if err != nil {
			return "wait_interrupted", err
		}
		outcome := "changed"
		for _, view := range views {
			if view.AudioJob == job {
				outcome = string(view.State)
				break
			}
		}
		if outcome != string(model.AudioPending) {
			return outcome, nil
		}
		select {
		case <-ctx.Done():
			return "wait_interrupted", ctx.Err()
		case <-ticker.C:
		}
	}
}
