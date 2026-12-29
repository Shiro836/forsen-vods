package linkle

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/jobs"
)

// ComputeLinkSignalsPayload is the JSON payload for jobs.TypeComputeLinkSignals jobs.
type ComputeLinkSignalsPayload struct {
	ArchiveID uuid.UUID `json:"archive_id"`
	Force     bool      `json:"force,omitempty"`
}

// RegisterDAGHandlers registers the Linkle signal-computation DAG job handler on pool.
func RegisterDAGHandlers(pool *jobs.Pool, sc *SignalComputer) {
	if pool == nil || sc == nil {
		return
	}
	pool.Handle(jobs.TypeComputeLinkSignals, func(ctx context.Context, job *jobs.Job) error {
		var payload ComputeLinkSignalsPayload
		if err := job.DecodePayload(&payload); err != nil {
			return jobs.NewPermanentError(fmt.Errorf("linkle: decode compute_link_signals payload: %w", err))
		}
		archiveID := payload.ArchiveID
		if archiveID == uuid.Nil && job.ArchiveID != nil {
			archiveID = *job.ArchiveID
		}
		if archiveID == uuid.Nil {
			return jobs.NewPermanentError(fmt.Errorf("linkle: compute_link_signals requires archive_id"))
		}

		if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
			_ = hb(&jobs.JobProgress{
				Current: 0,
				Total:   1,
				Pct:     5,
				Message: "Analyzing archive chat signals",
			})
		}

		summary, err := sc.ComputeArchiveSignals(ctx, archiveID)
		if err != nil {
			return err
		}

		if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
			_ = hb(&jobs.JobProgress{
				Current: 1,
				Total:   1,
				Pct:     100,
				Message: fmt.Sprintf("Computed %d link & %d chapter signals", summary.LinksComputed, summary.ChaptersComputed),
			})
		}
		return nil
	})
}
