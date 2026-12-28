package ingest

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/jobs"
)

// LiveSupervisor owns live stream polling, active recording/chat/links session lifecycle,
// and live state snapshots.
type LiveSupervisor struct {
	mgr *Manager
}

// Live returns the focused LiveSupervisor view over this Manager.
func (m *Manager) Live() *LiveSupervisor { return &LiveSupervisor{mgr: m} }

func (l *LiveSupervisor) Run(ctx context.Context) error { return l.mgr.Run(ctx) }
func (l *LiveSupervisor) LiveSnapshot() LiveSnapshot    { return l.mgr.LiveSnapshot() }
func (l *LiveSupervisor) LiveUserMessageCount(archiveID uuid.UUID, twitchUserID string) (int, bool) {
	return l.mgr.LiveUserMessageCount(archiveID, twitchUserID)
}
func (l *LiveSupervisor) LiveUserMessages(archiveID uuid.UUID, twitchUserID string) ([]chat.Message, bool) {
	return l.mgr.LiveUserMessages(archiveID, twitchUserID)
}

// BackfillPlanner owns VOD source catalog synchronization, candidate planning,
// and per-VOD backfill DAG batch creation.
type BackfillPlanner struct {
	mgr *Manager
}

// BackfillPlanner returns the focused BackfillPlanner view over this Manager.
func (m *Manager) BackfillPlanner() *BackfillPlanner { return &BackfillPlanner{mgr: m} }

func (b *BackfillPlanner) BackfillSource(
	ctx context.Context,
	opts BackfillOptions,
	progressFn func(current, total int, msg string),
) (BackfillReport, error) {
	return b.mgr.BackfillSource(ctx, opts, progressFn)
}
func (b *BackfillPlanner) EnqueueBackfillSourceBatch(ctx context.Context, payload BackfillVODPayload) (*jobs.JobBatch, error) {
	return b.mgr.EnqueueBackfillSourceBatch(ctx, payload)
}
func (b *BackfillPlanner) EnqueueSyncVODCatalogBatch(ctx context.Context, payload SyncVODCatalogPayload) (*jobs.JobBatch, error) {
	return b.mgr.EnqueueSyncVODCatalogBatch(ctx, payload)
}
func (b *BackfillPlanner) SyncVODCatalog(
	ctx context.Context,
	opts SyncCatalogOptions,
	progressFn func(current, total int, msg string),
) (*SyncCatalogReport, error) {
	return b.mgr.SyncVODCatalog(ctx, opts, progressFn)
}
func (b *BackfillPlanner) ReconcileVODCatalog(ctx context.Context, from, to time.Time) (int, error) {
	return b.mgr.ReconcileVODCatalog(ctx, from, to)
}
func (b *BackfillPlanner) CleanupCancelledDownloadJobs(ctx context.Context, cancelledJobs []*jobs.Job) {
	b.mgr.CleanupCancelledDownloadJobs(ctx, cancelledJobs)
}

// GapStitcher owns lossless VOD gap detection, segment splicing, and chat/timeline re-alignment.
type GapStitcher struct {
	mgr *Manager
}

// Stitcher returns the focused GapStitcher view over this Manager.
func (m *Manager) Stitcher() *GapStitcher { return &GapStitcher{mgr: m} }

func (g *GapStitcher) StitchArchiveGaps(
	ctx context.Context,
	archiveID uuid.UUID,
	progressFn func(current, total int, msg string),
) (*StitchResult, error) {
	return g.mgr.StitchArchiveGaps(ctx, archiveID, progressFn)
}
func (g *GapStitcher) EnqueueStitchBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	return g.mgr.EnqueueStitchBatch(ctx, archiveID, createdBy)
}
