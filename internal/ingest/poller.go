package ingest

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
)

// Run runs the Helix poller and live capture orchestrator until ctx is cancelled.
// On cancellation, it waits for any active recording to checkpoint cleanly and for
// background reconcilers to exit.
func (m *Manager) Run(ctx context.Context) error {
	if m.db == nil || m.store == nil || m.helix == nil || m.gql == nil {
		return errors.New("ingest: Manager requires non-nil db, store, helix, and gql clients")
	}

	broadcasterID, err := m.resolveBroadcasterID(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}

	pollInterval := m.cfg.PollerInterval()
	if pollInterval < 5*time.Second {
		pollInterval = 15 * time.Second
	}

	m.logger.Info("helix poller started",
		"channel", m.cfg.TwitchChannelLogin,
		"broadcaster_id", broadcasterID,
		"interval", pollInterval,
	)

	// Recover any interrupted 'recording' archive left behind by a prior daemon restart.
	pendingInterrupted := m.checkInterruptedRecording(ctx, broadcasterID)

	// Immediate first poll tick before waiting on the ticker.
	m.pollOnce(ctx, broadcasterID, &pendingInterrupted)

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			m.logger.Info("helix poller shutting down; waiting for active recording checkpoint")
			m.sessionWG.Wait()
			m.logger.Info("ingest manager stopped cleanly")
			return nil
		case <-ticker.C:
			m.pollOnce(ctx, broadcasterID, &pendingInterrupted)
		}
	}
}

func (m *Manager) checkInterruptedRecording(ctx context.Context, broadcasterID string) *db.Archive {
	existing, err := m.db.GetActiveRecording(ctx)
	if err != nil {
		if !errors.Is(err, db.ErrNotFound) && ctx.Err() == nil {
			m.logger.Error("startup recovery: failed to check active recording", "err", err)
		}
		return nil
	}

	m.logger.Warn("startup recovery: found interrupted 'recording' archive",
		"archive_id", existing.ID,
		"twitch_stream_id", derefString(existing.TwitchStreamID),
		"updated_at", existing.UpdatedAt.Format(time.RFC3339),
	)

	stream, err := m.helix.GetLiveStream(ctx, broadcasterID)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		m.logger.Warn("startup recovery: helix check failed; deferring recovery to poller", "err", err)
		return existing
	}

	// Same stream is still live -> resume cleanly right away.
	if stream != nil && existing.TwitchStreamID != nil && *existing.TwitchStreamID == stream.ID {
		if err := m.startSession(ctx, broadcasterID, stream, existing); err != nil {
			m.logger.Error("startup recovery: failed to resume interrupted recording",
				"archive_id", existing.ID,
				"err", err,
			)
			return existing
		}
		return nil
	}

	// Stream is offline, but updated within disconnect grace window -> wait for reconnect or grace expiry.
	grace := m.cfg.DisconnectGrace()
	if grace <= 0 {
		grace = 5 * time.Minute
	}
	if stream == nil && time.Since(existing.UpdatedAt) < grace {
		m.logger.Info("startup recovery: interrupted archive is within disconnect grace window; monitoring for resume",
			"archive_id", existing.ID,
			"remaining", (grace - time.Since(existing.UpdatedAt)).Round(time.Second),
		)
		return existing
	}

	// Offline past grace period OR a different stream is now live -> finalize orphaned recording cleanly.
	if err := m.finalizeOrphanedArchive(ctx, existing); err != nil {
		m.logger.Error("startup recovery: failed to finalize orphaned recording",
			"archive_id", existing.ID,
			"err", err,
		)
		return existing
	}
	return nil
}

func (m *Manager) pollOnce(ctx context.Context, broadcasterID string, pendingInterrupted **db.Archive) {
	if ctx.Err() != nil {
		return
	}

	stream, err := m.helix.GetLiveStream(ctx, broadcasterID)
	if err != nil {
		if ctx.Err() == nil {
			m.logger.Warn("helix GetLiveStream failed", "broadcaster_id", broadcasterID, "err", err)
		}
		return
	}

	// Handle any pending interrupted archive waiting on grace expiry or reconnect.
	if pendingInterrupted != nil && *pendingInterrupted != nil {
		pending := *pendingInterrupted
		grace := m.cfg.DisconnectGrace()
		if grace <= 0 {
			grace = 5 * time.Minute
		}

		if stream != nil && pending.TwitchStreamID != nil && *pending.TwitchStreamID == stream.ID {
			if err := m.startSession(ctx, broadcasterID, stream, pending); err != nil {
				m.logger.Error("failed to resume pending interrupted recording", "archive_id", pending.ID, "err", err)
				return
			}
			*pendingInterrupted = nil
			return
		}

		if stream != nil || time.Since(pending.UpdatedAt) >= grace {
			if err := m.finalizeOrphanedArchive(ctx, pending); err != nil {
				m.logger.Error("failed to finalize pending orphaned archive", "archive_id", pending.ID, "err", err)
				return
			}
			*pendingInterrupted = nil
		} else {
			// Still waiting within grace period while stream is offline.
			m.snapMu.Lock()
			prevState := m.snap.State
			m.snap = LiveSnapshot{
				State:      StateGracePeriod,
				ArchiveID:  pending.ID,
				Title:      pending.Title,
				DurationMS: pending.DurationMS,
				HasAdWarn:  pending.HasAdWarning,
			}
			snap := m.snap
			m.snapMu.Unlock()
			if prevState != snap.State {
				m.publishLiveEvent(events.LiveStateChanged, snap)
			} else {
				m.publishLiveEvent(events.LiveTelemetry, snap)
			}
			return
		}
	}

	m.activeMu.Lock()
	sess := m.active
	m.activeMu.Unlock()

	if stream == nil {
		if sess == nil {
			m.snapMu.Lock()
			prevState := m.snap.State
			m.snap = LiveSnapshot{State: StateOffline}
			snap := m.snap
			m.snapMu.Unlock()
			if prevState != StateOffline {
				m.publishLiveEvent(events.LiveStateChanged, snap)
			}
		} else {
			m.snapMu.Lock()
			prevState := m.snap.State
			m.snap.State = sess.liveRec.State()
			m.snap.DurationMS = sess.liveRec.CurrentOffsetMS()
			m.snap.HasAdWarn = sess.liveRec.HasAdWarning()
			snap := m.snap
			m.snapMu.Unlock()
			if prevState != snap.State {
				m.publishLiveEvent(events.LiveStateChanged, snap)
			} else {
				m.publishLiveEvent(events.LiveTelemetry, snap)
			}
		}
		return
	}

	// Stream is live!
	if sess == nil {
		if err := m.startSession(ctx, broadcasterID, stream, nil); err != nil {
			m.logger.Error("failed to start live recording session",
				"stream_id", stream.ID,
				"title", stream.Title,
				"err", err,
			)
		}
		return
	}

	// Active recording is running: record chapter transitions and viewer count samples
	// anchored to the authoritative LiveRecorder committed offset clock.
	if sess.streamID == "" || sess.streamID == stream.ID {
		m.recordLiveTelemetry(ctx, sess, stream)
	}
}

func (m *Manager) finalizeOrphanedArchive(ctx context.Context, archive *db.Archive) error {
	hlsKey := archive.HLSH264Key
	if hlsKey == "" {
		hlsKey = h264PlaylistKey(archive.ID)
	}
	segIdxKey := archive.SegmentIndexKey
	if segIdxKey == "" {
		segIdxKey = h264SegmentIndexKey(archive.ID)
	}

	exists, err := m.store.Exists(ctx, segIdxKey)
	if err != nil {
		return fmt.Errorf("ingest: check orphaned segment index %q: %w", segIdxKey, err)
	}

	if !exists {
		m.logger.Warn("orphaned recording has no segment index; marking archive failed",
			"archive_id", archive.ID,
		)
		return m.db.MarkArchiveFailed(ctx, archive.ID, "interrupted recording had no committed segments")
	}

	idx, err := m.store.GetSegmentIndex(ctx, segIdxKey)
	if err != nil {
		return fmt.Errorf("ingest: load orphaned segment index %q: %w", segIdxKey, err)
	}
	if len(idx.Segments) == 0 {
		m.logger.Warn("orphaned recording has 0 committed segments; marking archive failed",
			"archive_id", archive.ID,
		)
		return m.db.MarkArchiveFailed(ctx, archive.ID, "interrupted recording had 0 committed segments")
	}

	var totalBytes int64
	var computedDurMS int64
	for _, seg := range idx.Segments {
		totalBytes += seg.Bytes
		if end := seg.EndMS(); end > computedDurMS {
			computedDurMS = end
		}
	}
	if idx.TotalDurationMS < computedDurMS {
		idx.TotalDurationMS = computedDurMS
	}
	if totalBytes == 0 {
		totalBytes = archive.SourceSizeBytes
	}

	m3u8 := RenderHLSPlaylist(idx, true)
	if err := m.store.PutBytes(ctx, hlsKey, []byte(m3u8), "application/vnd.apple.mpegurl", ""); err != nil {
		return fmt.Errorf("ingest: upload finalized orphaned playlist %q: %w", hlsKey, err)
	}
	if err := m.store.PutSegmentIndex(ctx, segIdxKey, idx); err != nil {
		return fmt.Errorf("ingest: upload finalized orphaned segment index %q: %w", segIdxKey, err)
	}

	// Close final chapter if open.
	if chapters, chErr := m.db.ListChapters(ctx, archive.ID); chErr == nil && len(chapters) > 0 {
		last := chapters[len(chapters)-1]
		if last.DurationMS == 0 && idx.TotalDurationMS > last.OffsetMS {
			last.DurationMS = idx.TotalDurationMS - last.OffsetMS
			if _, chUpdErr := m.db.InsertChapterAndClosePrevious(ctx, last); chUpdErr != nil {
				m.logger.Warn("failed to close final chapter on orphaned archive", "archive_id", archive.ID, "err", chUpdErr)
			}
		}
	}

	endedAt := archive.UpdatedAt.UTC()
	if endedAt.IsZero() {
		endedAt = time.Now().UTC()
	}

	if err := m.db.FinalizeRecording(ctx, db.FinalizeRecordingParams{
		ArchiveID:       archive.ID,
		EndedAt:         endedAt,
		DurationMS:      idx.TotalDurationMS,
		SourceSizeBytes: totalBytes,
		HLSH264Key:      hlsKey,
		SegmentIndexKey: segIdxKey,
		ChatChunkCount:  archive.ChatChunkCount,
	}); err != nil {
		return fmt.Errorf("ingest: finalize orphaned archive %s: %w", archive.ID, err)
	}

	m.logger.Info("finalized orphaned recording archive on startup",
		"archive_id", archive.ID,
		"segments", len(idx.Segments),
		"duration_ms", idx.TotalDurationMS,
		"source_size_bytes", totalBytes,
	)

	m.publishArchiveUpdated(archive.ID, map[string]any{
		"status":      db.StatusRecorded,
		"duration_ms": idx.TotalDurationMS,
		"reason":      "orphaned_finalized",
	})

	if _, bErr := m.EnqueuePostStreamBatch(ctx, archive.ID, derefString(archive.TwitchStreamID), archive.Title); bErr != nil {
		m.logger.Error("failed to enqueue post-stream DAG batch for orphaned archive",
			"archive_id", archive.ID,
			"err", bErr,
		)
	}
	return nil
}
