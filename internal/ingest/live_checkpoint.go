package ingest

import (
	"context"
	"fmt"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

func (r *LiveRecorder) loadResumeSegmentIndex(ctx context.Context, archive *db.Archive) error {
	exists, err := r.store.Exists(ctx, r.segmentIndexKey)
	if err != nil {
		return fmt.Errorf("ingest: check resume segment index %q: %w", r.segmentIndexKey, err)
	}

	if !exists {
		r.segIdx = &mediautil.SegmentIndex{
			Version:   mediautil.SegmentIndexVersion,
			ArchiveID: archive.ID.String(),
			Codec:     db.CodecH264,
			Container: "mpegts",
			Width:     archive.Width,
			Height:    archive.Height,
			FPS:       sanitizeFPS(archive.FPS),
			Segments:  []mediautil.SegmentEntry{},
		}
		r.resetOffsetClock(archive.DurationMS)
		r.sourceSizeBytes = archive.SourceSizeBytes
		r.nextSeq = 0
		r.forceNextDiscontinuity = false
		return nil
	}

	idx, err := r.store.GetSegmentIndex(ctx, r.segmentIndexKey)
	if err != nil {
		return fmt.Errorf("ingest: load resume segment index %q: %w", r.segmentIndexKey, err)
	}

	var totalBytes int64
	var computedDurMS int64
	maxSeq := -1
	var maxPDT time.Time
	for _, seg := range idx.Segments {
		totalBytes += seg.Bytes
		end := seg.EndMS()
		if end > computedDurMS {
			computedDurMS = end
		}
		if seg.Seq > maxSeq {
			maxSeq = seg.Seq
		}
		if seg.PDT != "" {
			if parsed, pErr := time.Parse(time.RFC3339Nano, seg.PDT); pErr == nil && parsed.After(maxPDT) {
				maxPDT = parsed.UTC()
			}
		}
	}
	if idx.TotalDurationMS < computedDurMS {
		idx.TotalDurationMS = computedDurMS
	}

	r.segIdx = idx
	r.resetOffsetClock(idx.TotalDurationMS)
	r.sourceSizeBytes = totalBytes
	r.nextSeq = maxSeq + 1
	r.forceNextDiscontinuity = len(idx.Segments) > 0

	if !maxPDT.IsZero() {
		r.deduper.Seed(maxPDT, nil)
	}
	return nil
}

func (r *LiveRecorder) finalizeStreamEnd() (LiveRunResult, error) {
	defer r.setState(StateOffline)
	if sess := r.takeLiveLinkSession(); sess != nil {
		sess.Close(true)
	}

	finCtx, cancel := context.WithTimeout(context.Background(), finalizeTimeout)
	defer cancel()

	chatChunks := 0
	if r.stopChatFn != nil {
		chatChunks = r.stopChatFn(finCtx)
	} else if r.chatChunkCountFn != nil {
		chatChunks = r.chatChunkCountFn()
	}

	streamID := derefString(r.archive.TwitchStreamID)
	res := LiveRunResult{
		ArchiveID:  r.archive.ID,
		StreamID:   streamID,
		Title:      r.archive.Title,
		Finalized:  true,
		DurationMS: r.segIdx.TotalDurationMS,
		TotalBytes: r.sourceSizeBytes,
	}

	if len(r.segIdx.Segments) == 0 {
		r.logger.Warn("stream ended before any segments were committed; marking archive failed",
			"archive_id", r.archive.ID,
		)
		if err := r.db.MarkArchiveFailed(finCtx, r.archive.ID, "stream ended before any video segments were captured"); err != nil {
			return res, fmt.Errorf("ingest: mark empty live archive failed: %w", err)
		}
		res.Finalized = false
		return res, nil
	}

	// Write finalized VOD playlist (#EXT-X-ENDLIST) and final segments.json.
	m3u8 := RenderHLSPlaylist(r.segIdx, true)
	if err := r.store.PutBytes(finCtx, r.hlsH264Key, []byte(m3u8), "application/vnd.apple.mpegurl", ""); err != nil {
		return res, fmt.Errorf("ingest: upload finalized VOD playlist %q: %w", r.hlsH264Key, err)
	}
	if err := r.store.PutSegmentIndex(finCtx, r.segmentIndexKey, r.segIdx); err != nil {
		return res, fmt.Errorf("ingest: upload finalized segment index %q: %w", r.segmentIndexKey, err)
	}

	// Close the last chapter's duration cleanly if one exists.
	r.closeFinalChapter(finCtx, r.segIdx.TotalDurationMS)

	err := r.db.FinalizeRecording(finCtx, db.FinalizeRecordingParams{
		ArchiveID:       r.archive.ID,
		EndedAt:         time.Now().UTC(),
		DurationMS:      r.segIdx.TotalDurationMS,
		SourceSizeBytes: r.sourceSizeBytes,
		HLSH264Key:      r.hlsH264Key,
		SegmentIndexKey: r.segmentIndexKey,
		ChatChunkCount:  chatChunks,
	})
	if err != nil {
		return res, fmt.Errorf("ingest: finalize archive %s in DB: %w", r.archive.ID, err)
	}

	r.logger.Info("finalized live archive recording",
		"archive_id", r.archive.ID,
		"segments", len(r.segIdx.Segments),
		"duration_ms", r.segIdx.TotalDurationMS,
		"source_size_bytes", r.sourceSizeBytes,
		"chat_chunks", chatChunks,
	)

	return res, nil
}

func (r *LiveRecorder) checkpointShutdown() (LiveRunResult, error) {
	defer r.setState(StateOffline)
	if sess := r.takeLiveLinkSession(); sess != nil {
		sess.Close(false)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), gracefulShutdownTimeout)
	defer cancel()

	// Flush latest EVENT playlist and segments.json so restart can resume seamlessly.
	if r.segIdx != nil && len(r.segIdx.Segments) > 0 {
		m3u8 := RenderHLSPlaylist(r.segIdx, false)
		if err := r.store.PutBytes(shutdownCtx, r.hlsH264Key, []byte(m3u8), "application/vnd.apple.mpegurl", ""); err != nil {
			r.logger.Error("graceful shutdown: failed to flush EVENT playlist",
				"archive_id", r.archive.ID,
				"err", err,
			)
		}
		if err := r.store.PutSegmentIndex(shutdownCtx, r.segmentIndexKey, r.segIdx); err != nil {
			r.logger.Error("graceful shutdown: failed to flush segments.json",
				"archive_id", r.archive.ID,
				"err", err,
			)
		}
	}

	chatChunks := 0
	if r.stopChatFn != nil {
		chatChunks = r.stopChatFn(shutdownCtx)
	} else if r.chatChunkCountFn != nil {
		chatChunks = r.chatChunkCountFn()
	}

	if err := r.db.UpdateArchiveProgress(shutdownCtx, r.archive.ID, r.segIdx.TotalDurationMS, r.sourceSizeBytes, chatChunks); err != nil {
		r.logger.Warn("graceful shutdown: failed to persist checkpoint progress",
			"archive_id", r.archive.ID,
			"err", err,
		)
	}

	r.logger.Info("checkpointed live archive for seamless resume on restart",
		"archive_id", r.archive.ID,
		"segments", len(r.segIdx.Segments),
		"recorded_ms", r.segIdx.TotalDurationMS,
		"source_size_bytes", r.sourceSizeBytes,
	)

	return LiveRunResult{
		ArchiveID:   r.archive.ID,
		StreamID:    derefString(r.archive.TwitchStreamID),
		Title:       r.archive.Title,
		Finalized:   false,
		Interrupted: true,
		DurationMS:  r.segIdx.TotalDurationMS,
		TotalBytes:  r.sourceSizeBytes,
	}, nil
}

func (r *LiveRecorder) closeFinalChapter(ctx context.Context, totalDurationMS int64) {
	chapters, err := r.db.ListChapters(ctx, r.archive.ID)
	if err != nil || len(chapters) == 0 {
		return
	}
	last := chapters[len(chapters)-1]
	if last.DurationMS == 0 && totalDurationMS > last.OffsetMS {
		last.DurationMS = totalDurationMS - last.OffsetMS
		if _, err := r.db.InsertChapterAndClosePrevious(ctx, last); err != nil {
			r.logger.Warn("failed to close final chapter duration",
				"archive_id", r.archive.ID,
				"err", err,
			)
		}
	}
}
