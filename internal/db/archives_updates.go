package db

import (
	"context"
	"fmt"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
)

type FinalizeRecordingParams struct {
	ArchiveID       uuid.UUID
	StartedAt       time.Time
	EndedAt         time.Time
	DurationMS      int64
	SourceSizeBytes int64
	HLSH264Key      string
	SegmentIndexKey string
	ChatChunkCount  int
}

type PromoteAV1Params struct {
	ArchiveID         uuid.UUID
	HLSAV1Key         string
	SegmentIndexKey   string
	ArchivedSizeBytes int64
}

type StitchArchiveUpdateParams struct {
	ArchiveID       uuid.UUID
	StartedAt       time.Time
	EndedAt         time.Time
	DurationMS      int64
	SourceSizeBytes int64
	ChatChunkCount  int
	MutedSegments   []MutedSegment
	HLSH264Key      string
	SegmentIndexKey string
}

func updateArchiveByID(id uuid.UUID) sq.UpdateBuilder {
	return Psql.Update("archives").
		Set("updated_at", NowExpr).
		Where(sq.Eq{"id": id})
}

func (s *Store) execArchiveUpdate(ctx context.Context, id uuid.UUID, action string, q sq.UpdateBuilder) error {
	if err := s.execRequired(ctx, q); err != nil {
		return fmt.Errorf("db: %s %s: %w", action, id, err)
	}
	return nil
}

func (s *Store) UpdateArchiveMetadata(ctx context.Context, id uuid.UUID, title, externalSource string, externalID *string, externalURL string, width, height int, fps float64, startedAt time.Time, muted []MutedSegment) error {
	mutedJSON, err := marshalMutedSegments(muted)
	if err != nil {
		return err
	}
	q := updateArchiveByID(id).
		Set("title", title).
		Set("width", width).
		Set("height", height).
		Set("fps", fps).
		Set("started_at", startedAt.UTC()).
		Set("muted_segments", mutedJSON)
	if externalSource != "" {
		q = q.Set("external_source", externalSource)
	}
	if externalID != nil && *externalID != "" {
		q = q.Set("external_id", *externalID)
	}
	if externalURL != "" {
		q = q.Set("external_url", externalURL)
	}
	return s.execArchiveUpdate(ctx, id, "update archive metadata", q)
}

func (s *Store) UpdateArchiveProgress(ctx context.Context, id uuid.UUID, durationMS, sourceSizeBytes int64, chatChunkCount int) error {
	q := updateArchiveByID(id).
		Set("duration_ms", durationMS).
		Set("source_size_bytes", sourceSizeBytes).
		Set("chat_chunk_count", sq.Expr("GREATEST(chat_chunk_count, ?)", chatChunkCount))
	return s.execArchiveUpdate(ctx, id, "update archive progress", q)
}

func (s *Store) UpdateArchiveHLSKeys(ctx context.Context, id uuid.UUID, hlsH264Key, segmentIndexKey string) error {
	q := updateArchiveByID(id).
		Set("hls_h264_key", hlsH264Key).
		Set("segment_index_key", segmentIndexKey)
	return s.execArchiveUpdate(ctx, id, "update archive hls keys", q)
}

func (s *Store) FinalizeRecording(ctx context.Context, p FinalizeRecordingParams) error {
	endedAt := p.EndedAt.UTC()
	if endedAt.IsZero() {
		endedAt = time.Now().UTC()
	}

	q := updateArchiveByID(p.ArchiveID).
		Set("status", StatusRecorded).
		Set("ended_at", endedAt).
		Set("duration_ms", p.DurationMS).
		Set("source_size_bytes", p.SourceSizeBytes).
		Set("hls_h264_key", p.HLSH264Key).
		Set("segment_index_key", p.SegmentIndexKey).
		Set("chat_chunk_count", sq.Expr("GREATEST(chat_chunk_count, ?)", p.ChatChunkCount)).
		Set("error_message", "")
	if !p.StartedAt.IsZero() {
		q = q.Set("started_at", p.StartedAt.UTC())
	}
	return s.execArchiveUpdate(ctx, p.ArchiveID, "finalize archive", q)
}

func (s *Store) PromoteAV1(ctx context.Context, p PromoteAV1Params) error {
	q := updateArchiveByID(p.ArchiveID).
		Set("active_codec", CodecAV1).
		Set("hls_av1_key", p.HLSAV1Key).
		Set("segment_index_key", p.SegmentIndexKey).
		Set("archived_size_bytes", p.ArchivedSizeBytes).
		Set("status", StatusReady).
		Set("av1_promoted_at", NowExpr).
		Set("error_message", "")
	return s.execArchiveUpdate(ctx, p.ArchiveID, "promote av1 archive", q)
}

func (s *Store) UpdateArchiveTitle(ctx context.Context, id uuid.UUID, title string) error {
	q := updateArchiveByID(id).Set("title", strings.TrimSpace(title))
	return s.execArchiveUpdate(ctx, id, "update archive title", q)
}

func (s *Store) UpdateArchiveThumbs(ctx context.Context, id uuid.UUID, thumbsVTTKey string) error {
	q := updateArchiveByID(id).Set("thumbs_vtt_key", thumbsVTTKey)
	return s.execArchiveUpdate(ctx, id, "update archive thumbs", q)
}

func (s *Store) UpdateArchiveEmoteManifest(ctx context.Context, id uuid.UUID, emoteManifestKey string, chatChunkCount int) error {
	q := updateArchiveByID(id).
		Set("emote_manifest_key", emoteManifestKey).
		Set("chat_chunk_count", sq.Expr("GREATEST(chat_chunk_count, ?)", chatChunkCount))
	return s.execArchiveUpdate(ctx, id, "update archive emote manifest", q)
}

func (s *Store) UpdateArchiveVODLink(ctx context.Context, id uuid.UUID, vodID string, mutedSegments []MutedSegment) error {
	mutedJSON, err := marshalMutedSegments(mutedSegments)
	if err != nil {
		return err
	}
	q := updateArchiveByID(id).
		Set("twitch_vod_id", vodID).
		Set("muted_segments", mutedJSON)
	return s.execArchiveUpdate(ctx, id, "update archive vod link", q)
}

func (s *Store) UpdateArchiveAfterStitch(ctx context.Context, p StitchArchiveUpdateParams) error {
	mutedJSON, err := marshalMutedSegments(p.MutedSegments)
	if err != nil {
		return err
	}
	q := updateArchiveByID(p.ArchiveID).
		Set("started_at", p.StartedAt.UTC()).
		Set("ended_at", p.EndedAt.UTC()).
		Set("duration_ms", p.DurationMS).
		Set("source_size_bytes", p.SourceSizeBytes).
		Set("chat_chunk_count", p.ChatChunkCount).
		Set("muted_segments", mutedJSON).
		Set("hls_h264_key", p.HLSH264Key).
		Set("segment_index_key", p.SegmentIndexKey)
	return s.execArchiveUpdate(ctx, p.ArchiveID, "update archive after stitch", q)
}

func (s *Store) SetArchiveAdWarning(ctx context.Context, id uuid.UUID, hasWarning bool) error {
	q := updateArchiveByID(id).Set("has_ad_warning", hasWarning)
	return s.execArchiveUpdate(ctx, id, "set archive ad warning", q)
}

func (s *Store) MarkArchiveFailed(ctx context.Context, id uuid.UUID, errMsg string) error {
	q := updateArchiveByID(id).
		Set("status", StatusFailed).
		Set("error_message", errMsg)
	return s.execArchiveUpdate(ctx, id, "mark archive failed", q)
}

func (s *Store) MarkArchiveImporting(ctx context.Context, id uuid.UUID) error {
	return s.setArchiveStatus(ctx, id, StatusImporting, "mark archive importing")
}

func (s *Store) MarkArchiveTranscoding(ctx context.Context, id uuid.UUID) error {
	return s.setArchiveStatus(ctx, id, StatusTranscoding, "mark archive transcoding")
}

func (s *Store) MarkArchiveRecordedForRetry(ctx context.Context, id uuid.UUID) error {
	return s.setArchiveStatus(ctx, id, StatusRecorded, "mark archive recorded for retry")
}

func (s *Store) setArchiveStatus(ctx context.Context, id uuid.UUID, status, action string) error {
	q := updateArchiveByID(id).
		Set("status", status).
		Set("error_message", "")
	return s.execArchiveUpdate(ctx, id, action, q)
}

func (s *Store) MarkH264Deleted(ctx context.Context, id uuid.UUID) error {
	q := updateArchiveByID(id).Set("h264_deleted_at", NowExpr)
	return s.execArchiveUpdate(ctx, id, "mark h264 deleted", q)
}

func (s *Store) UpdateArchiveLinksScanStatus(ctx context.Context, archiveID uuid.UUID, status, warning string) error {
	q := updateArchiveByID(archiveID).
		Set("links_scan_status", status).
		Set("links_scan_warning", warning)
	return s.execArchiveUpdate(ctx, archiveID, "update archive links scan status", q)
}

func (s *Store) UpdateArchiveMutedAndSize(ctx context.Context, archiveID uuid.UUID, muted []MutedSegment, archivedSizeBytes int64) error {
	mutedJSON, err := marshalMutedSegments(muted)
	if err != nil {
		return err
	}
	q := updateArchiveByID(archiveID).Set("muted_segments", mutedJSON)
	if archivedSizeBytes > 0 {
		q = q.Set("archived_size_bytes", archivedSizeBytes)
	}
	return s.execArchiveUpdate(ctx, archiveID, "update archive muted segments", q)
}
