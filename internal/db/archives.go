package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const archiveSelectColumns = `
	id, twitch_stream_id, twitch_vod_id, external_source, external_id, external_url,
	source, status, active_codec,
	title, width, height, fps::double precision, started_at, ended_at,
	duration_ms, source_size_bytes, archived_size_bytes,
	hls_h264_key, hls_av1_key, segment_index_key, thumbs_vtt_key,
	emote_manifest_key, chat_chunk_count, muted_segments, has_ad_warning,
	av1_promoted_at, h264_deleted_at, error_message, links_scan_status, links_scan_warning,
	created_at, updated_at
`

// CreateArchiveParams holds inputs for inserting a new archive row.
type CreateArchiveParams struct {
	TwitchStreamID  *string
	TwitchVODID     *string
	ExternalSource  string
	ExternalID      *string
	ExternalURL     string
	Source          string
	Status          string
	ActiveCodec     string
	Title           string
	Width           int
	Height          int
	FPS             float64
	StartedAt       time.Time
	EndedAt         *time.Time
	DurationMS      int64
	SourceSizeBytes int64
	HLSH264Key      string
	SegmentIndexKey string
	MutedSegments   []MutedSegment
}

// FinalizeRecordingParams holds inputs for finalizing a recorded archive.
type FinalizeRecordingParams struct {
	ArchiveID       uuid.UUID
	EndedAt         time.Time
	DurationMS      int64
	SourceSizeBytes int64
	HLSH264Key      string
	SegmentIndexKey string
	ChatChunkCount  int
}

// PromoteAV1Params holds inputs for atomically switching an archive to AV1.
type PromoteAV1Params struct {
	ArchiveID         uuid.UUID
	HLSAV1Key         string
	SegmentIndexKey   string
	ArchivedSizeBytes int64
}

// StitchArchiveUpdateParams holds inputs for updating an archive after lossless VOD gap stitching.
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

func scanArchive(row pgx.Row) (*Archive, error) {
	var a Archive
	var mutedRaw []byte
	err := row.Scan(
		&a.ID,
		&a.TwitchStreamID,
		&a.TwitchVODID,
		&a.ExternalSource,
		&a.ExternalID,
		&a.ExternalURL,
		&a.Source,
		&a.Status,
		&a.ActiveCodec,
		&a.Title,
		&a.Width,
		&a.Height,
		&a.FPS,
		&a.StartedAt,
		&a.EndedAt,
		&a.DurationMS,
		&a.SourceSizeBytes,
		&a.ArchivedSizeBytes,
		&a.HLSH264Key,
		&a.HLSAV1Key,
		&a.SegmentIndexKey,
		&a.ThumbsVTTKey,
		&a.EmoteManifestKey,
		&a.ChatChunkCount,
		&mutedRaw,
		&a.HasAdWarning,
		&a.AV1PromotedAt,
		&a.H264DeletedAt,
		&a.ErrorMessage,
		&a.LinksScanStatus,
		&a.LinksScanWarning,
		&a.CreatedAt,
		&a.UpdatedAt,
	)
	if err != nil {
		return nil, mapNotFound(err)
	}
	if len(mutedRaw) > 0 {
		if err := json.Unmarshal(mutedRaw, &a.MutedSegments); err != nil {
			return nil, fmt.Errorf("db: unmarshal muted_segments for archive %s: %w", a.ID, err)
		}
	}
	if a.MutedSegments == nil {
		a.MutedSegments = []MutedSegment{}
	}
	return &a, nil
}

func marshalMutedSegments(segs []MutedSegment) ([]byte, error) {
	if len(segs) == 0 {
		return []byte("[]"), nil
	}
	b, err := json.Marshal(segs)
	if err != nil {
		return nil, fmt.Errorf("db: marshal muted_segments: %w", err)
	}
	return b, nil
}

// CreateArchive inserts a new archive record and returns the created row.
func (s *Store) CreateArchive(ctx context.Context, p CreateArchiveParams) (*Archive, error) {
	if p.ActiveCodec == "" {
		p.ActiveCodec = CodecH264
	}
	mutedJSON, err := marshalMutedSegments(p.MutedSegments)
	if err != nil {
		return nil, err
	}

	q := psql.Insert("archives").
		Columns(
			"twitch_stream_id", "twitch_vod_id", "external_source", "external_id", "external_url",
			"source", "status", "active_codec",
			"title", "width", "height", "fps", "started_at", "ended_at",
			"duration_ms", "source_size_bytes", "hls_h264_key", "segment_index_key",
			"muted_segments",
		).
		Values(
			p.TwitchStreamID, p.TwitchVODID, p.ExternalSource, p.ExternalID, p.ExternalURL,
			p.Source, p.Status, p.ActiveCodec,
			p.Title, p.Width, p.Height, p.FPS, p.StartedAt.UTC(), p.EndedAt,
			p.DurationMS, p.SourceSizeBytes, p.HLSH264Key, p.SegmentIndexKey,
			mutedJSON,
		).
		Suffix("RETURNING " + archiveSelectColumns)

	a, err := scanArchive(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: create archive: %w", err)
	}
	return a, nil
}

// GetArchiveByID fetches a single archive by UUID.
func (s *Store) GetArchiveByID(ctx context.Context, id uuid.UUID) (*Archive, error) {
	q := psql.Select(archiveSelectColumns).From("archives").Where(sq.Eq{"id": id})
	a, err := scanArchive(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: get archive %s: %w", id, err)
	}
	return a, nil
}

// GetAdjacentArchives fetches the immediately older (prev) and newer (next) playable archives.
func (s *Store) GetAdjacentArchives(ctx context.Context, id uuid.UUID, startedAt time.Time) (prev *AdjacentArchive, next *AdjacentArchive, err error) {
	prevQ := psql.Select("id", "title", "started_at").
		From("archives").
		Where(sq.NotEq{"status": []string{StatusFailed, StatusImporting}}).
		Where(sq.Expr("(started_at, id) < (?, ?)", startedAt, id)).
		OrderBy("started_at DESC", "id DESC").
		Limit(1)
	var p AdjacentArchive
	if scanErr := queryRowSQL(ctx, s.pool, prevQ).Scan(&p.ID, &p.Title, &p.StartedAt); scanErr == nil {
		prev = &p
	} else if !errors.Is(scanErr, pgx.ErrNoRows) {
		return nil, nil, fmt.Errorf("db: get prev archive %s: %w", id, scanErr)
	}

	nextQ := psql.Select("id", "title", "started_at").
		From("archives").
		Where(sq.NotEq{"status": []string{StatusFailed, StatusImporting}}).
		Where(sq.Expr("(started_at, id) > (?, ?)", startedAt, id)).
		OrderBy("started_at ASC", "id ASC").
		Limit(1)
	var n AdjacentArchive
	if scanErr := queryRowSQL(ctx, s.pool, nextQ).Scan(&n.ID, &n.Title, &n.StartedAt); scanErr == nil {
		next = &n
	} else if !errors.Is(scanErr, pgx.ErrNoRows) {
		return nil, nil, fmt.Errorf("db: get next archive %s: %w", id, scanErr)
	}

	return prev, next, nil
}

// GetArchiveByStreamID fetches an archive by Twitch Helix stream ID.
func (s *Store) GetArchiveByStreamID(ctx context.Context, streamID string) (*Archive, error) {
	q := psql.Select(archiveSelectColumns).From("archives").Where(sq.Eq{"twitch_stream_id": streamID})
	a, err := scanArchive(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: get archive by stream_id %s: %w", streamID, err)
	}
	return a, nil
}

// GetArchiveByVODID fetches an archive by Twitch Helix video/VOD ID.
func (s *Store) GetArchiveByVODID(ctx context.Context, vodID string) (*Archive, error) {
	q := psql.Select(archiveSelectColumns).From("archives").Where(sq.Eq{"twitch_vod_id": vodID})
	a, err := scanArchive(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: get archive by vod_id %s: %w", vodID, err)
	}
	return a, nil
}

// GetArchiveByExternalID fetches an archive by its unique external source identifier.
func (s *Store) GetArchiveByExternalID(ctx context.Context, externalID string) (*Archive, error) {
	q := psql.Select(archiveSelectColumns).From("archives").Where(sq.Eq{"external_id": externalID})
	a, err := scanArchive(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: get archive by external_id %s: %w", externalID, err)
	}
	return a, nil
}

// FindArchiveNearStart returns the closest archive whose started_at is within +/-window of startedAt,
// or whose [started_at, ended_at] broadcast interval contains startedAt (catching mid-stream recorder
// reconnect splits from external archives). Non-failed archives are preferred over failed rows.
func (s *Store) FindArchiveNearStart(ctx context.Context, startedAt time.Time, window time.Duration) (*Archive, error) {
	if startedAt.IsZero() || window <= 0 {
		return nil, ErrNotFound
	}
	startUTC := startedAt.UTC()
	low := startUTC.Add(-window)
	high := startUTC.Add(window)
	q := psql.Select(archiveSelectColumns).
		From("archives").
		Where(sq.Or{
			sq.And{
				sq.GtOrEq{"started_at": low},
				sq.LtOrEq{"started_at": high},
			},
			sq.Expr("started_at <= ?::timestamptz AND COALESCE(ended_at, started_at + (duration_ms * INTERVAL '1 millisecond')) >= ?::timestamptz", startUTC, startUTC),
		}).
		OrderByClause(sq.Expr("CASE WHEN status = 'failed' THEN 2 WHEN status = 'importing' THEN 1 ELSE 0 END ASC, ABS(EXTRACT(EPOCH FROM (started_at - ?::timestamptz))) ASC", startUTC)).
		Limit(1)
	a, err := scanArchive(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: find archive near %s: %w", startUTC.Format(time.RFC3339), err)
	}
	return a, nil
}

// UpdateArchiveMetadata updates mutable ingest metadata (title, external provenance, resolution,
// start time, muted ranges, and optional Twitch VOD ID) on an archive row before/during retry.
func (s *Store) UpdateArchiveMetadata(ctx context.Context, id uuid.UUID, title, externalSource string, externalID *string, externalURL string, width, height int, fps float64, startedAt time.Time, muted []MutedSegment) error {
	mutedJSON, err := marshalMutedSegments(muted)
	if err != nil {
		return err
	}
	ub := psql.Update("archives").
		Set("title", title).
		Set("width", width).
		Set("height", height).
		Set("fps", fps).
		Set("started_at", startedAt.UTC()).
		Set("muted_segments", mutedJSON).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	if externalSource != "" {
		ub = ub.Set("external_source", externalSource)
	}
	if externalID != nil && *externalID != "" {
		ub = ub.Set("external_id", *externalID)
	}
	if externalURL != "" {
		ub = ub.Set("external_url", externalURL)
	}
	tag, err := execSQL(ctx, s.pool, ub)
	if err != nil {
		return fmt.Errorf("db: update archive metadata %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: update archive metadata %s: %w", id, ErrNotFound)
	}
	return nil
}

// CountPendingH264Archives returns the number of archives holding raw H.264 segments
// that have not yet been promoted to AV1 or cleaned up.
func (s *Store) CountPendingH264Archives(ctx context.Context) (int, error) {
	q := psql.Select("COUNT(*)::int").
		From("archives").
		Where(sq.NotEq{"hls_h264_key": ""}).
		Where(sq.Eq{"h264_deleted_at": nil}).
		Where(sq.Eq{"status": []string{StatusRecorded, StatusTranscoding}})
	var n int
	if err := queryRowSQL(ctx, s.pool, q).Scan(&n); err != nil {
		return 0, fmt.Errorf("db: count pending h264 archives: %w", err)
	}
	return n, nil
}

// GetActiveRecording returns the currently recording archive, or ErrNotFound if idle.
func (s *Store) GetActiveRecording(ctx context.Context) (*Archive, error) {
	q := psql.Select(archiveSelectColumns).From("archives").Where(sq.Eq{"status": "recording"}).Limit(1)
	a, err := scanArchive(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: get active recording: %w", err)
	}
	return a, nil
}

// UpdateArchiveProgress updates live duration, source byte size, and chat chunk count.
func (s *Store) UpdateArchiveProgress(ctx context.Context, id uuid.UUID, durationMS, sourceSizeBytes int64, chatChunkCount int) error {
	q := psql.Update("archives").
		Set("duration_ms", durationMS).
		Set("source_size_bytes", sourceSizeBytes).
		Set("chat_chunk_count", sq.Expr("GREATEST(chat_chunk_count, ?)", chatChunkCount)).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: update archive progress %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: update archive progress %s: %w", id, ErrNotFound)
	}
	return nil
}

// UpdateArchiveHLSKeys updates the live H.264 playlist and segment index keys on an archive.
func (s *Store) UpdateArchiveHLSKeys(ctx context.Context, id uuid.UUID, hlsH264Key, segmentIndexKey string) error {
	q := psql.Update("archives").
		Set("hls_h264_key", hlsH264Key).
		Set("segment_index_key", segmentIndexKey).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: update archive hls keys %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: update archive hls keys %s: %w", id, ErrNotFound)
	}
	return nil
}

// FinalizeRecording transitions an archive to 'recorded' with its finalized media keys and duration.
func (s *Store) FinalizeRecording(ctx context.Context, p FinalizeRecordingParams) error {
	endedAt := p.EndedAt.UTC()
	if endedAt.IsZero() {
		endedAt = time.Now().UTC()
	}

	q := psql.Update("archives").
		Set("status", "recorded").
		Set("ended_at", endedAt).
		Set("duration_ms", p.DurationMS).
		Set("source_size_bytes", p.SourceSizeBytes).
		Set("hls_h264_key", p.HLSH264Key).
		Set("segment_index_key", p.SegmentIndexKey).
		Set("chat_chunk_count", sq.Expr("GREATEST(chat_chunk_count, ?)", p.ChatChunkCount)).
		Set("error_message", "").
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": p.ArchiveID})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: finalize archive %s: %w", p.ArchiveID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: finalize archive %s: %w", p.ArchiveID, ErrNotFound)
	}
	return nil
}

// PromoteAV1 switches an archive to AV1 and marks it 'ready'.
func (s *Store) PromoteAV1(ctx context.Context, p PromoteAV1Params) error {
	q := psql.Update("archives").
		Set("active_codec", "av1").
		Set("hls_av1_key", p.HLSAV1Key).
		Set("segment_index_key", p.SegmentIndexKey).
		Set("archived_size_bytes", p.ArchivedSizeBytes).
		Set("status", "ready").
		Set("av1_promoted_at", sq.Expr("NOW()")).
		Set("error_message", "").
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": p.ArchiveID})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: promote av1 update archive %s: %w", p.ArchiveID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: promote av1 archive %s: %w", p.ArchiveID, ErrNotFound)
	}
	return nil
}

// UpdateArchiveTitle updates the display title of an archive.
func (s *Store) UpdateArchiveTitle(ctx context.Context, id uuid.UUID, title string) error {
	q := psql.Update("archives").
		Set("title", strings.TrimSpace(title)).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: update archive title %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: update archive title %s: %w", id, ErrNotFound)
	}
	return nil
}

// DeleteArchive permanently deletes an archive and cascades to its chapters,
// viewer samples, links, and clips.
func (s *Store) DeleteArchive(ctx context.Context, id uuid.UUID) error {
	tag, err := execSQL(ctx, s.pool, psql.Delete("archives").Where(sq.Eq{"id": id}))
	if err != nil {
		return fmt.Errorf("db: delete archive %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: delete archive %s: %w", id, ErrNotFound)
	}
	return nil
}

// UpdateArchiveThumbs sets the WebVTT sprite manifest key for an archive.
func (s *Store) UpdateArchiveThumbs(ctx context.Context, id uuid.UUID, thumbsVTTKey string) error {
	q := psql.Update("archives").
		Set("thumbs_vtt_key", thumbsVTTKey).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: update archive thumbs %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: update archive thumbs %s: %w", id, ErrNotFound)
	}
	return nil
}

// UpdateArchiveEmoteManifest sets the archived chat manifest key (and optionally chunk count if > 0).
func (s *Store) UpdateArchiveEmoteManifest(ctx context.Context, id uuid.UUID, emoteManifestKey string, chatChunkCount int) error {
	q := psql.Update("archives").
		Set("emote_manifest_key", emoteManifestKey).
		Set("chat_chunk_count", sq.Expr("GREATEST(chat_chunk_count, ?)", chatChunkCount)).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: update archive emote manifest %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: update archive emote manifest %s: %w", id, ErrNotFound)
	}
	return nil
}

// UpdateArchiveVODLink reconciles a live archive with its Twitch VOD ID and muted segment metadata.
func (s *Store) UpdateArchiveVODLink(ctx context.Context, id uuid.UUID, vodID string, mutedSegments []MutedSegment) error {
	mutedJSON, err := marshalMutedSegments(mutedSegments)
	if err != nil {
		return err
	}
	q := psql.Update("archives").
		Set("twitch_vod_id", vodID).
		Set("muted_segments", mutedJSON).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: update archive vod link %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: update archive vod link %s: %w", id, ErrNotFound)
	}
	return nil
}

// UpdateArchiveAfterStitch updates timeline, byte size, chat chunk count, muted segments,
// and H.264 HLS keys on an archive after lossless VOD gap stitching.
func (s *Store) UpdateArchiveAfterStitch(ctx context.Context, p StitchArchiveUpdateParams) error {
	mutedJSON, err := marshalMutedSegments(p.MutedSegments)
	if err != nil {
		return err
	}

	q := psql.Update("archives").
		Set("started_at", p.StartedAt.UTC()).
		Set("ended_at", p.EndedAt.UTC()).
		Set("duration_ms", p.DurationMS).
		Set("source_size_bytes", p.SourceSizeBytes).
		Set("chat_chunk_count", p.ChatChunkCount).
		Set("muted_segments", mutedJSON).
		Set("hls_h264_key", p.HLSH264Key).
		Set("segment_index_key", p.SegmentIndexKey).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": p.ArchiveID})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: update archive after stitch %s: %w", p.ArchiveID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: update archive after stitch %s: %w", p.ArchiveID, ErrNotFound)
	}
	return nil
}

// SetArchiveAdWarning flags or clears the ad warning indicator on an archive.
func (s *Store) SetArchiveAdWarning(ctx context.Context, id uuid.UUID, hasWarning bool) error {
	q := psql.Update("archives").
		Set("has_ad_warning", hasWarning).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: set archive ad warning %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: set archive ad warning %s: %w", id, ErrNotFound)
	}
	return nil
}

// MarkArchiveFailed marks an archive as failed with the given error message.
func (s *Store) MarkArchiveFailed(ctx context.Context, id uuid.UUID, errMsg string) error {
	q := psql.Update("archives").
		Set("status", "failed").
		Set("error_message", errMsg).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: mark archive failed %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: mark archive failed %s: %w", id, ErrNotFound)
	}
	return nil
}

// MarkArchiveImporting transitions an archive to 'importing' and clears any prior error.
func (s *Store) MarkArchiveImporting(ctx context.Context, id uuid.UUID) error {
	q := psql.Update("archives").
		Set("status", StatusImporting).
		Set("error_message", "").
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: mark archive importing %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: mark archive importing %s: %w", id, ErrNotFound)
	}
	return nil
}

// MarkArchiveTranscoding transitions an archive to 'transcoding' and clears any prior error.
func (s *Store) MarkArchiveTranscoding(ctx context.Context, id uuid.UUID) error {
	q := psql.Update("archives").
		Set("status", "transcoding").
		Set("error_message", "").
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: mark archive transcoding %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: mark archive transcoding %s: %w", id, ErrNotFound)
	}
	return nil
}

// MarkArchiveRecordedForRetry resets a failed archive back to 'recorded' so it can be re-transcoded.
func (s *Store) MarkArchiveRecordedForRetry(ctx context.Context, id uuid.UUID) error {
	q := psql.Update("archives").
		Set("status", "recorded").
		Set("error_message", "").
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: mark archive recorded for retry %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: mark archive recorded for retry %s: %w", id, ErrNotFound)
	}
	return nil
}

// MarkH264Deleted records that raw H.264 source objects were deleted after AV1 promotion.
func (s *Store) MarkH264Deleted(ctx context.Context, id uuid.UUID) error {
	q := psql.Update("archives").
		Set("h264_deleted_at", sq.Expr("NOW()")).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: mark h264 deleted %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: mark h264 deleted %s: %w", id, ErrNotFound)
	}
	return nil
}

// UpdateArchiveLinksScanStatus updates the links extraction scan status and warning text on an archive.
func (s *Store) UpdateArchiveLinksScanStatus(ctx context.Context, archiveID uuid.UUID, status, warning string) error {
	q := psql.Update("archives").
		Set("links_scan_status", status).
		Set("links_scan_warning", warning).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": archiveID})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: update archive links scan status %s: %w", archiveID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: update archive links scan status %s: %w", archiveID, ErrNotFound)
	}
	return nil
}

// ListArchivesWithLinkWarnings returns archives whose links scan resulted in a warning or failure,
// ordered by started_at descending.
func (s *Store) ListArchivesWithLinkWarnings(ctx context.Context, limit int) ([]Archive, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	q := psql.Select(archiveSelectColumns).
		From("archives").
		Where(sq.Eq{"links_scan_status": []string{"warning", "failed"}}).
		OrderBy("started_at DESC").
		Limit(uint64(limit))
	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list archives with link warnings: %w", err)
	}
	defer rows.Close()

	var out []Archive
	for rows.Next() {
		a, err := scanArchive(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan link warning archive: %w", err)
		}
		out = append(out, *a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate link warning archives: %w", err)
	}
	return out, nil
}

// ListH264EligibleForCleanup returns AV1-ready archives whose raw H.264 source
// has been retained past the given retention duration since AV1 promotion and not yet deleted.
func (s *Store) ListH264EligibleForCleanup(ctx context.Context, retention time.Duration) ([]Archive, error) {
	cutoff := time.Now().UTC().Add(-retention)
	q := psql.Select(archiveSelectColumns).
		From("archives").
		Where(sq.Eq{"active_codec": "av1", "status": "ready"}).
		Where(sq.NotEq{"hls_h264_key": ""}).
		Where("h264_deleted_at IS NULL").
		Where("av1_promoted_at IS NOT NULL").
		Where(sq.LtOrEq{"av1_promoted_at": cutoff}).
		OrderBy("av1_promoted_at ASC")
	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list h264 eligible for cleanup: %w", err)
	}
	defer rows.Close()

	var out []Archive
	for rows.Next() {
		a, err := scanArchive(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan cleanup archive: %w", err)
		}
		out = append(out, *a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate cleanup archives: %w", err)
	}
	return out, nil
}

func applyArchiveFilter(b sq.SelectBuilder, filter ArchiveFilter) sq.SelectBuilder {
	if q := strings.TrimSpace(filter.Query); q != "" {
		pat := "%" + q + "%"
		b = b.Where(
			"(a.title ILIKE ? OR EXISTS (SELECT 1 FROM archive_chapters c WHERE c.archive_id = a.id AND (c.game_name ILIKE ? OR c.title ILIKE ?)))",
			pat, pat, pat,
		)
	}
	if g := strings.TrimSpace(filter.Game); g != "" {
		b = b.Where(
			"EXISTS (SELECT 1 FROM archive_chapters c WHERE c.archive_id = a.id AND (c.game_id = ? OR LOWER(c.game_name) = LOWER(?)))",
			g, g,
		)
	}
	if codec := strings.TrimSpace(filter.Codec); codec != "" {
		b = b.Where(sq.Eq{"a.active_codec": codec})
	}
	if status := strings.TrimSpace(filter.Status); status != "" {
		b = b.Where(sq.Eq{"a.status": status})
	} else {
		// Hide unplayable in-progress backfills/imports from default public catalog listings.
		b = b.Where(sq.NotEq{"a.status": StatusImporting})
	}
	if filter.DateFrom != nil && !filter.DateFrom.IsZero() {
		b = b.Where(sq.GtOrEq{"a.started_at": filter.DateFrom.UTC()})
	}
	if filter.DateTo != nil && !filter.DateTo.IsZero() {
		b = b.Where(sq.Lt{"a.started_at": filter.DateTo.UTC()})
	}
	// Buckets reflect Forsen's ~6h stream schedule (p25=5.8h, p50=5.9h, p75=6.1h).
	switch strings.ToLower(strings.TrimSpace(filter.Duration)) {
	case ArchiveDurationShort:
		b = b.Where(sq.Gt{"a.duration_ms": 0}).Where(sq.Lt{"a.duration_ms": 5 * 60 * 60 * 1000})
	case ArchiveDurationNormal:
		b = b.Where(sq.GtOrEq{"a.duration_ms": 5 * 60 * 60 * 1000}).Where(sq.LtOrEq{"a.duration_ms": 7 * 60 * 60 * 1000})
	case ArchiveDurationLong:
		b = b.Where(sq.Gt{"a.duration_ms": 7 * 60 * 60 * 1000})
	}
	return b
}

func buildArchivesOrderBy(sortBy, dir string) []string {
	d := "DESC"
	if strings.EqualFold(strings.TrimSpace(dir), SortDirAsc) {
		d = "ASC"
	}
	switch strings.ToLower(strings.TrimSpace(sortBy)) {
	case ArchiveSortDuration:
		return []string{"a.duration_ms " + d, "a.started_at DESC", "a.id DESC"}
	case ArchiveSortLinks:
		return []string{"(SELECT COUNT(*) FROM archive_links l WHERE l.archive_id = a.id) " + d, "a.started_at DESC", "a.id DESC"}
	case ArchiveSortTitle:
		return []string{"lower(a.title) " + d, "a.started_at DESC", "a.id DESC"}
	default:
		return []string{"a.started_at " + d, "a.id " + d}
	}
}

// ListArchives returns paginated archives matching filter, batch-loading chapters
// in a single second query to avoid N+1 queries.
func (s *Store) ListArchives(ctx context.Context, filter ArchiveFilter) (*ArchiveListResult, error) {
	page := filter.Page
	if page < 1 {
		page = 1
	}
	perPage := filter.PerPage
	if perPage < 1 {
		perPage = 24
	}
	if perPage > 100 {
		perPage = 100
	}

	var totalCount int
	countQ := applyArchiveFilter(psql.Select("COUNT(*)").From("archives a"), filter)
	if err := queryRowSQL(ctx, s.pool, countQ).Scan(&totalCount); err != nil {
		return nil, fmt.Errorf("db: count archives: %w", err)
	}

	totalPages := 0
	if totalCount > 0 {
		totalPages = (totalCount + perPage - 1) / perPage
	}

	offset := (page - 1) * perPage
	listQ := applyArchiveFilter(
		psql.Select(prefixColumns("a", archiveSelectColumns)).From("archives a"),
		filter,
	).OrderBy(buildArchivesOrderBy(filter.Sort, filter.Dir)...).Limit(uint64(perPage)).Offset(uint64(offset))

	rows, err := querySQL(ctx, s.pool, listQ)
	if err != nil {
		return nil, fmt.Errorf("db: list archives: %w", err)
	}
	defer rows.Close()

	archives := make([]Archive, 0, perPage)
	ids := make([]uuid.UUID, 0, perPage)
	for rows.Next() {
		a, err := scanArchive(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan listed archive: %w", err)
		}
		archives = append(archives, *a)
		ids = append(ids, a.ID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate listed archives: %w", err)
	}

	chaptersByArchive := make(map[uuid.UUID][]ArchiveChapter, len(ids))
	linkCountsByArchive := make(map[uuid.UUID]int, len(ids))
	if len(ids) > 0 {
		chQ := psql.Select("id", "archive_id", "offset_ms", "duration_ms", "game_id", "game_name", "title", "box_art_url", "created_at").
			From("archive_chapters").
			Where(sq.Expr("archive_id = ANY(?)", ids)).
			OrderBy("archive_id", "offset_ms ASC")
		chRows, err := querySQL(ctx, s.pool, chQ)
		if err != nil {
			return nil, fmt.Errorf("db: batch load archive chapters: %w", err)
		}
		defer chRows.Close()

		for chRows.Next() {
			var ch ArchiveChapter
			if err := chRows.Scan(
				&ch.ID, &ch.ArchiveID, &ch.OffsetMS, &ch.DurationMS,
				&ch.GameID, &ch.GameName, &ch.Title, &ch.BoxArtURL, &ch.CreatedAt,
			); err != nil {
				return nil, fmt.Errorf("db: scan batch chapter: %w", err)
			}
			chaptersByArchive[ch.ArchiveID] = append(chaptersByArchive[ch.ArchiveID], ch)
		}
		if err := chRows.Err(); err != nil {
			return nil, fmt.Errorf("db: iterate batch chapters: %w", err)
		}

		lcQ := psql.Select("archive_id", "COUNT(*)::int").
			From("archive_links").
			Where(sq.Expr("archive_id = ANY(?)", ids)).
			GroupBy("archive_id")
		lcRows, err := querySQL(ctx, s.pool, lcQ)
		if err != nil {
			return nil, fmt.Errorf("db: batch load archive link counts: %w", err)
		}
		defer lcRows.Close()

		for lcRows.Next() {
			var aid uuid.UUID
			var cnt int
			if err := lcRows.Scan(&aid, &cnt); err != nil {
				return nil, fmt.Errorf("db: scan batch link count: %w", err)
			}
			linkCountsByArchive[aid] = cnt
		}
		if err := lcRows.Err(); err != nil {
			return nil, fmt.Errorf("db: iterate batch link counts: %w", err)
		}
	}

	items := make([]ArchiveSummary, 0, len(archives))
	for _, a := range archives {
		chs := chaptersByArchive[a.ID]
		if chs == nil {
			chs = []ArchiveChapter{}
		}
		items = append(items, ArchiveSummary{
			Archive:   a,
			Chapters:  chs,
			GameNames: distinctGameNames(chs),
			LinkCount: linkCountsByArchive[a.ID],
		})
	}

	return &ArchiveListResult{
		Items:      items,
		TotalCount: totalCount,
		Page:       page,
		PerPage:    perPage,
		TotalPages: totalPages,
	}, nil
}

// ListDistinctGames returns distinct games present in archive chapters matching optional
// case-insensitive substring query, ordered by number of archives descending, then alphabetically.
func (s *Store) ListDistinctGames(ctx context.Context, query string, limit int) ([]GameOption, error) {
	q := psql.Select(
		"COALESCE(MAX(NULLIF(game_id, '')), '') AS game_id",
		"game_name",
		"COALESCE(MAX(NULLIF(box_art_url, '')), '') AS box_art_url",
		"COUNT(DISTINCT archive_id)::int AS archive_count",
	).From("archive_chapters").
		Where(sq.NotEq{"game_name": ""})
	if trimmed := strings.TrimSpace(query); trimmed != "" {
		q = q.Where(sq.ILike{"game_name": "%" + trimmed + "%"})
	}
	q = q.GroupBy("game_name").
		OrderBy("archive_count DESC", "lower(game_name) ASC")
	if limit > 0 {
		q = q.Limit(uint64(limit))
	}
	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list distinct games: %w", err)
	}
	defer rows.Close()

	var out []GameOption
	for rows.Next() {
		var opt GameOption
		if err := rows.Scan(&opt.GameID, &opt.GameName, &opt.BoxArtURL, &opt.ArchiveCount); err != nil {
			return nil, fmt.Errorf("db: scan distinct game: %w", err)
		}
		out = append(out, opt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate distinct games: %w", err)
	}
	return out, nil
}

// ListRecentGames returns recently played games (excluding Just Chatting)
// ordered by most recent stream date descending, then archive count descending.
func (s *Store) ListRecentGames(ctx context.Context, limit int) ([]RecentGameOption, error) {
	if limit <= 0 {
		limit = 8
	}
	q := psql.Select(
		"COALESCE(MAX(NULLIF(c.game_id, '')), '') AS game_id",
		"c.game_name",
		"COALESCE(MAX(NULLIF(c.box_art_url, '')), '') AS box_art_url",
		"COUNT(DISTINCT c.archive_id)::int AS archive_count",
		"MAX(a.started_at) AS last_played_at",
	).From("archive_chapters c").
		Join("archives a ON a.id = c.archive_id").
		Where(sq.NotEq{"c.game_name": ""}).
		Where(sq.Expr("lower(c.game_name) <> ?", "just chatting")).
		GroupBy("c.game_name").
		OrderBy("last_played_at DESC", "archive_count DESC", "lower(c.game_name) ASC").
		Limit(uint64(limit))

	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list recent games: %w", err)
	}
	defer rows.Close()

	out := make([]RecentGameOption, 0, limit)
	for rows.Next() {
		var opt RecentGameOption
		if err := rows.Scan(&opt.GameID, &opt.GameName, &opt.BoxArtURL, &opt.ArchiveCount, &opt.LastPlayedAt); err != nil {
			return nil, fmt.Errorf("db: scan recent game: %w", err)
		}
		out = append(out, opt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate recent games: %w", err)
	}
	return out, nil
}

// GetGameBoxArtURL returns the box art URL for an exact game name (case-insensitive), or "".
func (s *Store) GetGameBoxArtURL(ctx context.Context, gameName string) (string, error) {
	name := strings.TrimSpace(gameName)
	if name == "" {
		return "", nil
	}
	q := psql.Select("COALESCE(MAX(NULLIF(box_art_url, '')), '')").
		From("archive_chapters").
		Where(sq.Expr("lower(game_name) = lower(?)", name))
	var art string
	if err := queryRowSQL(ctx, s.pool, q).Scan(&art); err != nil {
		return "", fmt.Errorf("db: get game box art url for %q: %w", name, err)
	}
	return art, nil
}

func distinctGameNames(chapters []ArchiveChapter) []string {
	seen := make(map[string]struct{}, len(chapters))
	out := make([]string, 0, len(chapters))
	for _, ch := range chapters {
		name := strings.TrimSpace(ch.GameName)
		if name == "" {
			continue
		}
		key := strings.ToLower(name)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, name)
	}
	return out
}

func prefixColumns(alias, cols string) string {
	parts := strings.Split(cols, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		out = append(out, alias+"."+p)
	}
	return strings.Join(out, ", ")
}
