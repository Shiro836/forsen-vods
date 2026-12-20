package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
)

var archiveColumns = []string{
	"id", "twitch_stream_id", "twitch_vod_id", "external_source", "external_id", "external_url",
	"source", "status", "active_codec",
	"title", "width", "height", "fps::double precision", "started_at", "ended_at",
	"duration_ms", "source_size_bytes", "archived_size_bytes",
	"hls_h264_key", "hls_av1_key", "segment_index_key", "thumbs_vtt_key",
	"emote_manifest_key", "chat_chunk_count", "muted_segments", "has_ad_warning",
	"av1_promoted_at", "h264_deleted_at", "error_message", "links_scan_status", "links_scan_warning",
	"created_at", "updated_at",
}

type CreateArchiveParams struct {
	ID              uuid.UUID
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

func scanArchive(row Row) (*Archive, error) {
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
		return nil, err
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

func scanArchiveValue(row Row) (Archive, error) {
	a, err := scanArchive(row)
	if err != nil {
		return Archive{}, err
	}
	return *a, nil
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

func selectArchives() sq.SelectBuilder {
	return Psql.Select(archiveColumns...).From("archives")
}

func (s *Store) CreateArchive(ctx context.Context, p CreateArchiveParams) (*Archive, error) {
	if p.ActiveCodec == "" {
		p.ActiveCodec = CodecH264
	}
	mutedJSON, err := marshalMutedSegments(p.MutedSegments)
	if err != nil {
		return nil, err
	}

	cols := []string{
		"twitch_stream_id", "twitch_vod_id", "external_source", "external_id", "external_url",
		"source", "status", "active_codec",
		"title", "width", "height", "fps", "started_at", "ended_at",
		"duration_ms", "source_size_bytes", "hls_h264_key", "segment_index_key",
		"muted_segments",
	}
	vals := []any{
		p.TwitchStreamID, p.TwitchVODID, p.ExternalSource, p.ExternalID, p.ExternalURL,
		p.Source, p.Status, p.ActiveCodec,
		p.Title, p.Width, p.Height, p.FPS, p.StartedAt.UTC(), p.EndedAt,
		p.DurationMS, p.SourceSizeBytes, p.HLSH264Key, p.SegmentIndexKey,
		mutedJSON,
	}
	if p.ID != uuid.Nil {
		cols = append([]string{"id"}, cols...)
		vals = append([]any{p.ID}, vals...)
	}

	q := Psql.Insert("archives").
		Columns(cols...).
		Values(vals...).
		Suffix(Returning(archiveColumns...))

	a, err := scanArchive(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: create archive: %w", err)
	}
	return a, nil
}

func (s *Store) GetArchiveByID(ctx context.Context, id uuid.UUID) (*Archive, error) {
	a, err := scanArchive(s.QueryRow(ctx, selectArchives().Where(sq.Eq{"id": id})))
	if err != nil {
		return nil, fmt.Errorf("db: get archive %s: %w", id, err)
	}
	return a, nil
}

func (s *Store) GetArchiveByStreamID(ctx context.Context, streamID string) (*Archive, error) {
	a, err := scanArchive(s.QueryRow(ctx, selectArchives().Where(sq.Eq{"twitch_stream_id": streamID})))
	if err != nil {
		return nil, fmt.Errorf("db: get archive by stream_id %s: %w", streamID, err)
	}
	return a, nil
}

func (s *Store) GetArchiveByVODID(ctx context.Context, vodID string) (*Archive, error) {
	a, err := scanArchive(s.QueryRow(ctx, selectArchives().Where(sq.Eq{"twitch_vod_id": vodID})))
	if err != nil {
		return nil, fmt.Errorf("db: get archive by vod_id %s: %w", vodID, err)
	}
	return a, nil
}

func (s *Store) GetArchiveByExternalID(ctx context.Context, externalID string) (*Archive, error) {
	a, err := scanArchive(s.QueryRow(ctx, selectArchives().Where(sq.Eq{"external_id": externalID})))
	if err != nil {
		return nil, fmt.Errorf("db: get archive by external_id %s: %w", externalID, err)
	}
	return a, nil
}

func (s *Store) GetActiveRecording(ctx context.Context) (*Archive, error) {
	a, err := scanArchive(s.QueryRow(ctx, selectArchives().Where(sq.Eq{"status": StatusRecording}).Limit(1)))
	if err != nil {
		return nil, fmt.Errorf("db: get active recording: %w", err)
	}
	return a, nil
}

func (s *Store) GetAdjacentArchives(ctx context.Context, id uuid.UUID, startedAt time.Time) (prev *AdjacentArchive, next *AdjacentArchive, err error) {
	base := Psql.Select("id", "title", "started_at").
		From("archives").
		Where(sq.NotEq{"status": []string{StatusFailed, StatusImporting}}).
		Limit(1)

	prevQ := base.
		Where(sq.Expr("(started_at, id) < (?, ?)", startedAt, id)).
		OrderBy("started_at DESC", "id DESC")
	var p AdjacentArchive
	if scanErr := s.QueryRow(ctx, prevQ).Scan(&p.ID, &p.Title, &p.StartedAt); scanErr == nil {
		prev = &p
	} else if !errors.Is(scanErr, ErrNotFound) {
		return nil, nil, fmt.Errorf("db: get prev archive %s: %w", id, scanErr)
	}

	nextQ := base.
		Where(sq.Expr("(started_at, id) > (?, ?)", startedAt, id)).
		OrderBy("started_at ASC", "id ASC")
	var n AdjacentArchive
	if scanErr := s.QueryRow(ctx, nextQ).Scan(&n.ID, &n.Title, &n.StartedAt); scanErr == nil {
		next = &n
	} else if !errors.Is(scanErr, ErrNotFound) {
		return nil, nil, fmt.Errorf("db: get next archive %s: %w", id, scanErr)
	}

	return prev, next, nil
}

// FindArchiveNearStart returns the closest archive whose started_at is within +/-window of startedAt,
// or whose broadcast interval contains startedAt (catching mid-stream reconnect splits).
// Non-failed archives are preferred over failed/importing rows.
func (s *Store) FindArchiveNearStart(ctx context.Context, startedAt time.Time, window time.Duration) (*Archive, error) {
	if startedAt.IsZero() || window <= 0 {
		return nil, ErrNotFound
	}
	startUTC := startedAt.UTC()
	low := startUTC.Add(-window)
	high := startUTC.Add(window)
	q := selectArchives().
		Where(sq.Or{
			sq.And{
				sq.GtOrEq{"started_at": low},
				sq.LtOrEq{"started_at": high},
			},
			sq.Expr("started_at <= ?::timestamptz AND COALESCE(ended_at, started_at + (duration_ms * INTERVAL '1 millisecond')) >= ?::timestamptz", startUTC, startUTC),
		}).
		OrderByClause(sq.Expr("CASE WHEN status = 'failed' THEN 2 WHEN status = 'importing' THEN 1 ELSE 0 END ASC, ABS(EXTRACT(EPOCH FROM (started_at - ?::timestamptz))) ASC", startUTC)).
		Limit(1)

	a, err := scanArchive(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: find archive near %s: %w", startUTC.Format(time.RFC3339), err)
	}
	return a, nil
}

func (s *Store) CountPendingH264Archives(ctx context.Context) (int, error) {
	q := Psql.Select("COUNT(*)::int").
		From("archives").
		Where(sq.NotEq{"hls_h264_key": ""}).
		Where(sq.Eq{"h264_deleted_at": nil}).
		Where(sq.Eq{"status": []string{StatusRecorded, StatusTranscoding}})
	var n int
	if err := s.QueryRow(ctx, q).Scan(&n); err != nil {
		return 0, fmt.Errorf("db: count pending h264 archives: %w", err)
	}
	return n, nil
}

func (s *Store) DeleteArchive(ctx context.Context, id uuid.UUID) error {
	if err := s.execRequired(ctx, Psql.Delete("archives").Where(sq.Eq{"id": id})); err != nil {
		return fmt.Errorf("db: delete archive %s: %w", id, err)
	}
	return nil
}

// DeleteEmptyImportingArchive deletes a pre-created importing archive stub only if
// it has no media keys yet, returning true when a stub row was removed.
func (s *Store) DeleteEmptyImportingArchive(ctx context.Context, id uuid.UUID) (bool, error) {
	if id == uuid.Nil {
		return false, nil
	}
	q := Psql.Delete("archives").Where(sq.Eq{
		"id":           id,
		"status":       StatusImporting,
		"hls_h264_key": "",
		"hls_av1_key":  "",
	})
	affected, err := s.Exec(ctx, q)
	if err != nil {
		return false, fmt.Errorf("db: delete empty importing archive %s: %w", id, err)
	}
	return affected > 0, nil
}

func (s *Store) ListArchivesWithLinkWarnings(ctx context.Context, limit int) ([]Archive, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	q := selectArchives().
		Where(sq.Eq{"links_scan_status": []string{LinksScanWarning, LinksScanFailed}}).
		OrderBy("started_at DESC").
		Limit(uint64(limit))
	out, err := CollectRows(ctx, s, q, scanArchiveValue)
	if err != nil {
		return nil, fmt.Errorf("db: list archives with link warnings: %w", err)
	}
	return out, nil
}

func (s *Store) ListH264EligibleForCleanup(ctx context.Context, retention time.Duration) ([]Archive, error) {
	cutoff := time.Now().UTC().Add(-retention)
	q := selectArchives().
		Where(sq.Eq{"active_codec": CodecAV1, "status": StatusReady}).
		Where(sq.NotEq{"hls_h264_key": ""}).
		Where(sq.Eq{"h264_deleted_at": nil}).
		Where(sq.NotEq{"av1_promoted_at": nil}).
		Where(sq.LtOrEq{"av1_promoted_at": cutoff}).
		OrderBy("av1_promoted_at ASC")
	out, err := CollectRows(ctx, s, q, scanArchiveValue)
	if err != nil {
		return nil, fmt.Errorf("db: list h264 eligible for cleanup: %w", err)
	}
	return out, nil
}
