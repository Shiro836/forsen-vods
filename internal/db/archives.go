package db

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const archiveSelectColumns = `
	id, twitch_stream_id, twitch_vod_id, source, status, active_codec,
	title, width, height, fps::double precision, started_at, ended_at,
	duration_ms, source_size_bytes, archived_size_bytes,
	hls_h264_key, hls_av1_key, segment_index_key, thumbs_vtt_key,
	emote_manifest_key, chat_chunk_count, muted_segments, has_ad_warning,
	h264_deleted_at, error_message, links_scan_status, links_scan_warning,
	created_at, updated_at
`

// CreateArchiveParams holds inputs for inserting a new archive row.
type CreateArchiveParams struct {
	TwitchStreamID  *string
	TwitchVODID     *string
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

// FinalizeRecordingParams holds inputs for finalizing a recording and atomically
// enqueueing its post-stream AV1 transcode job.
type FinalizeRecordingParams struct {
	ArchiveID       uuid.UUID
	EndedAt         time.Time
	DurationMS      int64
	SourceSizeBytes int64
	HLSH264Key      string
	SegmentIndexKey string
	ChatChunkCount  int
	TranscodePreset int  // defaults to 5 if <= 0
	SkipTranscode   bool // if true, does not enqueue a transcode job
}

// PromoteAV1Params holds inputs for atomically switching an archive to AV1 and
// completing its transcode job.
type PromoteAV1Params struct {
	ArchiveID         uuid.UUID
	JobID             uuid.UUID
	HLSAV1Key         string
	SegmentIndexKey   string
	ArchivedSizeBytes int64
	AvgVMAF           *float32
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

	query := `
		INSERT INTO archives (
			twitch_stream_id, twitch_vod_id, source, status, active_codec,
			title, width, height, fps, started_at, ended_at,
			duration_ms, source_size_bytes, hls_h264_key, segment_index_key,
			muted_segments
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9, $10, $11,
			$12, $13, $14, $15,
			$16
		)
		RETURNING ` + archiveSelectColumns

	a, err := scanArchive(s.pool.QueryRow(ctx, query,
		p.TwitchStreamID, p.TwitchVODID, p.Source, p.Status, p.ActiveCodec,
		p.Title, p.Width, p.Height, p.FPS, p.StartedAt.UTC(), p.EndedAt,
		p.DurationMS, p.SourceSizeBytes, p.HLSH264Key, p.SegmentIndexKey,
		mutedJSON,
	))
	if err != nil {
		return nil, fmt.Errorf("db: create archive: %w", err)
	}
	return a, nil
}

// GetArchiveByID fetches a single archive by UUID.
func (s *Store) GetArchiveByID(ctx context.Context, id uuid.UUID) (*Archive, error) {
	query := `SELECT ` + archiveSelectColumns + ` FROM archives WHERE id = $1`
	a, err := scanArchive(s.pool.QueryRow(ctx, query, id))
	if err != nil {
		return nil, fmt.Errorf("db: get archive %s: %w", id, err)
	}
	return a, nil
}

// GetArchiveByStreamID fetches an archive by Twitch Helix stream ID.
func (s *Store) GetArchiveByStreamID(ctx context.Context, streamID string) (*Archive, error) {
	query := `SELECT ` + archiveSelectColumns + ` FROM archives WHERE twitch_stream_id = $1`
	a, err := scanArchive(s.pool.QueryRow(ctx, query, streamID))
	if err != nil {
		return nil, fmt.Errorf("db: get archive by stream_id %s: %w", streamID, err)
	}
	return a, nil
}

// GetArchiveByVODID fetches an archive by Twitch Helix video/VOD ID.
func (s *Store) GetArchiveByVODID(ctx context.Context, vodID string) (*Archive, error) {
	query := `SELECT ` + archiveSelectColumns + ` FROM archives WHERE twitch_vod_id = $1`
	a, err := scanArchive(s.pool.QueryRow(ctx, query, vodID))
	if err != nil {
		return nil, fmt.Errorf("db: get archive by vod_id %s: %w", vodID, err)
	}
	return a, nil
}

// GetActiveRecording returns the currently recording archive, or ErrNotFound if idle.
func (s *Store) GetActiveRecording(ctx context.Context) (*Archive, error) {
	query := `SELECT ` + archiveSelectColumns + ` FROM archives WHERE status = 'recording' LIMIT 1`
	a, err := scanArchive(s.pool.QueryRow(ctx, query))
	if err != nil {
		return nil, fmt.Errorf("db: get active recording: %w", err)
	}
	return a, nil
}

// UpdateArchiveProgress updates live duration, source byte size, and chat chunk count.
func (s *Store) UpdateArchiveProgress(ctx context.Context, id uuid.UUID, durationMS, sourceSizeBytes int64, chatChunkCount int) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE archives
		SET duration_ms = $2,
		    source_size_bytes = $3,
		    chat_chunk_count = GREATEST(chat_chunk_count, $4),
		    updated_at = NOW()
		WHERE id = $1
	`, id, durationMS, sourceSizeBytes, chatChunkCount)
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
	tag, err := s.pool.Exec(ctx, `
		UPDATE archives
		SET hls_h264_key = $2,
		    segment_index_key = $3,
		    updated_at = NOW()
		WHERE id = $1
	`, id, hlsH264Key, segmentIndexKey)
	if err != nil {
		return fmt.Errorf("db: update archive hls keys %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: update archive hls keys %s: %w", id, ErrNotFound)
	}
	return nil
}

// FinalizeRecording transitions an archive to 'recorded' and atomically enqueues
// a post-stream AV1 transcode job inside a single transaction (unless SkipTranscode is true).
func (s *Store) FinalizeRecording(ctx context.Context, p FinalizeRecordingParams) (*TranscodeJob, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("db: finalize recording begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	endedAt := p.EndedAt.UTC()
	if endedAt.IsZero() {
		endedAt = time.Now().UTC()
	}

	tag, err := tx.Exec(ctx, `
		UPDATE archives
		SET status = 'recorded',
		    ended_at = $2,
		    duration_ms = $3,
		    source_size_bytes = $4,
		    hls_h264_key = $5,
		    segment_index_key = $6,
		    chat_chunk_count = GREATEST(chat_chunk_count, $7),
		    error_message = '',
		    updated_at = NOW()
		WHERE id = $1
	`, p.ArchiveID, endedAt, p.DurationMS, p.SourceSizeBytes, p.HLSH264Key, p.SegmentIndexKey, p.ChatChunkCount)
	if err != nil {
		return nil, fmt.Errorf("db: finalize archive %s: %w", p.ArchiveID, err)
	}
	if tag.RowsAffected() == 0 {
		return nil, fmt.Errorf("db: finalize archive %s: %w", p.ArchiveID, ErrNotFound)
	}

	var job *TranscodeJob
	if !p.SkipTranscode {
		preset := p.TranscodePreset
		if preset <= 0 {
			preset = 5
		}
		j, err := scanTranscodeJob(tx.QueryRow(ctx, `
			INSERT INTO transcode_jobs (archive_id, status, codec, preset, input_bytes)
			VALUES ($1, 'queued', 'av1', $2, $3)
			RETURNING `+transcodeJobSelectColumns,
			p.ArchiveID, preset, p.SourceSizeBytes,
		))
		if err != nil {
			return nil, fmt.Errorf("db: enqueue transcode job for archive %s: %w", p.ArchiveID, err)
		}
		job = j
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("db: finalize recording commit tx: %w", err)
	}
	return job, nil
}

// PromoteAV1 atomically switches an archive to AV1, marks it 'ready', and completes its transcode job.
func (s *Store) PromoteAV1(ctx context.Context, p PromoteAV1Params) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("db: promote av1 begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		UPDATE archives
		SET active_codec = 'av1',
		    hls_av1_key = $2,
		    segment_index_key = $3,
		    archived_size_bytes = $4,
		    status = 'ready',
		    error_message = '',
		    updated_at = NOW()
		WHERE id = $1
	`, p.ArchiveID, p.HLSAV1Key, p.SegmentIndexKey, p.ArchivedSizeBytes)
	if err != nil {
		return fmt.Errorf("db: promote av1 update archive %s: %w", p.ArchiveID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: promote av1 archive %s: %w", p.ArchiveID, ErrNotFound)
	}

	jobTag, err := tx.Exec(ctx, `
		UPDATE transcode_jobs
		SET status = 'completed',
		    progress_pct = 100,
		    output_bytes = $2,
		    avg_vmaf = $3,
		    finished_at = NOW(),
		    error_message = ''
		WHERE id = $1
	`, p.JobID, p.ArchivedSizeBytes, p.AvgVMAF)
	if err != nil {
		return fmt.Errorf("db: promote av1 complete job %s: %w", p.JobID, err)
	}
	if jobTag.RowsAffected() == 0 {
		return fmt.Errorf("db: promote av1 job %s: %w", p.JobID, ErrNotFound)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: promote av1 commit tx: %w", err)
	}
	return nil
}

// UpdateArchiveThumbs sets the WebVTT sprite manifest key for an archive.
func (s *Store) UpdateArchiveThumbs(ctx context.Context, id uuid.UUID, thumbsVTTKey string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE archives
		SET thumbs_vtt_key = $2, updated_at = NOW()
		WHERE id = $1
	`, id, thumbsVTTKey)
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
	tag, err := s.pool.Exec(ctx, `
		UPDATE archives
		SET emote_manifest_key = $2,
		    chat_chunk_count = GREATEST(chat_chunk_count, $3),
		    updated_at = NOW()
		WHERE id = $1
	`, id, emoteManifestKey, chatChunkCount)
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
	tag, err := s.pool.Exec(ctx, `
		UPDATE archives
		SET twitch_vod_id = $2,
		    muted_segments = $3,
		    updated_at = NOW()
		WHERE id = $1
	`, id, vodID, mutedJSON)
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

	tag, err := s.pool.Exec(ctx, `
		UPDATE archives
		SET started_at = $2,
		    ended_at = $3,
		    duration_ms = $4,
		    source_size_bytes = $5,
		    chat_chunk_count = $6,
		    muted_segments = $7,
		    hls_h264_key = $8,
		    segment_index_key = $9,
		    updated_at = NOW()
		WHERE id = $1
	`, p.ArchiveID, p.StartedAt.UTC(), p.EndedAt.UTC(), p.DurationMS, p.SourceSizeBytes,
		p.ChatChunkCount, mutedJSON, p.HLSH264Key, p.SegmentIndexKey)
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
	tag, err := s.pool.Exec(ctx, `
		UPDATE archives
		SET has_ad_warning = $2, updated_at = NOW()
		WHERE id = $1
	`, id, hasWarning)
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
	tag, err := s.pool.Exec(ctx, `
		UPDATE archives
		SET status = 'failed',
		    error_message = $2,
		    updated_at = NOW()
		WHERE id = $1
	`, id, errMsg)
	if err != nil {
		return fmt.Errorf("db: mark archive failed %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: mark archive failed %s: %w", id, ErrNotFound)
	}
	return nil
}

// MarkArchiveRecordedForRetry resets a failed archive back to 'recorded' so it can be re-transcoded.
func (s *Store) MarkArchiveRecordedForRetry(ctx context.Context, id uuid.UUID) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE archives
		SET status = 'recorded',
		    error_message = '',
		    updated_at = NOW()
		WHERE id = $1
	`, id)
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
	tag, err := s.pool.Exec(ctx, `
		UPDATE archives
		SET h264_deleted_at = NOW(),
		    updated_at = NOW()
		WHERE id = $1
	`, id)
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
	tag, err := s.pool.Exec(ctx, `
		UPDATE archives
		SET links_scan_status = $2,
		    links_scan_warning = $3,
		    updated_at = NOW()
		WHERE id = $1
	`, archiveID, status, warning)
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
	query := `
		SELECT ` + archiveSelectColumns + `
		FROM archives
		WHERE links_scan_status IN ('warning', 'failed')
		ORDER BY started_at DESC
		LIMIT $1
	`
	rows, err := s.pool.Query(ctx, query, limit)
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
// has been retained past the given retention duration and not yet deleted.
func (s *Store) ListH264EligibleForCleanup(ctx context.Context, retention time.Duration) ([]Archive, error) {
	cutoff := time.Now().UTC().Add(-retention)
	query := `
		SELECT ` + archiveSelectColumns + `
		FROM archives
		WHERE active_codec = 'av1'
		  AND status = 'ready'
		  AND hls_h264_key <> ''
		  AND h264_deleted_at IS NULL
		  AND updated_at <= $1
		ORDER BY updated_at ASC
	`
	rows, err := s.pool.Query(ctx, query, cutoff)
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

	var (
		clauses []string
		args    []any
		argIdx  = 1
	)

	if q := strings.TrimSpace(filter.Query); q != "" {
		clauses = append(clauses, fmt.Sprintf(
			`(a.title ILIKE $%d OR EXISTS (SELECT 1 FROM archive_chapters c WHERE c.archive_id = a.id AND (c.game_name ILIKE $%d OR c.title ILIKE $%d)))`,
			argIdx, argIdx, argIdx,
		))
		args = append(args, "%"+q+"%")
		argIdx++
	}
	if g := strings.TrimSpace(filter.Game); g != "" {
		clauses = append(clauses, fmt.Sprintf(
			`EXISTS (SELECT 1 FROM archive_chapters c WHERE c.archive_id = a.id AND (c.game_id = $%d OR LOWER(c.game_name) = LOWER($%d)))`,
			argIdx, argIdx,
		))
		args = append(args, g)
		argIdx++
	}
	if codec := strings.TrimSpace(filter.Codec); codec != "" {
		clauses = append(clauses, fmt.Sprintf(`a.active_codec = $%d`, argIdx))
		args = append(args, codec)
		argIdx++
	}
	if status := strings.TrimSpace(filter.Status); status != "" {
		clauses = append(clauses, fmt.Sprintf(`a.status = $%d`, argIdx))
		args = append(args, status)
		argIdx++
	}

	whereSQL := ""
	if len(clauses) > 0 {
		whereSQL = "WHERE " + strings.Join(clauses, " AND ")
	}

	var totalCount int
	countSQL := `SELECT COUNT(*) FROM archives a ` + whereSQL
	if err := s.pool.QueryRow(ctx, countSQL, args...).Scan(&totalCount); err != nil {
		return nil, fmt.Errorf("db: count archives: %w", err)
	}

	totalPages := 0
	if totalCount > 0 {
		totalPages = (totalCount + perPage - 1) / perPage
	}

	offset := (page - 1) * perPage
	listArgs := append(append([]any{}, args...), perPage, offset)
	listSQL := fmt.Sprintf(
		`SELECT %s FROM archives a %s ORDER BY a.started_at DESC LIMIT $%d OFFSET $%d`,
		prefixColumns("a", archiveSelectColumns), whereSQL, argIdx, argIdx+1,
	)

	rows, err := s.pool.Query(ctx, listSQL, listArgs...)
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
	if len(ids) > 0 {
		chRows, err := s.pool.Query(ctx, `
			SELECT id, archive_id, offset_ms, duration_ms, game_id, game_name, title, box_art_url, created_at
			FROM archive_chapters
			WHERE archive_id = ANY($1)
			ORDER BY archive_id, offset_ms ASC
		`, ids)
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

// ListDistinctGames returns all distinct games present in archive chapters,
// ordered by number of archives descending, then alphabetically.
func (s *Store) ListDistinctGames(ctx context.Context) ([]GameOption, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT
			COALESCE(MAX(NULLIF(game_id, '')), '') AS game_id,
			game_name,
			COUNT(DISTINCT archive_id)::int AS archive_count
		FROM archive_chapters
		WHERE game_name <> ''
		GROUP BY game_name
		ORDER BY archive_count DESC, game_name ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("db: list distinct games: %w", err)
	}
	defer rows.Close()

	var out []GameOption
	for rows.Next() {
		var opt GameOption
		if err := rows.Scan(&opt.GameID, &opt.GameName, &opt.ArchiveCount); err != nil {
			return nil, fmt.Errorf("db: scan distinct game: %w", err)
		}
		out = append(out, opt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate distinct games: %w", err)
	}
	return out, nil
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
