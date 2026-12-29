package ingest

import "errors"

// Typed sentinel errors for ingest, backfill, and gap-stitching failures so
// callers and DAG job handlers classify transient vs permanent failures via errors.Is.
var (
	// ErrVODNotPublishedYet indicates Twitch Helix does not yet list a matching archive VOD
	// for the live stream, so a caller or DAG job should treat it as a transient retry.
	ErrVODNotPublishedYet = errors.New("ingest: matching twitch VOD not published yet")

	// ErrTrimSliverTooShort indicates a requested or resulting boundary trim is shorter than
	// the minimum safe MPEG-TS sliver duration (1.5s) and should be skipped cleanly.
	ErrTrimSliverTooShort = errors.New("ingest: trimmed segment shorter than minimum sliver threshold")

	// ErrBackfillInProgress is returned when Backfill is called while another backfill run is active.
	ErrBackfillInProgress = errors.New("ingest: VOD backfill is already in progress")

	// ErrH264Deleted indicates the archive's H.264 source segments have already been reaped.
	ErrH264Deleted = errors.New("ingest: H.264 source segments were deleted")

	// ErrMissingPDT indicates a live HLS segment lacks an EXT-X-PROGRAM-DATE-TIME timestamp.
	ErrMissingPDT = errors.New("ingest: live segment is missing PDT timestamp")

	// ErrInvalidPDT indicates a live HLS segment carries an unparseable PDT timestamp.
	ErrInvalidPDT = errors.New("ingest: live segment has invalid PDT timestamp")

	// ErrNoTwitchIdentity indicates an archive lacks both twitch_vod_id and twitch_stream_id.
	ErrNoTwitchIdentity = errors.New("ingest: archive has neither twitch_vod_id nor twitch_stream_id")

	// ErrEmptyH264Index indicates an archive's H.264 segment index contains zero segments.
	ErrEmptyH264Index = errors.New("ingest: archive has 0 H.264 segments")

	// ErrArchiveNotFound indicates the requested archive does not exist.
	ErrArchiveNotFound = errors.New("ingest: archive not found")

	// ErrNoBackfillCandidates indicates no missing VODs matched the backfill query.
	ErrNoBackfillCandidates = errors.New("ingest: no missing VODs match the selected filters")

	// ErrNoUnmuteCandidates indicates no ready AV1 archives currently have muted audio ranges.
	ErrNoUnmuteCandidates = errors.New("ingest: no ready AV1 archives with muted audio found")

	// ErrArchiveNotReadyAV1 indicates the requested archive is not in ready AV1 state.
	ErrArchiveNotReadyAV1 = errors.New("ingest: archive is not ready AV1")

	// ErrNoSignalsCandidates indicates all archives with links/chapters and chat already have signals.
	ErrNoSignalsCandidates = errors.New("ingest: no archives need link signal computation")
)
