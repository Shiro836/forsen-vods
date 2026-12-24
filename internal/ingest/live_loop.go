package ingest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

// Run executes the live HLS poll loop until either the stream ends (grace period expires)
// or ctx is cancelled for graceful daemon shutdown.
func (r *LiveRecorder) Run(ctx context.Context) (LiveRunResult, error) {
	if r.archive == nil {
		if _, err := r.Prepare(ctx); err != nil {
			return LiveRunResult{}, err
		}
	}

	pollInterval := r.cfg.HLSPollInterval()
	if pollInterval < 250*time.Millisecond {
		pollInterval = 1200 * time.Millisecond
	}
	disconnectGrace := r.cfg.DisconnectGrace()
	if disconnectGrace <= 0 {
		disconnectGrace = 5 * time.Minute
	}

	lastNewSegmentAt := time.Now()
	lastDBProgressAt := time.Now()
	inGrace := false
	var graceStartedAt time.Time
	graceExpired := false

	enterGrace := func(reason string) {
		if inGrace {
			return
		}
		inGrace = true
		graceStartedAt = time.Now()
		r.setState(StateGracePeriod)
		metrics.LiveEventsTotal.WithLabelValues("grace_entered").Inc()
		r.logger.Warn("entering streamer disconnect grace period",
			"archive_id", r.archive.ID,
			"reason", reason,
			"grace_duration", disconnectGrace,
		)
	}

	for {
		if ctx.Err() != nil {
			break
		}

		if inGrace {
			if time.Since(graceStartedAt) >= disconnectGrace {
				graceExpired = true
				r.logger.Info("disconnect grace period expired; finalizing archive",
					"archive_id", r.archive.ID,
					"recorded_ms", r.recordedMS.Load(),
					"segments", len(r.segIdx.Segments),
				)
				break
			}

			resumed, err := r.tryResumeFromGrace(ctx)
			if err != nil {
				if ctx.Err() != nil {
					break
				}
				if errors.Is(err, twitch.ErrAdFreeAssertionFailed) {
					r.flagAdWarning(ctx)
					r.logger.Error("REFUSING CAPTURE during grace resume: Turbo ad-free assertion failed",
						"archive_id", r.archive.ID,
						"err", err,
					)
				} else {
					r.logger.Debug("grace period poll: stream not resumed yet",
						"archive_id", r.archive.ID,
						"elapsed", time.Since(graceStartedAt).Round(time.Second),
						"err", err,
					)
				}
			} else if resumed {
				inGrace = false
				lastNewSegmentAt = time.Now()
				r.setState(StateRecording)
				metrics.LiveEventsTotal.WithLabelValues("grace_resumed").Inc()
				r.logger.Info("stream resumed within disconnect grace period",
					"archive_id", r.archive.ID,
					"downtime", time.Since(graceStartedAt).Round(time.Second),
				)
				if time.Since(lastDBProgressAt) >= dbProgressUpdateInterval {
					r.persistProgress(ctx)
					lastDBProgressAt = time.Now()
				}
				if !sleepContext(ctx, pollInterval) {
					break
				}
				continue
			}

			if !sleepContext(ctx, gracePollInterval) {
				break
			}
			continue
		}

		// Proactive token refresh before expiry.
		if r.mediaPlaylistURL == "" || r.needsTokenRefresh(time.Now()) {
			if err := r.refreshSourceVariant(ctx); err != nil {
				if ctx.Err() != nil {
					break
				}
				if errors.Is(err, twitch.ErrAdFreeAssertionFailed) {
					metrics.LiveEventsTotal.WithLabelValues("ad_warning").Inc()
					r.flagAdWarning(ctx)
					r.mediaPlaylistURL = ""
					r.logger.Error("REFUSING CAPTURE: proactive Turbo token refresh failed ad-free assertion",
						"archive_id", r.archive.ID,
						"err", err,
					)
					if time.Since(lastNewSegmentAt) > stallThreshold {
						enterGrace("token refresh ad-free assertion failure")
						continue
					}
					if !sleepContext(ctx, adRefusalBackoff) {
						break
					}
					continue
				}
				metrics.LiveEventsTotal.WithLabelValues("token_refresh_error").Inc()
				var statusErr *httpStatusError
				if errors.As(err, &statusErr) && (statusErr.StatusCode == http.StatusNotFound || statusErr.StatusCode == http.StatusGone) {
					enterGrace(fmt.Sprintf("usher returned HTTP %d during token refresh", statusErr.StatusCode))
					continue
				}
				r.logger.Warn("proactive token refresh failed; will retry",
					"archive_id", r.archive.ID,
					"err", err,
				)
				if r.mediaPlaylistURL == "" {
					if time.Since(lastNewSegmentAt) > stallThreshold {
						enterGrace("media playlist unavailable")
						continue
					}
					if !sleepContext(ctx, gracePollInterval) {
						break
					}
					continue
				}
			} else {
				metrics.LiveEventsTotal.WithLabelValues("token_refresh_ok").Inc()
			}
		}

		// Fetch media playlist (with immediate 403 token refresh retry).
		body, statusCode, fetchErr := r.fetchMediaPlaylist(ctx)
		if fetchErr != nil && ctx.Err() != nil {
			break
		}

		if statusCode == http.StatusForbidden || statusCode == http.StatusUnauthorized {
			r.logger.Warn("media playlist returned auth error; refreshing playback token immediately",
				"archive_id", r.archive.ID,
				"status", statusCode,
			)
			if refErr := r.refreshSourceVariant(ctx); refErr != nil {
				if ctx.Err() != nil {
					break
				}
				if errors.Is(refErr, twitch.ErrAdFreeAssertionFailed) {
					r.flagAdWarning(ctx)
					r.mediaPlaylistURL = ""
					r.logger.Error("REFUSING CAPTURE: 403 token refresh failed Turbo ad-free assertion",
						"archive_id", r.archive.ID,
						"err", refErr,
					)
					if !sleepContext(ctx, adRefusalBackoff) {
						break
					}
					continue
				}
				var statusErr *httpStatusError
				if errors.As(refErr, &statusErr) && (statusErr.StatusCode == http.StatusNotFound || statusErr.StatusCode == http.StatusGone) {
					enterGrace(fmt.Sprintf("usher returned HTTP %d after media 403", statusErr.StatusCode))
					continue
				}
				r.logger.Warn("immediate token refresh failed after media auth error",
					"archive_id", r.archive.ID,
					"err", refErr,
				)
				if time.Since(lastNewSegmentAt) > stallThreshold {
					enterGrace("stalled after media auth failure")
					continue
				}
				if !sleepContext(ctx, pollInterval) {
					break
				}
				continue
			}

			body, statusCode, fetchErr = r.fetchMediaPlaylist(ctx)
			if fetchErr != nil && ctx.Err() != nil {
				break
			}
		}

		if statusCode == http.StatusNotFound || statusCode == http.StatusGone {
			enterGrace(fmt.Sprintf("media playlist returned HTTP %d", statusCode))
			continue
		}

		if fetchErr != nil {
			metrics.LiveEventsTotal.WithLabelValues("playlist_poll_error").Inc()
			r.logger.Warn("media playlist poll failed",
				"archive_id", r.archive.ID,
				"status", statusCode,
				"err", fetchErr,
			)
			if time.Since(lastNewSegmentAt) > stallThreshold {
				enterGrace("media playlist stalled for >30s")
				continue
			}
			if !sleepContext(ctx, pollInterval) {
				break
			}
			continue
		}

		pl, err := twitch.ParseMediaPlaylist(body, r.mediaPlaylistURL)
		if err != nil {
			r.logger.Warn("parse media playlist failed",
				"archive_id", r.archive.ID,
				"err", err,
			)
			if time.Since(lastNewSegmentAt) > stallThreshold {
				enterGrace("media playlist parse errors >30s")
				continue
			}
			if !sleepContext(ctx, pollInterval) {
				break
			}
			continue
		}

		committed := r.ingestPlaylistSegments(ctx, pl)
		if committed > 0 {
			lastNewSegmentAt = time.Now()
			if err := r.flushLivePlaylistAndIndex(); err != nil {
				r.logger.Error("failed to upload live playlist/segments.json",
					"archive_id", r.archive.ID,
					"err", err,
				)
			}
			if time.Since(lastDBProgressAt) >= dbProgressUpdateInterval {
				r.persistProgress(ctx)
				lastDBProgressAt = time.Now()
			}
		}

		if ctx.Err() != nil {
			break
		}

		if pl.EndList {
			enterGrace("media playlist emitted #EXT-X-ENDLIST")
			continue
		}

		if committed == 0 && time.Since(lastNewSegmentAt) > stallThreshold {
			enterGrace("no new segments received for >30s")
			continue
		}

		if !sleepContext(ctx, pollInterval) {
			break
		}
	}

	if graceExpired {
		return r.finalizeStreamEnd()
	}

	return r.checkpointShutdown()
}

func (r *LiveRecorder) tryResumeFromGrace(ctx context.Context) (bool, error) {
	variant, expiry, err := r.acquireSourceVariant(ctx)
	if err != nil {
		return false, err
	}

	pollCtx, cancel := context.WithTimeout(ctx, playlistFetchTimeout)
	defer cancel()

	body, statusCode, err := fetchPlaylist(pollCtx, r.httpClient, variant.URL)
	if err != nil {
		return false, err
	}
	if statusCode != http.StatusOK {
		return false, &httpStatusError{URL: variant.URL, StatusCode: statusCode, Status: http.StatusText(statusCode)}
	}

	pl, err := twitch.ParseMediaPlaylist(body, variant.URL)
	if err != nil {
		return false, err
	}
	if pl.EndList {
		return false, errors.New("ingest: grace playlist still has ENDLIST")
	}

	// Check whether this playlist actually contains fresh non-ad segments before resuming.
	hasFresh := false
	for _, seg := range pl.Segments {
		if seg.IsAd {
			continue
		}
		if !r.deduper.IsDuplicate(seg) {
			hasFresh = true
			break
		}
	}
	if !hasFresh {
		return false, errors.New("ingest: grace playlist has no new segments yet")
	}

	r.mediaPlaylistURL = variant.URL
	r.tokenExpiry = expiry
	r.deduper.OnPlaylistRefresh()
	if len(r.segIdx.Segments) > 0 {
		r.forceNextDiscontinuity = true
	}

	committed := r.ingestPlaylistSegments(ctx, pl)
	if committed > 0 {
		if err := r.flushLivePlaylistAndIndex(); err != nil {
			r.logger.Error("failed to flush playlist/index after grace resume", "archive_id", r.archive.ID, "err", err)
		}
		return true, nil
	}
	return false, errors.New("ingest: failed to commit resumed segments")
}

func (r *LiveRecorder) ingestPlaylistSegments(ctx context.Context, pl *twitch.MediaPlaylist) int {
	if pl == nil {
		return 0
	}

	if pl.HasAdMarker {
		r.flagAdWarning(ctx)
		r.logger.Error("AD MARKER DETECTED in live HLS media playlist; refusing ad segments",
			"archive_id", r.archive.ID,
			"reason", pl.AdMarkerReason,
		)
	}

	committed := 0
	for _, seg := range pl.Segments {
		if ctx.Err() != nil {
			break
		}
		if seg.IsAd {
			metrics.IngestSegmentsTotal.WithLabelValues("live", "ad_refused").Inc()
			metrics.LiveEventsTotal.WithLabelValues("ad_warning").Inc()
			r.flagAdWarning(ctx)
			r.logger.Error("REFUSING AD SEGMENT in live HLS playlist",
				"archive_id", r.archive.ID,
				"seq", seg.Seq,
				"uri", seg.URI,
			)
			if len(r.segIdx.Segments) > 0 {
				r.forceNextDiscontinuity = true
			}
			continue
		}
		if r.deduper.IsDuplicate(seg) {
			continue
		}

		// Allow this single in-flight segment up to 10s to finish if daemon SIGTERM arrives mid-transfer.
		segCtx, cancelSeg := inFlightSegmentContext(ctx, segmentTransferTimeout, gracefulShutdownTimeout)
		dlStart := time.Now()
		data, err := downloadSegmentWithRetry(segCtx, r.httpClient, seg.URL, maxSegmentBytes, segmentDownloadAttempts)
		metrics.IngestSegmentFetchDurationSeconds.WithLabelValues("live").Observe(time.Since(dlStart).Seconds())
		if err != nil {
			cancelSeg()
			metrics.IngestSegmentsTotal.WithLabelValues("live", "download_error").Inc()
			r.logger.Warn("failed to download live segment",
				"archive_id", r.archive.ID,
				"source_seq", seg.Seq,
				"url", seg.URL,
				"err", err,
			)
			if len(r.segIdx.Segments) > 0 {
				r.forceNextDiscontinuity = true
			}
			var statusErr *httpStatusError
			if errors.As(err, &statusErr) && (statusErr.StatusCode == http.StatusForbidden || statusErr.StatusCode == http.StatusUnauthorized) {
				// Force immediate token refresh on next tick.
				r.tokenExpiry = time.Time{}
				break
			}
			continue
		}

		seq := r.nextSeq
		segKey := h264SegmentKey(r.archive.ID, seq)
		if err := r.uploadSegmentWithRetry(segCtx, segKey, data); err != nil {
			cancelSeg()
			metrics.IngestSegmentsTotal.WithLabelValues("live", "upload_error").Inc()
			r.logger.Error("failed to upload live segment to MinIO",
				"archive_id", r.archive.ID,
				"seq", seq,
				"key", segKey,
				"err", err,
			)
			if len(r.segIdx.Segments) > 0 {
				r.forceNextDiscontinuity = true
			}
			continue
		}
		cancelSeg()
		metrics.IngestSegmentsTotal.WithLabelValues("live", "ok").Inc()
		metrics.IngestBytesTotal.WithLabelValues("live").Add(float64(len(data)))

		// Commit segment metadata and advance authoritative OffsetClock ONLY after MinIO commit succeeds.
		r.deduper.MarkSeen(seg)

		durMS := seg.DurationMS
		if durMS < 0 {
			durMS = 0
		}
		startMS := r.segIdx.TotalDurationMS
		discontinuity := seg.Discontinuity || r.forceNextDiscontinuity
		if discontinuity {
			metrics.LiveEventsTotal.WithLabelValues("discontinuity").Inc()
		}
		r.forceNextDiscontinuity = false

		pdtStr := ""
		if id3Tag, ok := mediautil.ExtractFirstTwitchID3(data); ok && !id3Tag.IsAd {
			if wt := id3Tag.WallTime(); !wt.IsZero() {
				pdtStr = wt.Format(time.RFC3339Nano)
			}
		}
		if pdtStr == "" && !seg.ProgramDate.IsZero() {
			pdtStr = seg.ProgramDate.UTC().Format(time.RFC3339Nano)
		}

		entry := mediautil.SegmentEntry{
			Seq:           seq,
			Key:           segKey,
			StartMS:       startMS,
			DurationMS:    durMS,
			Bytes:         int64(len(data)),
			Discontinuity: discontinuity,
			Muted:         seg.Muted,
			PDT:           pdtStr,
		}
		r.segIdx.Segments = append(r.segIdx.Segments, entry)
		r.segIdx.TotalDurationMS = startMS + durMS
		r.sourceSizeBytes += int64(len(data))
		r.nextSeq++
		r.advanceOffsetClock(r.segIdx.TotalDurationMS)
		if sess := r.getLiveLinkSession(); sess != nil {
			sess.OnSegment(startMS, durMS, data, r.CurrentGameName())
		}
		committed++
	}

	return committed
}

func (r *LiveRecorder) uploadSegmentWithRetry(ctx context.Context, key string, data []byte) error {
	var lastErr error
	for attempt := 0; attempt < segmentDownloadAttempts; attempt++ {
		if err := r.store.PutBytes(ctx, key, data, "video/mp2t", ""); err == nil {
			return nil
		} else {
			lastErr = err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt+1 < segmentDownloadAttempts {
			wait := segmentRetryBaseWait << attempt
			if !sleepContext(ctx, wait) {
				return ctx.Err()
			}
		}
	}
	return lastErr
}

func (r *LiveRecorder) acquireSourceVariant(ctx context.Context) (*twitch.Variant, time.Time, error) {
	tok, err := r.gql.GetLivePlaybackToken(ctx, r.cfg.TwitchChannelLogin)
	if err != nil {
		if errors.Is(err, twitch.ErrAdFreeAssertionFailed) {
			r.logger.Error("REFUSING CAPTURE: live PlaybackAccessToken failed Turbo ad-free guarantee",
				"channel", r.cfg.TwitchChannelLogin,
				"err", err,
			)
		}
		return nil, time.Time{}, err
	}

	masterURL := twitch.LiveMasterPlaylistURL(r.cfg.TwitchChannelLogin, tok)
	fetchCtx, cancel := context.WithTimeout(ctx, playlistFetchTimeout)
	defer cancel()

	body, statusCode, err := fetchPlaylist(fetchCtx, r.httpClient, masterURL)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("ingest: fetch usher master playlist: %w", err)
	}
	if statusCode != http.StatusOK {
		return nil, time.Time{}, &httpStatusError{
			URL:        masterURL,
			StatusCode: statusCode,
			Status:     http.StatusText(statusCode),
		}
	}

	variants, err := twitch.ParseMasterPlaylist(body)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("ingest: parse usher master playlist: %w", err)
	}

	minHeight := r.cfg.TwitchMinSourceHeight
	if minHeight < 1080 {
		minHeight = 1080
	}
	variant, err := twitch.SelectSourceVariant(variants, minHeight)
	if err != nil {
		r.logger.Error("REFUSING CAPTURE: no >=1080p chunked source variant available",
			"channel", r.cfg.TwitchChannelLogin,
			"min_height", minHeight,
			"err", err,
		)
		return nil, time.Time{}, err
	}
	if variant.Width < minSourceWidth {
		err := fmt.Errorf("%w: chunked source width %d < %d (%dx%d)",
			twitch.ErrNo1080pSource, variant.Width, minSourceWidth, variant.Width, variant.Height)
		r.logger.Error("REFUSING CAPTURE: source variant width below 1920",
			"channel", r.cfg.TwitchChannelLogin,
			"width", variant.Width,
			"height", variant.Height,
		)
		return nil, time.Time{}, err
	}

	return variant, tok.ExpiresAt(), nil
}

func (r *LiveRecorder) refreshSourceVariant(ctx context.Context) error {
	variant, expiry, err := r.acquireSourceVariant(ctx)
	if err != nil {
		return err
	}
	r.mediaPlaylistURL = variant.URL
	r.tokenExpiry = expiry
	r.deduper.OnPlaylistRefresh()
	r.logger.Info("refreshed live playback token and Usher variant URL",
		"archive_id", r.archive.ID,
		"token_expires", expiry.Format(time.RFC3339),
	)
	return nil
}

func (r *LiveRecorder) needsTokenRefresh(now time.Time) bool {
	if r.tokenExpiry.IsZero() {
		return true
	}
	lead := r.cfg.TokenRefreshLead()
	if lead <= 0 {
		lead = 2 * time.Minute
	}
	return !now.Add(lead).Before(r.tokenExpiry)
}

func (r *LiveRecorder) fetchMediaPlaylist(ctx context.Context) (string, int, error) {
	pollCtx, cancel := context.WithTimeout(ctx, playlistFetchTimeout)
	defer cancel()
	return fetchPlaylist(pollCtx, r.httpClient, r.mediaPlaylistURL)
}

func (r *LiveRecorder) flushLivePlaylistAndIndex() error {
	flushCtx, cancel := context.WithTimeout(context.Background(), gracefulShutdownTimeout)
	defer cancel()

	m3u8 := RenderHLSPlaylist(r.segIdx, false)
	if err := r.store.PutBytes(flushCtx, r.hlsH264Key, []byte(m3u8), "application/vnd.apple.mpegurl", ""); err != nil {
		return fmt.Errorf("ingest: upload live playlist %q: %w", r.hlsH264Key, err)
	}
	if err := r.store.PutSegmentIndex(flushCtx, r.segmentIndexKey, r.segIdx); err != nil {
		return fmt.Errorf("ingest: upload live segment index %q: %w", r.segmentIndexKey, err)
	}
	return nil
}

func (r *LiveRecorder) persistProgress(ctx context.Context) {
	chatChunks := 0
	if r.chatChunkCountFn != nil {
		chatChunks = r.chatChunkCountFn()
	}
	dbCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := r.db.UpdateArchiveProgress(dbCtx, r.archive.ID, r.segIdx.TotalDurationMS, r.sourceSizeBytes, chatChunks); err != nil {
		if ctx.Err() == nil {
			r.logger.Warn("failed to update archive progress in DB",
				"archive_id", r.archive.ID,
				"err", err,
			)
		}
	}
}

func (r *LiveRecorder) flagAdWarning(_ context.Context) {
	r.hasAdWarning.Store(true)
	if r.archive == nil {
		return
	}
	r.flagAdWarningForID(r.archive.ID)
}

func (r *LiveRecorder) flagAdWarningForID(archiveID uuid.UUID) {
	r.hasAdWarning.Store(true)
	if archiveID == uuid.Nil {
		return
	}
	dbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.db.SetArchiveAdWarning(dbCtx, archiveID, true); err != nil {
		r.logger.Warn("failed to set archive ad warning in DB",
			"archive_id", archiveID,
			"err", err,
		)
	}
}
