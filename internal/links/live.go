package links

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	liveSegmentQueueCap    = 6
	liveOpTimeout          = 20 * time.Second
	liveDrainTimeoutFast   = 5 * time.Second
	liveDrainTimeoutFinish = 20 * time.Second
)

type liveQueueItem struct {
	offsetMS  int64
	tsBytes   []byte
	flushSpan bool
}

// LiveLinkStore defines the narrow DB persistence interface required by LiveSession,
// satisfied by *db.Store and cleanly mockable in unit tests.
type LiveLinkStore interface {
	ListArchiveLinks(ctx context.Context, archiveID uuid.UUID) ([]db.ArchiveLink, error)
	CreateArchiveLink(ctx context.Context, link db.ArchiveLink) (*db.ArchiveLink, error)
	UpdateArchiveLinkSpan(ctx context.Context, id uuid.UUID, endMS, watchedMS int64, ytStartSec int) (*db.ArchiveLink, error)
	UpgradeArchiveLink(ctx context.Context, link db.ArchiveLink) (*db.ArchiveLink, error)
}

// LiveSession incrementally tracks YouTube reaction links during an active live broadcast
// using the exact same StripLayout, StripTracker, SpanCoalescer, and YouTubeResolver
// components as offline VOD scanning.
//
// Finalized links are persisted and broadcast over SSE the moment the streamer switches
// to a different link, hides the browser past hideMergeWindowMS, leaves Just Chatting,
// or ends the broadcast — preventing premature duplicates when a hidden link is reopened.
type LiveSession struct {
	extractor         *Extractor
	store             LiveLinkStore
	archiveID         uuid.UUID
	layout            StripLayout
	tracker           *StripTracker
	coalescer         *SpanCoalescer
	hideMergeWindowMS int64
	metaCache         map[string]*VideoMeta
	extractStripFn    func(ctx context.Context, tsBytes []byte, layout StripLayout) ([]byte, error)

	queue     chan liveQueueItem
	runCtx    context.Context
	cancelRun context.CancelFunc
	wg        sync.WaitGroup

	drainTimeoutFast   time.Duration
	drainTimeoutFinish time.Duration

	stateMu        sync.RWMutex
	inJustChatting atomic.Bool
	closed         bool

	persistMu     sync.Mutex
	lastPersisted *db.ArchiveLink
	linksEmitted  int
}

// StartLiveSession initializes a background LiveSession for an active live archive.
// Call OnSegment for each committed 2s MPEG-TS segment and Close when recording ends.
func (e *Extractor) StartLiveSession(archiveID uuid.UUID, frameW, frameH int) (*LiveSession, error) {
	if e == nil {
		return nil, fmt.Errorf("%w: extractor is nil", ErrMissingDependency)
	}
	if e.Vision == nil {
		return nil, ErrVisionNotConfigured
	}
	var linkStore LiveLinkStore
	if e.store != nil {
		linkStore = e.store
	}
	return e.startLiveSessionWithStore(archiveID, frameW, frameH, linkStore, nil)
}

func (e *Extractor) startLiveSessionWithStore(
	archiveID uuid.UUID,
	frameW, frameH int,
	linkStore LiveLinkStore,
	extractStripFn func(ctx context.Context, tsBytes []byte, layout StripLayout) ([]byte, error),
) (*LiveSession, error) {
	if e == nil {
		return nil, fmt.Errorf("%w: extractor is nil", ErrMissingDependency)
	}
	if e.Vision == nil {
		return nil, ErrVisionNotConfigured
	}

	layout := e.stripLayout(frameW, frameH)
	minPresenceMS, hideMergeWindowMS := e.coalesceParams()
	if extractStripFn == nil {
		ffmpegBin := e.ffmpegBin()
		extractStripFn = func(ctx context.Context, tsBytes []byte, l StripLayout) ([]byte, error) {
			return ExtractSingleKeyframeStrip(ctx, ffmpegBin, tsBytes, l)
		}
	}

	runCtx, cancelRun := context.WithCancel(context.Background())

	s := &LiveSession{
		extractor:          e,
		store:              linkStore,
		archiveID:          archiveID,
		layout:             layout,
		tracker:            NewStripTracker(layout, e.Vision, e.logger),
		coalescer:          NewSpanCoalescer(minPresenceMS, hideMergeWindowMS),
		hideMergeWindowMS:  hideMergeWindowMS,
		metaCache:          make(map[string]*VideoMeta),
		extractStripFn:     extractStripFn,
		queue:              make(chan liveQueueItem, liveSegmentQueueCap),
		runCtx:             runCtx,
		cancelRun:          cancelRun,
		drainTimeoutFast:   liveDrainTimeoutFast,
		drainTimeoutFinish: liveDrainTimeoutFinish,
	}

	// Pre-load the most recent auto link when resuming an existing live archive so
	// returning to the same video across a daemon restart merges cleanly without duplicates.
	if linkStore != nil {
		loadCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if existing, listErr := linkStore.ListArchiveLinks(loadCtx, archiveID); listErr == nil {
			for i := len(existing) - 1; i >= 0; i-- {
				if existing[i].Source == db.LinkSourceAuto && existing[i].Kind == db.LinkKindYouTube {
					cp := existing[i]
					s.lastPersisted = &cp
					break
				}
			}
			s.linksEmitted = len(existing)
		}
		cancel()
	}

	s.wg.Add(1)
	go s.run()
	return s, nil
}

func isJustChattingGame(gameName string) bool {
	return strings.EqualFold(strings.TrimSpace(gameName), "Just Chatting")
}

// OnSegment queues a newly committed live MPEG-TS segment for asynchronous link tracking.
// It is strictly non-blocking so live HLS capture is never delayed, and performs zero
// allocations when the broadcast is outside Just Chatting.
func (s *LiveSession) OnSegment(offsetMS int64, _ int64, tsBytes []byte, gameName string) {
	if s == nil {
		return
	}

	justChatting := isJustChattingGame(gameName)

	// Hold RLock across both the closed check and the non-blocking channel send so
	// Close(finalize) holding exclusive Lock can never close s.queue concurrently
	// with a send (preventing send-on-closed-channel panics). Safe because default
	// guarantees the select never blocks.
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()

	if s.closed {
		return
	}

	wasJustChatting := s.inJustChatting.Swap(justChatting)
	if !justChatting {
		if wasJustChatting {
			// Streamer switched out of Just Chatting: flush any open link immediately.
			select {
			case s.queue <- liveQueueItem{offsetMS: offsetMS, flushSpan: true}:
			default:
			}
		}
		return
	}

	if len(tsBytes) == 0 {
		return
	}

	buf := make([]byte, len(tsBytes))
	copy(buf, tsBytes)

	select {
	case s.queue <- liveQueueItem{offsetMS: offsetMS, tsBytes: buf}:
	default:
		// Never stall live ingest if CPU is momentarily busy; skipping a single 2s frame
		// is completely harmless because spans stay open across hideMergeWindowMS.
		s.extractor.logger.Warn("live links tracker queue full; skipping segment",
			"archive_id", s.archiveID,
			"offset_ms", offsetMS,
		)
	}
}

// Close stops the background worker, drains queued segments within a bounded timeout,
// and optionally flushes the final open link span (true when broadcast finalized,
// false on restart checkpoint).
func (s *LiveSession) Close(finalize bool) {
	if s == nil {
		return
	}

	s.stateMu.Lock()
	if s.closed {
		s.stateMu.Unlock()
		return
	}
	s.closed = true
	close(s.queue)
	s.stateMu.Unlock()

	drainTimeout := s.drainTimeoutFinish
	if drainTimeout <= 0 {
		drainTimeout = liveDrainTimeoutFinish
	}
	if !finalize {
		s.cancelRun()
		drainTimeout = s.drainTimeoutFast
		if drainTimeout <= 0 {
			drainTimeout = liveDrainTimeoutFast
		}
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(drainTimeout)
	defer timer.Stop()

	timedOut := false
	select {
	case <-done:
	case <-timer.C:
		timedOut = true
		s.cancelRun()
		s.extractor.logger.Warn("live links session drain timed out; cancelling worker",
			"archive_id", s.archiveID,
			"finalize", finalize,
			"timeout", drainTimeout,
		)
		<-done
	}

	s.cancelRun()

	if finalize && !timedOut {
		if seg := s.coalescer.Flush(); seg != nil {
			ctx, cancel := context.WithTimeout(context.Background(), liveOpTimeout)
			s.persistFinalizedSegment(ctx, *seg)
			cancel()
		}
	}
}

func (s *LiveSession) run() {
	defer s.wg.Done()

	for item := range s.queue {
		if s.runCtx.Err() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(s.runCtx, liveOpTimeout)
		if item.flushSpan {
			if seg := s.coalescer.Flush(); seg != nil {
				s.persistFinalizedSegment(ctx, *seg)
			}
			cancel()
			continue
		}

		stripBuf, err := s.extractStripFn(ctx, item.tsBytes, s.layout)
		if err != nil {
			s.extractor.logger.Warn("live links keyframe strip extraction failed",
				"archive_id", s.archiveID,
				"offset_ms", item.offsetMS,
				"err", err,
			)
			cancel()
			continue
		}

		obs, _, err := s.tracker.ObserveStrip(ctx, item.offsetMS, stripBuf)
		if err != nil {
			s.extractor.logger.Warn("live links observe strip failed",
				"archive_id", s.archiveID,
				"offset_ms", item.offsetMS,
				"err", err,
			)
			cancel()
			continue
		}

		if seg := s.coalescer.Push(obs); seg != nil {
			s.persistFinalizedSegment(ctx, *seg)
		}
		cancel()
	}
}

func (s *LiveSession) persistFinalizedSegment(ctx context.Context, seg RawSegment) {
	resolved, ok := s.extractor.resolveAndMirrorSegmentOpts(ctx, s.archiveID, seg, s.metaCache, nil, true, "live")
	if !ok {
		return
	}

	if s.store == nil {
		return
	}

	s.persistMu.Lock()
	prev := s.lastPersisted
	s.persistMu.Unlock()

	// Homoglyph- and OCR-typo-safe merge: reuse the exact same adjacent-merge policy as
	// offline MergeAdjacentResolvedLinks (exact ID or Levenshtein <= 2 when at least one
	// side is unresolved, always preferring the verified ID and metadata).
	if prev != nil {
		switch classifyAdjacentMerge(*prev, resolved, s.hideMergeWindowMS) {
		case adjacentMergeExtend:
			newEndMS := max(resolved.EndMS, prev.EndMS)
			newWatchedMS := max(int64(0), newEndMS-prev.StartMS)
			updated, err := s.store.UpdateArchiveLinkSpan(ctx, prev.ID, newEndMS, newWatchedMS, resolved.YTStartSec)
			if err != nil {
				s.extractor.logger.Warn("live links failed to extend existing archive link",
					"archive_id", s.archiveID,
					"link_id", prev.ID,
					"youtube_id", resolved.YouTubeID,
					"err", err,
				)
				return
			}
			s.persistMu.Lock()
			s.lastPersisted = updated
			total := s.linksEmitted
			s.persistMu.Unlock()
			s.extractor.publishLinksUpdated(s.archiveID, db.LinksScanOK, total)
			s.extractor.logger.Info("live link span extended",
				"archive_id", s.archiveID,
				"youtube_id", updated.YouTubeID,
				"title", updated.Title,
				"watched_ms", updated.WatchedMS,
			)
			return
		case adjacentMergeUpgrade:
			upgraded := mergeUpgradedLink(*prev, resolved)
			updated, err := s.store.UpgradeArchiveLink(ctx, upgraded)
			if err != nil {
				s.extractor.logger.Warn("live links failed to upgrade existing archive link",
					"archive_id", s.archiveID,
					"link_id", prev.ID,
					"youtube_id", upgraded.YouTubeID,
					"err", err,
				)
				return
			}
			s.persistMu.Lock()
			s.lastPersisted = updated
			total := s.linksEmitted
			s.persistMu.Unlock()
			s.extractor.publishLinksUpdated(s.archiveID, db.LinksScanOK, total)
			s.extractor.logger.Info("live link upgraded with verified metadata",
				"archive_id", s.archiveID,
				"youtube_id", updated.YouTubeID,
				"title", updated.Title,
				"watched_ms", updated.WatchedMS,
			)
			return
		}
	}

	created, err := s.store.CreateArchiveLink(ctx, resolved)
	if err != nil {
		s.extractor.logger.Warn("live links failed to persist archive link",
			"archive_id", s.archiveID,
			"youtube_id", resolved.YouTubeID,
			"err", err,
		)
		return
	}

	s.persistMu.Lock()
	s.lastPersisted = created
	s.linksEmitted++
	total := s.linksEmitted
	s.persistMu.Unlock()

	metrics.LinksExtractedTotal.WithLabelValues("live").Inc()
	s.extractor.publishLinksUpdated(s.archiveID, db.LinksScanOK, total)
	s.extractor.logger.Info("live link extracted",
		"archive_id", s.archiveID,
		"youtube_id", created.YouTubeID,
		"title", created.Title,
		"start_ms", created.StartMS,
		"watched_ms", created.WatchedMS,
	)
}
