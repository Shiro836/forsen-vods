package links

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

const (
	liveSegmentQueueCap = 6
	liveOpTimeout       = 15 * time.Second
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
	workDir           string
	tracker           *StripTracker
	coalescer         *SpanCoalescer
	hideMergeWindowMS int64
	metaCache         map[string]*VideoMeta
	extractStripFn    func(ctx context.Context, tsBytes []byte, layout StripLayout) ([]byte, error)

	queue chan liveQueueItem
	wg    sync.WaitGroup

	stateMu        sync.Mutex
	inJustChatting bool
	closed         bool

	persistMu     sync.Mutex
	lastPersisted *db.ArchiveLink
	linksEmitted  int
}

// StartLiveSession initializes a background LiveSession for an active live archive.
// Call OnSegment for each committed 2s MPEG-TS segment and Close when recording ends.
func (e *Extractor) StartLiveSession(archiveID uuid.UUID, frameW, frameH int) (*LiveSession, error) {
	if e == nil {
		return nil, fmt.Errorf("links: extractor is nil")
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
	workDir, err := e.ensureWorkDir(filepath.Join("links", "live-"+archiveID.String()+"-"+uuid.NewString()[:8]))
	if err != nil {
		return nil, err
	}

	layout := NewStripLayout(frameW, frameH)
	minPresenceMS, hideMergeWindowMS := e.coalesceParams()
	if extractStripFn == nil {
		ffmpegBin := e.ffmpegBin()
		extractStripFn = func(ctx context.Context, tsBytes []byte, l StripLayout) ([]byte, error) {
			return ExtractSingleKeyframeStrip(ctx, ffmpegBin, tsBytes, l)
		}
	}

	s := &LiveSession{
		extractor:         e,
		store:             linkStore,
		archiveID:         archiveID,
		layout:            layout,
		workDir:           workDir,
		tracker:           NewStripTracker(layout, workDir, e.OCRFunc, e.logger),
		coalescer:         NewSpanCoalescer(minPresenceMS, hideMergeWindowMS),
		hideMergeWindowMS: hideMergeWindowMS,
		metaCache:         make(map[string]*VideoMeta),
		extractStripFn:    extractStripFn,
		queue:             make(chan liveQueueItem, liveSegmentQueueCap),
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

	s.stateMu.Lock()
	if s.closed {
		s.stateMu.Unlock()
		return
	}
	wasJustChatting := s.inJustChatting
	s.inJustChatting = justChatting
	s.stateMu.Unlock()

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
		s.extractor.logger.Debug("live links tracker queue full; skipping segment",
			"archive_id", s.archiveID,
			"offset_ms", offsetMS,
		)
	}
}

// Close stops the background worker, drains queued segments, optionally flushes the
// final open link span (true when broadcast finalized, false on restart checkpoint),
// and removes the session scratch directory.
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
	s.stateMu.Unlock()

	close(s.queue)
	s.wg.Wait()

	if finalize {
		if seg := s.coalescer.Flush(); seg != nil {
			ctx, cancel := context.WithTimeout(context.Background(), liveOpTimeout)
			s.persistFinalizedSegment(ctx, *seg)
			cancel()
		}
	}

	if s.workDir != "" {
		_ = os.RemoveAll(s.workDir)
	}
}

func (s *LiveSession) run() {
	defer s.wg.Done()

	for item := range s.queue {
		ctx, cancel := context.WithTimeout(context.Background(), liveOpTimeout)
		if item.flushSpan {
			if seg := s.coalescer.Flush(); seg != nil {
				s.persistFinalizedSegment(ctx, *seg)
			}
			cancel()
			continue
		}

		stripBuf, err := s.extractStripFn(ctx, item.tsBytes, s.layout)
		if err != nil {
			s.extractor.logger.Debug("live links keyframe strip extraction failed",
				"archive_id", s.archiveID,
				"offset_ms", item.offsetMS,
				"error", err,
			)
			cancel()
			continue
		}

		obs, _, err := s.tracker.ObserveStrip(ctx, item.offsetMS, stripBuf)
		if err != nil {
			s.extractor.logger.Warn("live links observe strip failed",
				"archive_id", s.archiveID,
				"offset_ms", item.offsetMS,
				"error", err,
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
	resolved, ok := s.extractor.resolveAndMirrorSegment(ctx, s.archiveID, seg, s.metaCache, nil)
	if !ok {
		return
	}

	if s.store == nil {
		return
	}

	s.persistMu.Lock()
	prev := s.lastPersisted
	s.persistMu.Unlock()

	// Homoglyph-safe merge: if the previously persisted link resolved to the exact same
	// verified YouTubeID within hideMergeWindowMS (e.g. OCR flipped I/l across hide/return
	// or a restart checkpoint), extend the existing row in place rather than duplicating.
	if prev != nil &&
		prev.Kind == db.LinkKindYouTube &&
		prev.YouTubeID != "" &&
		prev.YouTubeID == resolved.YouTubeID &&
		resolved.StartMS-prev.EndMS <= s.hideMergeWindowMS {
		newEndMS := resolved.EndMS
		if prev.EndMS > newEndMS {
			newEndMS = prev.EndMS
		}
		newWatchedMS := newEndMS - prev.StartMS
		if newWatchedMS < 0 {
			newWatchedMS = 0
		}
		updated, err := s.store.UpdateArchiveLinkSpan(ctx, prev.ID, newEndMS, newWatchedMS, resolved.YTStartSec)
		if err != nil {
			s.extractor.logger.Warn("live links failed to extend existing archive link",
				"archive_id", s.archiveID,
				"link_id", prev.ID,
				"youtube_id", resolved.YouTubeID,
				"error", err,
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
	}

	created, err := s.store.CreateArchiveLink(ctx, resolved)
	if err != nil {
		s.extractor.logger.Warn("live links failed to persist archive link",
			"archive_id", s.archiveID,
			"youtube_id", resolved.YouTubeID,
			"error", err,
		)
		return
	}

	s.persistMu.Lock()
	s.lastPersisted = created
	s.linksEmitted++
	total := s.linksEmitted
	s.persistMu.Unlock()

	s.extractor.publishLinksUpdated(s.archiveID, db.LinksScanOK, total)
	s.extractor.logger.Info("live link extracted",
		"archive_id", s.archiveID,
		"youtube_id", created.YouTubeID,
		"title", created.Title,
		"start_ms", created.StartMS,
		"watched_ms", created.WatchedMS,
	)
}
