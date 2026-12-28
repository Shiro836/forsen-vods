package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

type activeSession struct {
	archiveID  uuid.UUID
	streamID   string
	liveRec    *LiveRecorder
	chatRec    *chat.LiveRecorder
	lastGameID string
	lastTitle  string
	hasChapter bool
}

func (m *Manager) startSession(ctx context.Context, broadcasterID string, stream *twitch.Stream, resumeArchive *db.Archive) error {
	m.activeMu.Lock()
	if m.active != nil || m.startingSession {
		m.activeMu.Unlock()
		return nil
	}
	m.startingSession = true
	m.activeMu.Unlock()
	defer func() {
		m.activeMu.Lock()
		m.startingSession = false
		m.activeMu.Unlock()
	}()

	liveRec, err := NewLiveRecorder(LiveRecorderConfig{
		Config:        m.cfg,
		DB:            m.db,
		Store:         m.store,
		GQL:           m.gql,
		HTTPClient:    m.httpClient,
		Logger:        m.logger,
		Stream:        stream,
		ResumeArchive: resumeArchive,
	})
	if err != nil {
		return err
	}

	archive, err := liveRec.Prepare(ctx)
	if err != nil {
		if errors.Is(err, twitch.ErrAdFreeAssertionFailed) {
			m.snapMu.Lock()
			m.snap.HasAdWarn = true
			m.snapMu.Unlock()
		}
		return err
	}
	m.publishArchiveUpdated(archive.ID, map[string]any{
		"status": db.StatusRecording,
		"reason": "recording_started",
	})

	chatCfg := chat.LiveRecorderConfig{
		ArchiveID:     archive.ID,
		ChannelLogin:  m.cfg.TwitchChannelLogin,
		BroadcasterID: broadcasterID,
		Clock:         liveRec,
		BucketMS:      m.cfg.ChatChunkDurationMS,
		TailFlush:     m.cfg.ChatTailFlush(),
		EmoteRefresh:  m.cfg.EmoteRefreshInterval(),
		DB:            m.db,
		Store:         m.store,
		Mirror:        m.emoteMirror,
		Logger:        m.logger,
	}
	if m.eventBus != nil {
		chatCfg.Events = m.eventBus
	}
	chatRec, err := chat.NewLiveRecorder(chatCfg)
	if err != nil {
		if resumeArchive == nil {
			failCtx, cancelFail := context.WithTimeout(context.Background(), 5*time.Second)
			if failErr := m.db.MarkArchiveFailed(failCtx, archive.ID, fmt.Sprintf("init live chat recorder: %v", err)); failErr != nil {
				m.logger.Warn("failed to mark archive failed after chat init error", "archive_id", archive.ID, "err", failErr)
			}
			cancelFail()
		}
		return fmt.Errorf("ingest: init live chat recorder: %w", err)
	}

	if stream != nil {
		liveRec.SetCurrentGameName(stream.GameName)
	}
	if m.cfg.LinksExtractEnabled && m.liveLinkObs != nil {
		if linkSess, lErr := m.liveLinkObs.StartLiveSession(archive.ID, archive.Width, archive.Height); lErr != nil {
			m.logger.Warn("failed to start live link tracker session",
				"archive_id", archive.ID,
				"err", lErr,
			)
		} else if linkSess != nil {
			liveRec.SetLiveLinkSession(linkSess)
		}
	}

	// Chat recorder uses its own lifecycle context so LiveRecorder can finish an in-flight
	// segment on SIGTERM and stop/seal chat in strict order.
	chatCtx, cancelChat := context.WithCancel(context.Background())
	chatDone := make(chan struct{})
	go func() {
		defer close(chatDone)
		if err := chatRec.Run(chatCtx); err != nil {
			m.logger.Warn("live chat recorder exited with error",
				"archive_id", archive.ID,
				"err", err,
			)
		}
	}()

	stopChat := func(stopCtx context.Context) int {
		if err := chatRec.Stop(stopCtx); err != nil {
			m.logger.Warn("stop live chat recorder failed",
				"archive_id", archive.ID,
				"err", err,
			)
		}
		cancelChat()
		select {
		case <-chatDone:
		case <-stopCtx.Done():
		}
		return chatRec.ChunkCount()
	}
	liveRec.SetChatHooks(chatRec.ChunkCount, stopChat)

	streamID := derefString(archive.TwitchStreamID)
	if streamID == "" && stream != nil {
		streamID = stream.ID
	}

	sess := &activeSession{
		archiveID: archive.ID,
		streamID:  streamID,
		liveRec:   liveRec,
		chatRec:   chatRec,
	}

	// When resuming, seed last chapter state so we don't duplicate an unchanged chapter.
	if resumeArchive != nil {
		if chapters, chErr := m.db.ListChapters(ctx, archive.ID); chErr == nil && len(chapters) > 0 {
			last := chapters[len(chapters)-1]
			sess.lastGameID = last.GameID
			sess.lastTitle = last.Title
			sess.hasChapter = true
		}
	}

	m.activeMu.Lock()
	m.active = sess
	m.activeMu.Unlock()

	if stream != nil {
		m.recordLiveTelemetry(ctx, sess, stream)
	} else {
		m.snapMu.Lock()
		prevState := m.snap.State
		m.snap = LiveSnapshot{
			State:      liveRec.State(),
			ArchiveID:  archive.ID,
			Title:      archive.Title,
			DurationMS: liveRec.CurrentOffsetMS(),
			HasAdWarn:  liveRec.HasAdWarning(),
		}
		snap := m.snap
		m.snapMu.Unlock()
		if prevState != snap.State {
			m.publishLiveEvent(events.LiveStateChanged, snap)
		}
	}

	liveRec.SetOnStateChange(func(state string) {
		m.snapMu.Lock()
		prevState := m.snap.State
		if state == StateOffline {
			m.snap = LiveSnapshot{State: StateOffline}
		} else {
			m.snap.State = state
			m.snap.ArchiveID = sess.archiveID
			m.snap.DurationMS = liveRec.CurrentOffsetMS()
			m.snap.HasAdWarn = liveRec.HasAdWarning()
		}
		snap := m.snap
		m.snapMu.Unlock()
		if prevState != state {
			m.publishLiveEvent(events.LiveStateChanged, snap)
		}
	})

	m.sessionWG.Add(1)
	go func() {
		defer m.sessionWG.Done()
		defer func() {
			// Safety net: ensure chat goroutine always terminates even if Run returns early.
			cancelChat()
			select {
			case <-chatDone:
			case <-time.After(10 * time.Second):
			}

			m.activeMu.Lock()
			if m.active == sess {
				m.active = nil
			}
			m.activeMu.Unlock()

			m.snapMu.Lock()
			prevState := m.snap.State
			m.snap = LiveSnapshot{State: StateOffline}
			snap := m.snap
			m.snapMu.Unlock()
			if prevState != StateOffline {
				m.publishLiveEvent(events.LiveStateChanged, snap)
			}
		}()

		res, runErr := liveRec.Run(ctx)
		if runErr != nil {
			m.logger.Error("live recorder terminated with error",
				"archive_id", archive.ID,
				"err", runErr,
			)
		}

		if res.Finalized && ctx.Err() == nil {
			m.publishArchiveUpdated(res.ArchiveID, map[string]any{
				"status":      db.StatusRecorded,
				"duration_ms": res.DurationMS,
				"reason":      "recording_finalized",
			})
			title := res.Title
			if title == "" {
				title = archive.Title
			}
			batchCtx, batchCancel := context.WithTimeout(ctx, 15*time.Second)
			if _, bErr := m.EnqueuePostStreamBatch(batchCtx, res.ArchiveID, res.StreamID, title); bErr != nil {
				m.logger.Error("failed to enqueue post-stream DAG batch",
					"archive_id", res.ArchiveID,
					"stream_id", res.StreamID,
					"err", bErr,
				)
			}
			batchCancel()
		}
	}()

	return nil
}

func (m *Manager) recordLiveTelemetry(ctx context.Context, sess *activeSession, stream *twitch.Stream) {
	offsetMS := sess.liveRec.CurrentOffsetMS()
	sess.liveRec.SetCurrentGameName(stream.GameName)

	m.activeMu.Lock()
	changed := !sess.hasChapter || stream.GameID != sess.lastGameID || stream.Title != sess.lastTitle
	m.activeMu.Unlock()

	if changed {
		gameName, boxArtURL := m.ensureGameCached(ctx, stream.GameID, stream.GameName)
		_, err := m.db.InsertChapterAndClosePrevious(ctx, db.ArchiveChapter{
			ArchiveID: sess.archiveID,
			OffsetMS:  offsetMS,
			GameID:    stream.GameID,
			GameName:  gameName,
			Title:     stream.Title,
			BoxArtURL: boxArtURL,
		})
		if err != nil {
			if ctx.Err() == nil {
				m.logger.Warn("failed to insert live chapter",
					"archive_id", sess.archiveID,
					"offset_ms", offsetMS,
					"game", gameName,
					"err", err,
				)
			}
		} else {
			m.activeMu.Lock()
			sess.lastGameID = stream.GameID
			sess.lastTitle = stream.Title
			sess.hasChapter = true
			m.activeMu.Unlock()
			m.publishArchiveUpdated(sess.archiveID, map[string]any{
				"game_name": gameName,
				"title":     stream.Title,
				"reason":    "chapter_changed",
			})
		}
	}

	if err := m.db.InsertViewerSample(ctx, db.ViewerSample{
		ArchiveID:   sess.archiveID,
		OffsetMS:    offsetMS,
		ViewerCount: stream.ViewerCount,
	}); err != nil && ctx.Err() == nil {
		m.logger.Warn("failed to insert viewer sample",
			"archive_id", sess.archiveID,
			"offset_ms", offsetMS,
			"err", err,
		)
	}

	m.snapMu.Lock()
	prevState := m.snap.State
	m.snap = LiveSnapshot{
		State:       sess.liveRec.State(),
		ArchiveID:   sess.archiveID,
		Title:       stream.Title,
		GameName:    stream.GameName,
		ViewerCount: stream.ViewerCount,
		DurationMS:  offsetMS,
		HasAdWarn:   sess.liveRec.HasAdWarning(),
	}
	snap := m.snap
	m.snapMu.Unlock()

	if prevState != snap.State {
		m.publishLiveEvent(events.LiveStateChanged, snap)
	} else {
		m.publishLiveEvent(events.LiveTelemetry, snap)
	}
}

func (m *Manager) ensureGameCached(ctx context.Context, gameID, fallbackName string) (name string, boxArtURL string) {
	name = strings.TrimSpace(fallbackName)
	gameID = strings.TrimSpace(gameID)
	if gameID == "" {
		return name, ""
	}

	cached, err := m.db.GetGame(ctx, gameID)
	if err == nil && cached != nil {
		if name == "" {
			name = cached.Name
		}
		return name, cached.BoxArtURL
	}

	games, err := m.helix.GetGames(ctx, []string{gameID})
	if err != nil {
		if ctx.Err() == nil {
			m.logger.Warn("helix GetGames failed; using fallback game metadata",
				"game_id", gameID,
				"err", err,
			)
		}
		return name, ""
	}
	if len(games) == 0 {
		return name, ""
	}

	g := games[0]
	if g.Name != "" {
		name = g.Name
	}
	if err := m.db.UpsertGame(ctx, db.Game{
		GameID:    g.ID,
		Name:      name,
		BoxArtURL: g.BoxArtURL,
		IGDBID:    g.IGDBID,
	}); err != nil && ctx.Err() == nil {
		m.logger.Warn("failed to upsert game cache", "game_id", g.ID, "err", err)
	}
	return name, g.BoxArtURL
}
