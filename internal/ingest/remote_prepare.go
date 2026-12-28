package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/transcode"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

// PrepareRemoteOptions configures PrepareRemoteBackfill.
type PrepareRemoteOptions struct {
	VODID         string
	Limit         int
	SkipChat      bool
	SpriteEnabled bool
	UploadBaseURL string
	TokenSecret   string
	TokenTTL      time.Duration
}

// PrepareRemoteReport summarizes prepared remote transcode jobs and skipped/failed VODs.
type PrepareRemoteReport struct {
	Checked  int                            `json:"checked"`
	Prepared int                            `json:"prepared"`
	Skipped  int                            `json:"skipped"`
	Failed   int                            `json:"failed"`
	Jobs     []*transcode.RemoteJobManifest `json:"jobs"`
}

// PrepareRemoteBackfill resolves unimported 1080p60 Twitch VOD playlists via serv2's
// Twitch proxy (without downloading any .ts media), imports chapters and JustLog chat,
// allocates (or reuses incomplete) archive rows, and emits self-contained RemoteJobManifest
// objects signed with short-lived single-archive upload tokens.
func (m *Manager) PrepareRemoteBackfill(ctx context.Context, opts PrepareRemoteOptions) (*PrepareRemoteReport, error) {
	if m.db == nil || m.store == nil || m.helix == nil || m.gql == nil {
		return nil, errors.New("ingest: Manager requires non-nil db, store, helix, and gql clients")
	}
	uploadBase := strings.TrimRight(strings.TrimSpace(opts.UploadBaseURL), "/")
	if uploadBase == "" {
		uploadBase = strings.TrimRight(strings.TrimSpace(m.cfg.PublicBaseURL), "/")
	}
	if uploadBase == "" {
		return nil, errors.New("ingest: upload base URL (PUBLIC_BASE_URL) is required")
	}
	secret := strings.TrimSpace(opts.TokenSecret)
	if secret == "" {
		secret = strings.TrimSpace(m.cfg.SessionSecret)
	}
	if secret == "" {
		return nil, errors.New("ingest: SESSION_SECRET is required to sign remote upload tokens")
	}
	ttl := opts.TokenTTL
	if ttl <= 0 {
		ttl = 6 * time.Hour
	}

	broadcasterID, err := m.resolveBroadcasterID(ctx)
	if err != nil {
		return nil, err
	}

	vodID := strings.TrimSpace(opts.VODID)
	maxImports := opts.Limit
	var videos []twitch.Video
	if vodID != "" {
		maxImports = 1
		v, err := m.helix.GetVideoByID(ctx, vodID)
		if err != nil {
			return nil, fmt.Errorf("ingest: fetch twitch video %q: %w", vodID, err)
		}
		videos = []twitch.Video{*v}
	} else {
		if maxImports <= 0 {
			maxImports = defaultBackfillLimit
		}
		fetchLimit := max(100, maxImports*2)
		fetched, err := m.helix.GetArchiveVideos(ctx, broadcasterID, fetchLimit)
		if err != nil {
			return nil, fmt.Errorf("ingest: list archive videos: %w", err)
		}
		videos = fetched
	}

	report := &PrepareRemoteReport{
		Jobs: []*transcode.RemoteJobManifest{},
	}

	for _, video := range videos {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		report.Checked++

		var retryArchive *db.Archive
		existing, err := m.db.GetArchiveByVODID(ctx, video.ID)
		if err == nil && existing != nil {
			if (existing.Status != db.StatusFailed && existing.Status != db.StatusImporting) || existing.HLSH264Key != "" || existing.HLSAV1Key != "" {
				report.Skipped++
				continue
			}
			retryArchive = existing
		} else if err != nil && !errors.Is(err, db.ErrNotFound) {
			m.logger.Error("prepare-remote: lookup archive by vod_id failed", "twitch_vod_id", video.ID, "err", err)
			report.Failed++
			continue
		}

		if retryArchive == nil && video.StreamID != "" {
			byStream, sErr := m.db.GetArchiveByStreamID(ctx, video.StreamID)
			if sErr == nil && byStream != nil {
				report.Skipped++
				continue
			}
		}

		manifest, prepErr := m.prepareOneRemoteVOD(ctx, broadcasterID, video, retryArchive, opts, uploadBase, secret, ttl)
		if prepErr != nil {
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
			m.logger.Error("prepare-remote: failed to prepare VOD", "twitch_vod_id", video.ID, "err", prepErr)
			report.Failed++
			continue
		}

		report.Prepared++
		report.Jobs = append(report.Jobs, manifest)
		if report.Prepared >= maxImports {
			break
		}
	}

	return report, nil
}

func (m *Manager) prepareOneRemoteVOD(
	ctx context.Context,
	broadcasterID string,
	video twitch.Video,
	retryArchive *db.Archive,
	opts PrepareRemoteOptions,
	uploadBase, secret string,
	ttl time.Duration,
) (*transcode.RemoteJobManifest, error) {
	vodSrc, err := fetchVOD1080pSegments(ctx, m.gql, m.httpClient, m.cfg.TwitchMinSourceHeight, &video)
	if err != nil {
		return nil, err
	}
	variant := vodSrc.Variant
	segments := vodSrc.Segments
	mergedMuted := mergeMutedSegments(video.MutedSegments, segments)

	fps := sanitizeFPS(variant.FrameRate)
	startedAt := video.CreatedAt.UTC()
	if startedAt.IsZero() {
		startedAt = time.Now().UTC()
	}

	remoteSegs := make([]transcode.RemoteSegment, len(segments))
	var cursorMS int64
	for i, seg := range segments {
		durMS := max(int64(0), seg.DurationMS)
		pdtStr := ""
		if !seg.ProgramDate.IsZero() {
			pdtStr = seg.ProgramDate.UTC().Format(time.RFC3339Nano)
		}
		remoteSegs[i] = transcode.RemoteSegment{
			Seq:           i,
			URL:           seg.URL,
			DurationMS:    durMS,
			Discontinuity: seg.Discontinuity,
			Muted:         seg.Muted || overlapsMutedRange(cursorMS, cursorMS+durMS, mergedMuted),
			PDT:           pdtStr,
		}
		cursorMS += durMS
	}
	endedAt := startedAt.Add(time.Duration(cursorMS) * time.Millisecond)

	var archive *db.Archive
	if retryArchive != nil {
		archive = retryArchive
		if linkErr := m.db.UpdateArchiveVODLink(ctx, archive.ID, video.ID, mergedMuted); linkErr != nil {
			m.logger.Warn("prepare-remote: update VOD link on retry failed", "archive_id", archive.ID, "err", linkErr)
		}
		if progErr := m.db.UpdateArchiveProgress(ctx, archive.ID, cursorMS, 0, archive.ChatChunkCount); progErr != nil {
			m.logger.Warn("prepare-remote: update progress on retry failed", "archive_id", archive.ID, "err", progErr)
		}
		if impErr := m.db.MarkArchiveImporting(ctx, archive.ID); impErr != nil {
			m.logger.Warn("prepare-remote: mark importing on retry failed", "archive_id", archive.ID, "err", impErr)
		}
	} else {
		vodIDCopy := video.ID
		created, err := m.db.CreateArchive(ctx, db.CreateArchiveParams{
			TwitchVODID:   &vodIDCopy,
			Source:        db.SourceVODBackfill,
			Status:        db.StatusImporting,
			ActiveCodec:   db.CodecH264,
			Title:         video.Title,
			Width:         variant.Width,
			Height:        variant.Height,
			FPS:           fps,
			StartedAt:     startedAt,
			EndedAt:       &endedAt,
			DurationMS:    cursorMS,
			MutedSegments: mergedMuted,
		})
		if err != nil {
			return nil, fmt.Errorf("ingest: create remote archive row for VOD %s: %w", video.ID, err)
		}
		archive = created
	}

	if err := m.importVODChapters(ctx, archive.ID, video, cursorMS); err != nil && ctx.Err() == nil {
		m.logger.Warn("prepare-remote: chapter import failed; continuing", "archive_id", archive.ID, "err", err)
	}
	chapters, _ := m.db.ListChapters(ctx, archive.ID)

	if !opts.SkipChat {
		importer := m.chatImporter
		if importer == nil {
			importer = chat.NewVODImporter(m.cfg, m.db, m.store, m.emoteMirror, m.logger)
		}
		if _, _, chatErr := importer.ImportFromJustLog(ctx, archive.ID, m.cfg.TwitchChannelLogin, broadcasterID, startedAt, endedAt, m.cfg.JustLogBaseURL); chatErr != nil && ctx.Err() == nil {
			m.logger.Warn("prepare-remote: JustLog chat import failed; continuing", "archive_id", archive.ID, "err", chatErr)
		}
	}

	token, err := transcode.SignBundleToken(secret, archive.ID, time.Now().Add(ttl))
	if err != nil {
		return nil, err
	}

	return &transcode.RemoteJobManifest{
		Version:        transcode.RemoteJobVersion,
		ArchiveID:      archive.ID.String(),
		TwitchVODID:    video.ID,
		Title:          video.Title,
		Width:          variant.Width,
		Height:         variant.Height,
		FPS:            fps,
		DurationMS:     cursorMS,
		UploadURL:      fmt.Sprintf("%s/api/internal/archives/%s/av1-bundle", uploadBase, archive.ID.String()),
		UploadToken:    token,
		Segments:       remoteSegs,
		Chapters:       chapters,
		SpriteEnabled:  opts.SpriteEnabled,
		NVENCPreset:    m.cfg.NVENCPreset,
		NVENCTune:      m.cfg.NVENCTune,
		NVENCMultipass: m.cfg.NVENCMultipass,
		NVENCCQReact:   m.cfg.NVENCCQReact,
		NVENCCQGame2D:  m.cfg.NVENCCQGame2D,
		NVENCCQGame3D:  m.cfg.NVENCCQGame3D,
		ChunkTargetSec: m.cfg.TranscodeChunkTargetSec,
		GOPSeconds:     m.cfg.SVTAV1GOPSeconds,
		SpriteInterval: m.cfg.SpriteIntervalSec,
	}, nil
}
