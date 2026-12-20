package web

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/transcode"
)

// serviceError carries an HTTP status code and user-safe error message from domain
// workflow methods back to HTTP handlers.
type serviceError struct {
	Status  int
	Message string
	Err     error
}

func (e *serviceError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Err)
	}
	return e.Message
}

func (e *serviceError) Unwrap() error { return e.Err }

type segmentService struct {
	archives     ArchiveReadDB
	segments     SegmentModDB
	store        ObjectStore
	linkHelper   LinkHelper
	captureThumb func(ctx context.Context, archiveID uuid.UUID, offsetMS int64) (string, error)
	publishLinks func(archiveID uuid.UUID, reason string)
	logger       *slog.Logger
}

type createSegmentInput struct {
	ArchiveID uuid.UUID
	StartMS   int64
	EndMS     int64
	Title     string
	RawURL    string
	Tag       string
	CreatedBy string
}

type editSegmentInput struct {
	ID      uuid.UUID
	StartMS int64
	EndMS   int64
	Title   string
	RawURL  string
	Tag     string
}

func (s *Server) segmentSvc() segmentService {
	return segmentService{
		archives:     s.db,
		segments:     s.db,
		store:        s.store,
		linkHelper:   s.linkHelper,
		captureThumb: s.captureFrameThumbnailBounded,
		publishLinks: s.publishLinksUpdated,
		logger:       s.logger,
	}
}

func (svc segmentService) createSegment(ctx context.Context, in createSegmentInput) (*db.ArchiveLink, error) {
	archive, err := svc.archives.GetArchiveByID(ctx, in.ArchiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return nil, &serviceError{Status: 404, Message: "Archive not found.", Err: err}
		}
		svc.logger.Error("mod create segment load archive failed", "archive_id", in.ArchiveID, "error", err)
		return nil, &serviceError{Status: 500, Message: "Failed to load archive.", Err: err}
	}

	if in.StartMS < 0 || in.EndMS <= in.StartMS {
		return nil, &serviceError{Status: 400, Message: "Start and end times must satisfy 0 <= start < end."}
	}
	if archive.DurationMS > 0 && in.EndMS > archive.DurationMS {
		return nil, &serviceError{
			Status:  400,
			Message: fmt.Sprintf("End time (%s) exceeds VOD duration (%s).", formatTimeHMS(in.EndMS), formatTimeHMS(archive.DurationMS)),
		}
	}

	title := strings.TrimSpace(in.Title)
	rawURL := strings.TrimSpace(in.RawURL)
	seg := db.ArchiveLink{
		ArchiveID: in.ArchiveID,
		Kind:      db.LinkKindCustom,
		Source:    db.LinkSourceManual,
		Tag:       strings.TrimSpace(in.Tag),
		StartMS:   in.StartMS,
		EndMS:     in.EndMS,
		WatchedMS: in.EndMS - in.StartMS,
		CreatedBy: in.CreatedBy,
	}

	ytID, parsedYTStart, isYT := links.ParseYouTubeURL(rawURL)
	if !isYT && rawURL != "" && links.IsValidYouTubeID(rawURL) {
		ytID = rawURL
		isYT = true
	}

	if isYT && svc.linkHelper != nil {
		meta, thumbKey, ytStartSec, resolveErr := svc.linkHelper.ResolveYouTubeLink(ctx, rawURL)
		if resolveErr != nil {
			svc.logger.Warn("mod segment youtube resolve failed", "archive_id", in.ArchiveID, "url", rawURL, "error", resolveErr)
			if title == "" {
				return nil, &serviceError{Status: 400, Message: "Could not fetch YouTube video details. Please provide a title manually.", Err: resolveErr}
			}
			seg.Kind = db.LinkKindYouTube
			seg.YouTubeID = ytID
			seg.URL = "https://www.youtube.com/watch?v=" + ytID
			seg.Title = title
			seg.YTStartSec = parsedYTStart
		} else if meta != nil {
			if title == "" {
				title = strings.TrimSpace(meta.Title)
			}
			seg.Kind = db.LinkKindYouTube
			seg.YouTubeID = meta.ID
			seg.URL = "https://www.youtube.com/watch?v=" + meta.ID
			seg.Title = title
			seg.ChannelName = meta.ChannelName
			seg.ChannelURL = meta.ChannelURL
			seg.ChannelAvatarKey = meta.ChannelAvatarKey
			seg.ThumbnailKey = thumbKey
			seg.YTDurationMS = meta.DurationMS
			seg.YTStartSec = ytStartSec
			seg.YTViewCount = meta.ViewCount
		}
	} else {
		if rawURL != "" {
			cleanURL, ok := sanitizeExternalURL(rawURL)
			if !ok {
				return nil, &serviceError{Status: 400, Message: "URL must start with http:// or https://."}
			}
			seg.URL = cleanURL
		}
		seg.Title = title
		if svc.linkHelper != nil && svc.captureThumb != nil {
			thumbKey, thumbErr := svc.captureThumb(ctx, in.ArchiveID, in.StartMS)
			if thumbErr != nil {
				svc.logger.Warn("mod segment capture frame thumbnail failed", "archive_id", in.ArchiveID, "start_ms", in.StartMS, "error", thumbErr)
			} else {
				seg.ThumbnailKey = thumbKey
			}
		}
	}

	if strings.TrimSpace(seg.Title) == "" {
		return nil, &serviceError{Status: 400, Message: "Title is required (or paste a valid YouTube URL to auto-fill)."}
	}

	created, err := svc.segments.CreateArchiveLink(ctx, seg)
	if err != nil {
		svc.logger.Error("mod create segment db insert failed", "archive_id", in.ArchiveID, "error", err)
		return nil, &serviceError{Status: 500, Message: "Failed to save segment.", Err: err}
	}

	if svc.publishLinks != nil {
		svc.publishLinks(in.ArchiveID, "segment_created")
	}
	return created, nil
}

func (svc segmentService) editSegment(ctx context.Context, in editSegmentInput) (*db.ArchiveLink, *db.Archive, error) {
	existing, err := svc.segments.GetArchiveLinkByID(ctx, in.ID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return nil, nil, &serviceError{Status: 404, Message: "Segment not found.", Err: err}
		}
		svc.logger.Error("mod edit segment lookup failed", "segment_id", in.ID, "error", err)
		return nil, nil, &serviceError{Status: 500, Message: "Failed to load segment.", Err: err}
	}

	archive, err := svc.archives.GetArchiveByID(ctx, existing.ArchiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return nil, nil, &serviceError{Status: 404, Message: "Archive not found.", Err: err}
		}
		svc.logger.Error("mod edit segment load archive failed", "archive_id", existing.ArchiveID, "error", err)
		return nil, nil, &serviceError{Status: 500, Message: "Failed to load archive.", Err: err}
	}

	if in.StartMS < 0 || in.EndMS <= in.StartMS {
		return nil, nil, &serviceError{Status: 400, Message: "Start and end times must satisfy 0 <= start < end."}
	}
	if archive.DurationMS > 0 && in.EndMS > archive.DurationMS {
		return nil, nil, &serviceError{
			Status:  400,
			Message: fmt.Sprintf("End time (%s) exceeds VOD duration (%s).", formatTimeHMS(in.EndMS), formatTimeHMS(archive.DurationMS)),
		}
	}

	title := strings.TrimSpace(in.Title)
	rawURL := strings.TrimSpace(in.RawURL)
	params := db.UpdateArchiveLinkParams{
		Title:       title,
		URL:         existing.URL,
		ChannelName: existing.ChannelName,
		ChannelURL:  existing.ChannelURL,
		Tag:         strings.TrimSpace(in.Tag),
		StartMS:     in.StartMS,
		EndMS:       in.EndMS,
		WatchedMS:   in.EndMS - in.StartMS,
		YTStartSec:  existing.YTStartSec,
	}

	urlChanged := rawURL != existing.URL
	startChanged := in.StartMS != existing.StartMS
	isCustomThumb := mediaArchiveLinksRe.MatchString(existing.ThumbnailKey)
	var (
		needCustomFrameCapture bool
		clearNonCustomThumb    bool
	)

	if urlChanged {
		if rawURL == "" {
			params.URL = ""
			params.ChannelName = ""
			params.ChannelURL = ""
			params.YTStartSec = 0
			if !isCustomThumb || startChanged {
				needCustomFrameCapture = true
				if !isCustomThumb && existing.ThumbnailKey != "" {
					clearNonCustomThumb = true
				}
			}
		} else {
			ytID, parsedYTStart, isYT := links.ParseYouTubeURL(rawURL)
			if !isYT && links.IsValidYouTubeID(rawURL) {
				ytID = rawURL
				isYT = true
			}
			if isYT {
				if svc.linkHelper != nil {
					meta, thumbKey, ytStartSec, resolveErr := svc.linkHelper.ResolveYouTubeLink(ctx, rawURL)
					if resolveErr != nil {
						svc.logger.Warn("mod edit segment youtube resolve failed", "segment_id", in.ID, "url", rawURL, "error", resolveErr)
						if params.Title == "" {
							return nil, nil, &serviceError{Status: 400, Message: "Could not fetch YouTube video details. Please provide a title manually.", Err: resolveErr}
						}
						params.URL = "https://www.youtube.com/watch?v=" + ytID
						params.YTStartSec = parsedYTStart
					} else if meta != nil {
						if params.Title == "" {
							params.Title = strings.TrimSpace(meta.Title)
						}
						params.URL = "https://www.youtube.com/watch?v=" + meta.ID
						params.ChannelName = meta.ChannelName
						params.ChannelURL = meta.ChannelURL
						params.YTStartSec = ytStartSec
						if strings.TrimSpace(thumbKey) != "" {
							params.UpdateThumbnail = true
							params.ThumbnailKey = thumbKey
						}
					}
				} else {
					params.URL = "https://www.youtube.com/watch?v=" + ytID
					params.YTStartSec = parsedYTStart
				}
			} else {
				cleanURL, ok := sanitizeExternalURL(rawURL)
				if !ok {
					return nil, nil, &serviceError{Status: 400, Message: "URL must start with http:// or https://."}
				}
				params.URL = cleanURL
				params.ChannelName = ""
				params.ChannelURL = ""
				params.YTStartSec = 0
				if !isCustomThumb || startChanged {
					needCustomFrameCapture = true
					if !isCustomThumb && existing.ThumbnailKey != "" {
						clearNonCustomThumb = true
					}
				}
			}
		}
	} else if startChanged && (isCustomThumb || (existing.Kind == db.LinkKindCustom && !strings.HasPrefix(existing.ThumbnailKey, "assets/yt/"))) {
		needCustomFrameCapture = true
	}

	if strings.TrimSpace(params.Title) == "" {
		return nil, nil, &serviceError{Status: 400, Message: "Title is required."}
	}

	var newCapturedCustomThumb string
	if needCustomFrameCapture {
		if svc.linkHelper != nil && svc.captureThumb != nil {
			thumbKey, thumbErr := svc.captureThumb(ctx, existing.ArchiveID, in.StartMS)
			if thumbErr != nil {
				svc.logger.Warn("mod edit segment capture frame thumbnail failed", "segment_id", in.ID, "archive_id", existing.ArchiveID, "start_ms", in.StartMS, "error", thumbErr)
				if clearNonCustomThumb {
					params.UpdateThumbnail = true
					params.ThumbnailKey = ""
				}
			} else if strings.TrimSpace(thumbKey) != "" {
				params.UpdateThumbnail = true
				params.ThumbnailKey = thumbKey
				newCapturedCustomThumb = thumbKey
			} else if clearNonCustomThumb {
				params.UpdateThumbnail = true
				params.ThumbnailKey = ""
			}
		} else if clearNonCustomThumb {
			params.UpdateThumbnail = true
			params.ThumbnailKey = ""
		}
	}

	updated, err := svc.segments.UpdateArchiveLink(ctx, in.ID, params)
	if err != nil {
		if newCapturedCustomThumb != "" && newCapturedCustomThumb != existing.ThumbnailKey && svc.store != nil {
			if delErr := svc.store.DeleteObject(ctx, newCapturedCustomThumb); delErr != nil && !storage.IsNotFound(delErr) {
				svc.logger.Warn("mod edit segment rollback thumbnail cleanup failed", "segment_id", in.ID, "key", newCapturedCustomThumb, "error", delErr)
			}
		}
		if errors.Is(err, db.ErrNotFound) {
			return nil, nil, &serviceError{Status: 404, Message: "Segment not found.", Err: err}
		}
		svc.logger.Error("mod edit segment db update failed", "segment_id", in.ID, "error", err)
		return nil, nil, &serviceError{Status: 500, Message: "Failed to update segment.", Err: err}
	}

	if params.UpdateThumbnail && isCustomThumb && existing.ThumbnailKey != updated.ThumbnailKey && svc.store != nil {
		if delErr := svc.store.DeleteObject(ctx, existing.ThumbnailKey); delErr != nil && !storage.IsNotFound(delErr) {
			svc.logger.Warn("mod edit segment orphan thumbnail cleanup failed", "segment_id", in.ID, "key", existing.ThumbnailKey, "error", delErr)
		}
	}

	if svc.publishLinks != nil {
		svc.publishLinks(existing.ArchiveID, "segment_edited")
	}
	return updated, archive, nil
}

func (svc segmentService) deleteSegment(ctx context.Context, id uuid.UUID) error {
	var (
		archiveID   uuid.UUID
		customThumb string
	)
	if existing, lookupErr := svc.segments.GetArchiveLinkByID(ctx, id); lookupErr == nil && existing != nil {
		archiveID = existing.ArchiveID
		if mediaArchiveLinksRe.MatchString(existing.ThumbnailKey) {
			customThumb = existing.ThumbnailKey
		}
	}

	if err := svc.segments.DeleteArchiveLink(ctx, id); err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return &serviceError{Status: 404, Message: "Segment not found.", Err: err}
		}
		svc.logger.Error("mod delete segment failed", "segment_id", id, "error", err)
		return &serviceError{Status: 500, Message: "Failed to delete segment.", Err: err}
	}

	if customThumb != "" && svc.store != nil {
		if delErr := svc.store.DeleteObject(ctx, customThumb); delErr != nil && !storage.IsNotFound(delErr) {
			svc.logger.Warn("mod delete segment orphan thumbnail cleanup failed", "segment_id", id, "key", customThumb, "error", delErr)
		}
	}

	if svc.publishLinks != nil {
		svc.publishLinks(archiveID, "segment_deleted")
	}
	return nil
}

type archiveAdminService struct {
	archives       ArchiveReadDB
	adminDB        ArchiveAdminDB
	store          ObjectStore
	eventBus       *events.Bus
	publishArchive func(archiveID uuid.UUID, reason string)
	publishLinks   func(archiveID uuid.UUID, reason string)
	logger         *slog.Logger
}

func (s *Server) archiveAdminSvc() archiveAdminService {
	return archiveAdminService{
		archives:       s.db,
		adminDB:        s.db,
		store:          s.store,
		eventBus:       s.eventBus,
		publishArchive: s.publishArchiveUpdated,
		publishLinks:   s.publishLinksUpdated,
		logger:         s.logger,
	}
}

func (svc archiveAdminService) deleteArchive(ctx context.Context, archiveID uuid.UUID) error {
	archive, err := svc.archives.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return &serviceError{Status: 404, Message: "Archive not found.", Err: err}
		}
		svc.logger.Error("admin delete archive load failed", "archive_id", archiveID, "error", err)
		return &serviceError{Status: 500, Message: "Failed to load archive.", Err: err}
	}

	if archive.Status == db.StatusRecording {
		return &serviceError{Status: 409, Message: "Cannot delete an archive that is currently recording."}
	}

	prefix := fmt.Sprintf("archives/%s/", archiveID.String())
	if svc.store != nil {
		if _, delErr := svc.store.DeletePrefix(ctx, prefix); delErr != nil {
			svc.logger.Error("admin delete archive storage prefix failed", "archive_id", archiveID, "prefix", prefix, "error", delErr)
			return &serviceError{Status: 500, Message: "Failed to delete archive media objects.", Err: delErr}
		}
	}

	if err := svc.adminDB.DeleteArchive(ctx, archiveID); err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return &serviceError{Status: 404, Message: "Archive not found.", Err: err}
		}
		svc.logger.Error("admin delete archive db failed", "archive_id", archiveID, "error", err)
		return &serviceError{Status: 500, Message: "Failed to delete archive record.", Err: err}
	}

	if svc.publishArchive != nil {
		svc.publishArchive(archiveID, "archive_deleted")
	}
	if svc.publishLinks != nil {
		svc.publishLinks(archiveID, "archive_deleted")
	}
	if svc.eventBus != nil {
		svc.eventBus.Publish(events.TopicClips, events.Event{
			Type:  events.ClipStatusChanged,
			Scope: map[string]string{"archive_id": archiveID.String()},
			Data:  map[string]any{"archive_id": archiveID, "reason": "archive_deleted"},
		})
	}
	return nil
}

type remoteBundleService struct {
	importer            RemoteBundleImporter
	pipeline            PipelineController
	eventBus            *events.Bus
	linksExtractEnabled bool
	logger              *slog.Logger
}

func (s *Server) remoteBundleSvc() remoteBundleService {
	return remoteBundleService{
		importer:            s.bundleImporter,
		pipeline:            s.pipeline,
		eventBus:            s.eventBus,
		linksExtractEnabled: s.cfg.LinksExtractEnabled,
		logger:              s.logger,
	}
}

func (svc remoteBundleService) importAndFinalize(ctx context.Context, archiveID uuid.UUID, r io.Reader) (*transcode.BundleImportResult, error) {
	uploadStart := time.Now()
	res, err := svc.importer.ImportAV1Bundle(ctx, archiveID, r)
	if err != nil {
		svc.logger.Error("remote AV1 bundle import failed", "archive_id", archiveID, "err", err)
		switch {
		case errors.Is(err, db.ErrNotFound):
			metrics.RemoteBundleUploadsTotal.WithLabelValues("invalid").Inc()
			return nil, &serviceError{Status: 404, Message: "archive not found", Err: err}
		case errors.Is(err, transcode.ErrInvalidPack):
			metrics.RemoteBundleUploadsTotal.WithLabelValues("invalid").Inc()
			return nil, &serviceError{Status: 400, Message: err.Error(), Err: err}
		default:
			metrics.RemoteBundleUploadsTotal.WithLabelValues("error").Inc()
			return nil, &serviceError{Status: 500, Message: "remote AV1 bundle import failed", Err: err}
		}
	}

	metrics.RemoteBundleUploadsTotal.WithLabelValues("ok").Inc()
	metrics.RemoteBundleUploadDurationSeconds.Observe(time.Since(uploadStart).Seconds())
	var archivedBytes int64
	if res != nil {
		archivedBytes = res.ArchivedBytes
		if archivedBytes > 0 {
			metrics.RemoteBundleBytesTotal.Add(float64(archivedBytes))
		}
	}

	if svc.eventBus != nil {
		svc.eventBus.Publish(events.TopicArchives, events.Event{
			Type:  events.ArchiveUpdated,
			Scope: map[string]string{"archive_id": archiveID.String()},
			Data: map[string]any{
				"archive_id":          archiveID,
				"status":              db.StatusReady,
				"active_codec":        db.CodecAV1,
				"archived_size_bytes": archivedBytes,
				"reason":              "remote_av1_imported",
			},
		})
	}

	if svc.linksExtractEnabled && svc.pipeline != nil {
		trigCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		if _, lErr := svc.pipeline.TriggerExtractLinksBatch(trigCtx, archiveID, false, "remote-worker"); lErr != nil {
			svc.logger.Warn("failed to enqueue extract_links after remote AV1 import", "archive_id", archiveID, "err", lErr)
		}
		cancel()
	}

	return res, nil
}
