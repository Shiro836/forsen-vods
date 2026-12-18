package web

import (
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

func (s *Server) handleModCreateSegment(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Database unavailable.")
		return
	}

	if err := r.ParseForm(); err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid segment form parameters.")
		return
	}

	archiveID, err := uuid.Parse(strings.TrimSpace(r.FormValue("archive_id")))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Please select a valid archive.")
		return
	}

	startMS, err := parseHMSString(r.FormValue("start_time"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid start time format (use HH:MM:SS, MM:SS, or seconds).")
		return
	}
	endMS, err := parseHMSString(r.FormValue("end_time"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid end time format (use HH:MM:SS, MM:SS, or seconds).")
		return
	}

	ctx := r.Context()
	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Archive not found.")
			return
		}
		s.logger.Error("mod create segment load archive failed", "archive_id", archiveID, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to load archive.")
		return
	}

	if startMS < 0 || endMS <= startMS {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Start and end times must satisfy 0 <= start < end.")
		return
	}
	if archive.DurationMS > 0 && endMS > archive.DurationMS {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, fmt.Sprintf("End time (%s) exceeds VOD duration (%s).", formatTimeHMS(endMS), formatTimeHMS(archive.DurationMS)))
		return
	}

	title := strings.TrimSpace(r.FormValue("title"))
	rawURL := strings.TrimSpace(r.FormValue("url"))
	tag := strings.TrimSpace(r.FormValue("tag"))

	modLogin := ""
	if u := s.currentUser(r); u != nil {
		modLogin = u.Login
	}

	seg := db.ArchiveLink{
		ArchiveID: archiveID,
		Kind:      db.LinkKindCustom,
		Source:    db.LinkSourceManual,
		Tag:       tag,
		StartMS:   startMS,
		EndMS:     endMS,
		WatchedMS: endMS - startMS,
		CreatedBy: modLogin,
	}

	ytID, parsedYTStart, isYT := links.ParseYouTubeURL(rawURL)
	if !isYT && rawURL != "" && links.IsValidYouTubeID(rawURL) {
		ytID = rawURL
		isYT = true
	}

	if isYT && s.linkHelper != nil {
		meta, thumbKey, ytStartSec, resolveErr := s.linkHelper.ResolveYouTubeLink(ctx, rawURL)
		if resolveErr != nil {
			s.logger.Warn("mod segment youtube resolve failed", "archive_id", archiveID, "url", rawURL, "error", resolveErr)
			if title == "" {
				s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Could not fetch YouTube video details. Please provide a title manually.")
				return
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
				s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "URL must start with http:// or https://.")
				return
			}
			seg.URL = cleanURL
		}
		seg.Title = title
		if s.linkHelper != nil {
			thumbKey, thumbErr := s.captureFrameThumbnailBounded(ctx, archiveID, startMS)
			if thumbErr != nil {
				s.logger.Warn("mod segment capture frame thumbnail failed", "archive_id", archiveID, "start_ms", startMS, "error", thumbErr)
			} else {
				seg.ThumbnailKey = thumbKey
			}
		}
	}

	if strings.TrimSpace(seg.Title) == "" {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Title is required (or paste a valid YouTube URL to auto-fill).")
		return
	}

	created, err := s.db.CreateArchiveLink(ctx, seg)
	if err != nil {
		s.logger.Error("mod create segment db insert failed", "archive_id", archiveID, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to save segment.")
		return
	}

	s.publishLinksUpdated(archiveID, "segment_created")
	href := fmt.Sprintf("/vod/%s?link=%s", archiveID.String(), created.ID.String())
	msg := template.HTML(fmt.Sprintf(
		`Saved segment &ldquo;%s&rdquo;. <a class="admin-notice-link" href="%s">Watch segment &rarr;</a>`,
		template.HTMLEscapeString(created.Title),
		template.HTMLEscapeString(href),
	))
	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: msg,
	})
}

func (s *Server) handleModEditSegment(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Database unavailable.")
		return
	}

	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid segment ID.")
		return
	}

	if err := r.ParseForm(); err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid segment edit form parameters.")
		return
	}

	ctx := r.Context()
	existing, err := s.db.GetArchiveLinkByID(ctx, id)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Segment not found.")
			return
		}
		s.logger.Error("mod edit segment lookup failed", "segment_id", id, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to load segment.")
		return
	}

	archive, err := s.db.GetArchiveByID(ctx, existing.ArchiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Archive not found.")
			return
		}
		s.logger.Error("mod edit segment load archive failed", "archive_id", existing.ArchiveID, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to load archive.")
		return
	}

	startMS, err := parseHMSString(r.FormValue("start_time"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid start time format (use HH:MM:SS, MM:SS, or seconds).")
		return
	}
	endMS, err := parseHMSString(r.FormValue("end_time"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid end time format (use HH:MM:SS, MM:SS, or seconds).")
		return
	}
	if startMS < 0 || endMS <= startMS {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Start and end times must satisfy 0 <= start < end.")
		return
	}
	if archive.DurationMS > 0 && endMS > archive.DurationMS {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, fmt.Sprintf("End time (%s) exceeds VOD duration (%s).", formatTimeHMS(endMS), formatTimeHMS(archive.DurationMS)))
		return
	}

	title := strings.TrimSpace(r.FormValue("title"))
	rawURL := strings.TrimSpace(r.FormValue("url"))
	tag := strings.TrimSpace(r.FormValue("tag"))

	params := db.UpdateArchiveLinkParams{
		Title:       title,
		URL:         existing.URL,
		ChannelName: existing.ChannelName,
		ChannelURL:  existing.ChannelURL,
		Tag:         tag,
		StartMS:     startMS,
		EndMS:       endMS,
		WatchedMS:   endMS - startMS,
		YTStartSec:  existing.YTStartSec,
	}

	urlChanged := rawURL != existing.URL
	startChanged := startMS != existing.StartMS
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
				if s.linkHelper != nil {
					meta, thumbKey, ytStartSec, resolveErr := s.linkHelper.ResolveYouTubeLink(ctx, rawURL)
					if resolveErr != nil {
						s.logger.Warn("mod edit segment youtube resolve failed", "segment_id", id, "url", rawURL, "error", resolveErr)
						if params.Title == "" {
							s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Could not fetch YouTube video details. Please provide a title manually.")
							return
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
					s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "URL must start with http:// or https://.")
					return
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
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Title is required.")
		return
	}

	var newCapturedCustomThumb string
	if needCustomFrameCapture {
		if s.linkHelper != nil {
			thumbKey, thumbErr := s.captureFrameThumbnailBounded(ctx, existing.ArchiveID, startMS)
			if thumbErr != nil {
				s.logger.Warn("mod edit segment capture frame thumbnail failed", "segment_id", id, "archive_id", existing.ArchiveID, "start_ms", startMS, "error", thumbErr)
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

	updated, err := s.db.UpdateArchiveLink(ctx, id, params)
	if err != nil {
		if newCapturedCustomThumb != "" && newCapturedCustomThumb != existing.ThumbnailKey && s.store != nil {
			if delErr := s.store.DeleteObject(ctx, newCapturedCustomThumb); delErr != nil && !storage.IsNotFound(delErr) {
				s.logger.Warn("mod edit segment rollback thumbnail cleanup failed", "segment_id", id, "key", newCapturedCustomThumb, "error", delErr)
			}
		}
		if errors.Is(err, db.ErrNotFound) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Segment not found.")
			return
		}
		s.logger.Error("mod edit segment db update failed", "segment_id", id, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to update segment.")
		return
	}

	if params.UpdateThumbnail && isCustomThumb && existing.ThumbnailKey != updated.ThumbnailKey && s.store != nil {
		if delErr := s.store.DeleteObject(ctx, existing.ThumbnailKey); delErr != nil && !storage.IsNotFound(delErr) {
			s.logger.Warn("mod edit segment orphan thumbnail cleanup failed", "segment_id", id, "key", existing.ThumbnailKey, "error", delErr)
		}
	}

	s.publishLinksUpdated(existing.ArchiveID, "segment_edited")

	if r.Header.Get("HX-Target") == "vod-links-dynamic" {
		archiveLinks, listErr := s.db.ListArchiveLinks(ctx, existing.ArchiveID)
		if listErr != nil {
			s.logger.Warn("mod edit segment reload links failed", "archive_id", existing.ArchiveID, "error", listErr)
		}
		if archiveLinks == nil {
			archiveLinks = []db.ArchiveLink{}
		}
		s.renderPartial(w, "vod_links", http.StatusOK, vodViewData{
			baseViewData: baseViewData{User: s.currentUser(r)},
			Archive:      archive,
			Links:        archiveLinks,
			LinksJSON:    toJSON(archiveLinks),
			ActiveLinkID: strings.TrimSpace(r.FormValue("active_link_id")),
		})
		return
	}

	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: fmt.Sprintf("Updated segment %q.", updated.Title),
	})
}

func (s *Server) handleModDeleteSegment(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Database unavailable.")
		return
	}

	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid segment ID.")
		return
	}

	ctx := r.Context()
	var (
		archiveID   uuid.UUID
		customThumb string
	)
	if existing, lookupErr := s.db.GetArchiveLinkByID(ctx, id); lookupErr == nil && existing != nil {
		archiveID = existing.ArchiveID
		if mediaArchiveLinksRe.MatchString(existing.ThumbnailKey) {
			customThumb = existing.ThumbnailKey
		}
	}

	if err := s.db.DeleteArchiveLink(ctx, id); err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Segment not found.")
			return
		}
		s.logger.Error("mod delete segment failed", "segment_id", id, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to delete segment.")
		return
	}

	if customThumb != "" && s.store != nil {
		if delErr := s.store.DeleteObject(ctx, customThumb); delErr != nil && !storage.IsNotFound(delErr) {
			s.logger.Warn("mod delete segment orphan thumbnail cleanup failed", "segment_id", id, "key", customThumb, "error", delErr)
		}
	}

	s.publishLinksUpdated(archiveID, "segment_deleted")
	if r.Header.Get("HX-Request") == "true" {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		return
	}

	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: "Segment deleted.",
	})
}

func sanitizeExternalURL(raw string) (string, bool) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", false
	}
	return u.String(), true
}
