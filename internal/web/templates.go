package web

import (
	"bytes"
	"fmt"
	"html/template"
	"io/fs"
	"net/http"
	"net/url"
	"strings"
)

func (s *Server) renderPage(w http.ResponseWriter, name string, status int, data any) {
	tmpl, ok := s.pages[name]
	if !ok {
		s.logger.Error("unknown page template", "template", name)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	var buf bytes.Buffer
	if err := tmpl.ExecuteTemplate(&buf, "base", data); err != nil {
		s.logger.Error("render page template failed", "template", name, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Add("Vary", "HX-Request, HX-Target, Cookie")
	w.WriteHeader(status)
	_, _ = buf.WriteTo(w)
}

func (s *Server) renderPartial(w http.ResponseWriter, name string, status int, data any) {
	tmpl, ok := s.partials[name]
	if !ok {
		s.logger.Error("unknown partial template", "template", name)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	var buf bytes.Buffer
	if err := tmpl.ExecuteTemplate(&buf, name, data); err != nil {
		s.logger.Error("render partial template failed", "template", name, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Add("Vary", "HX-Request, HX-Target, Cookie")
	w.WriteHeader(status)
	_, _ = buf.WriteTo(w)
}

func parseTemplates(fsys fs.FS) (pages map[string]*template.Template, partials map[string]*template.Template, err error) {
	funcs := templateFuncs()

	pageSpecs := map[string][]string{
		"login": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/login.html",
		},
		"error": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/error.html",
		},
		"home": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/home_links.html",
			"templates/partials/home_games.html",
			"templates/partials/home_streams.html",
			"templates/home.html",
		},
		"index": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/filter_picker_items.html",
			"templates/partials/filter_bar.html",
			"templates/partials/pagination.html",
			"templates/partials/vod_grid.html",
			"templates/partials/vods_catalog.html",
			"templates/index.html",
		},
		"links": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/filter_picker_items.html",
			"templates/partials/filter_bar.html",
			"templates/partials/pagination.html",
			"templates/partials/links_grid.html",
			"templates/partials/links_catalog.html",
			"templates/links.html",
		},
		"vod": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/clip_status.html",
			"templates/partials/vod_player.html",
			"templates/partials/vod_cutter.html",
			"templates/partials/vod_chat.html",
			"templates/partials/vod_header.html",
			"templates/partials/vod_chapters.html",
			"templates/partials/vod_links.html",
			"templates/partials/vod_clips.html",
			"templates/vod.html",
		},
		"metrics": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/metrics.html",
		},
		"mod": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/admin_notice.html",
			"templates/partials/mod_link_warnings.html",
			"templates/mod.html",
		},
		"admin": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/admin_notice.html",
			"templates/partials/admin_permissions.html",
			"templates/partials/admin_vod_catalog.html",
			"templates/partials/admin_failed_archives.html",
			"templates/partials/admin_manage_archive_controls.html",
			"templates/admin.html",
		},
		"jobs": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/jobs_batch_cards.html",
			"templates/jobs.html",
		},
		"jobs_batch": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/jobs_batch_list.html",
			"templates/jobs_batch.html",
		},
		"games": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/games.html",
		},
		"game_play": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/game_clues.html",
			"templates/partials/game_board_timeline.html",
			"templates/partials/game_board_cards.html",
			"templates/partials/game_board_wire.html",
			"templates/partials/game_board_keypad.html",
			"templates/partials/game_board_order.html",
			"templates/partials/game_stage.html",
			"templates/game_play.html",
		},
		"admin_games": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/admin_notice.html",
			"templates/partials/admin_ast_preview.html",
			"templates/admin_games.html",
		},
	}

	pages = make(map[string]*template.Template, len(pageSpecs))
	for name, files := range pageSpecs {
		allFiles := append([]string{"templates/partials/nav_links.html"}, files...)
		t, parseErr := template.New(name).Funcs(funcs).ParseFS(fsys, allFiles...)
		if parseErr != nil {
			return nil, nil, fmt.Errorf("page %s: %w", name, parseErr)
		}
		pages[name] = t
	}

	partialSpecs := map[string]string{
		"vod_grid":              "templates/partials/vod_grid.html",
		"vods_catalog":          "templates/partials/vods_catalog.html",
		"links_grid":            "templates/partials/links_grid.html",
		"links_catalog":         "templates/partials/links_catalog.html",
		"filter_picker_items":   "templates/partials/filter_picker_items.html",
		"live_banner":           "templates/partials/live_banner.html",
		"home_links":            "templates/partials/home_links.html",
		"home_games":            "templates/partials/home_games.html",
		"home_streams":          "templates/partials/home_streams.html",
		"clip_status":           "templates/partials/clip_status.html",
		"vod_header":            "templates/partials/vod_header.html",
		"vod_chapters":          "templates/partials/vod_chapters.html",
		"vod_links":             "templates/partials/vod_links.html",
		"vod_clips":             "templates/partials/vod_clips.html",
		"admin_notice":                  "templates/partials/admin_notice.html",
		"admin_permissions":             "templates/partials/admin_permissions.html",
		"jobs_batch_cards":              "templates/partials/jobs_batch_cards.html",
		"jobs_batch_list":               "templates/partials/jobs_batch_list.html",
		"admin_failed_archives":         "templates/partials/admin_failed_archives.html",
		"admin_vod_catalog":             "templates/partials/admin_vod_catalog.html",
		"admin_manage_archive_controls": "templates/partials/admin_manage_archive_controls.html",
		"admin_archive_options":         "templates/partials/admin_archive_options.html",
		"mod_link_warnings":             "templates/partials/mod_link_warnings.html",
		"game_stage":                    "templates/partials/game_stage.html",
		"admin_ast_preview":             "templates/partials/admin_ast_preview.html",
	}

	partials = make(map[string]*template.Template, len(partialSpecs))
	for name, file := range partialSpecs {
		files := []string{file}
		if name == "admin_permissions" {
			files = append(files, "templates/partials/admin_notice.html")
		} else if name == "vod_grid" || name == "links_grid" {
			files = append(files, "templates/partials/pagination.html")
		} else if name == "vods_catalog" {
			files = append(files,
				"templates/partials/filter_picker_items.html",
				"templates/partials/filter_bar.html",
				"templates/partials/pagination.html",
				"templates/partials/vod_grid.html",
			)
		} else if name == "links_catalog" {
			files = append(files,
				"templates/partials/filter_picker_items.html",
				"templates/partials/filter_bar.html",
				"templates/partials/pagination.html",
				"templates/partials/links_grid.html",
			)
		} else if name == "game_stage" {
			files = append(files,
				"templates/partials/game_clues.html",
				"templates/partials/game_board_timeline.html",
				"templates/partials/game_board_cards.html",
				"templates/partials/game_board_wire.html",
				"templates/partials/game_board_keypad.html",
				"templates/partials/game_board_order.html",
			)
		}
		t, parseErr := template.New(name).Funcs(funcs).ParseFS(fsys, files...)
		if parseErr != nil {
			return nil, nil, fmt.Errorf("partial %s: %w", name, parseErr)
		}
		partials[name] = t
	}

	return pages, partials, nil
}

func templateFuncs() template.FuncMap {
	return template.FuncMap{
		"asset":             assetURL,
		"navItems":          navItems,
		"formatDuration":    formatDuration,
		"formatBytes":       formatBytes,
		"formatDate":         formatDate,
		"formatDateTime":     formatDateTime,
		"formatDateTimePtr":  formatDateTimePtr,
		"formatRelativeTime": formatRelativeTime,
		"formatTimeHMS":     formatTimeHMS,
		"formatClockMS":     formatClockMS,
		"formatFPS":         formatFPS,
		"formatCount":       formatCount,
		"boxArtURL":          boxArtURL,
		"linkExternalURL":    linkExternalURL,
		"vodCardURL":         vodCardURL,
		"vodCardStartMS":     vodCardStartMS,
		"eqFold":             strings.EqualFold,
		"streamDisplayGames": streamDisplayGames,
		"pctSaved":          pctSaved,
		"toJSON":            toJSON,
		"add":               func(a, b int) int { return a + b },
		"sub":               func(a, b int) int { return a - b },
		"sub64":             func(a, b int64) int64 { return a - b },
		"div": func(a, b int) int {
			if b == 0 {
				return 0
			}
			return a / b
		},
		"div64": func(a, b int64) int64 {
			if b == 0 {
				return 0
			}
			return a / b
		},
		"upper":        strings.ToUpper,
		"urlQuery":      url.QueryEscape,
		"formatViews":   formatViews,
		"avatarInitial": avatarInitial,
		"truncate":      truncateRunes,
		"derefInt64": func(p *int64) int64 {
			if p == nil {
				return 0
			}
			return *p
		},
		"derefStr": func(p *string) string {
			if p == nil {
				return ""
			}
			return *p
		},
		"pctFloat":            calcPctFloat,
		"mulFloat":            func(a, b float64) float64 { return a * b },
		"formatPct":           formatPct,
		"formatDurationShort": formatDurationShort,
		"formatViewsShort":    formatViewsShort,
		"linkleOutcomeLabel":  linkleOutcomeLabel,
		"shortID":             shortID,
		"statusLabel":        statusLabel,
		"formatJobType":      formatJobType,
		"isIndeterminateJob": isIndeterminateJob,
	}
}
