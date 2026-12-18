package web

import (
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// Shared view models for web/templates/partials/filter_bar.html,
// filter_picker_items.html, and pagination.html (zero custom JS).

type hiddenParam struct {
	Name  string
	Value string
}

type filterChip struct {
	Group       string
	Label       string // empty for avatar chips (e.g. Channel, Game)
	Value       string
	SubID       string
	RemoveURL   string
	Avatar      string
	AvatarShape string // "" (circle) or "rect" (3:4 box art)
	Title       string
}

type filterOption struct {
	Label   string
	URL     string
	Checked bool
}

type filterCategory struct {
	ID                string
	SubID             string
	Group             string
	Label             string
	Icon              string // user | gamepad | calendar | clock | eye
	Active            bool
	Kind              string // picker | date | radio
	PickerURL         string
	PickerParam       string
	PickerPlaceholder string
	PickerLoading     string
	PickerData        *filterPickerData
	DateFrom          string
	DateTo            string
	DateClearURL      string
	DatePresets       []filterOption
	DateHiddenFields  []hiddenParam
	Options           []filterOption
}

type filterBarData struct {
	Prefix            string
	FormID            string
	Action            string
	CatalogTarget     string
	GridTarget        string
	SearchID          string
	SearchLabel       string
	SearchPlaceholder string
	SearchValue       string
	SortLabel         string
	Dir               string
	DirToggleURL      string
	HasFilters        bool
	ActiveCount       int
	HiddenFields      []hiddenParam
	Chips             []filterChip
	Categories        []filterCategory
	SortOptions       []filterOption
}

type filterPickerItem struct {
	Label     string
	URL       string
	AvatarURL string
	Count     int
	Selected  bool
}

type filterPickerData struct {
	CatalogTarget string
	SearchID      string
	Query         string
	EmptyNoun     string
	GroupLabel    string
	AvatarShape   string // "" (circle) or "rect"
	Items         []filterPickerItem
}

type paginationItem struct {
	Page     int
	URL      string
	Current  bool
	Ellipsis bool
}

type paginationData struct {
	Label        string
	Target       string
	Action       string
	Page         int
	TotalPages   int
	HasPrev      bool
	PrevURL      string
	HasNext      bool
	NextURL      string
	HiddenFields []hiddenParam
	Items        []paginationItem
}

func parseDateRange(q url.Values) (fromStr, toStr string, fromPtr, toPtr *time.Time) {
	if rawFrom := strings.TrimSpace(q.Get("from")); rawFrom != "" {
		if t, err := time.Parse("2006-01-02", rawFrom); err == nil {
			utc := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
			fromStr = utc.Format("2006-01-02")
			fromPtr = &utc
		}
	}
	if rawTo := strings.TrimSpace(q.Get("to")); rawTo != "" {
		if t, err := time.Parse("2006-01-02", rawTo); err == nil {
			utc := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
			toStr = utc.Format("2006-01-02")
			nextDay := utc.AddDate(0, 0, 1)
			toPtr = &nextDay
		}
	}
	return fromStr, toStr, fromPtr, toPtr
}

func formatDateRangeLabel(from, to string) string {
	if from != "" && to != "" {
		if from == to {
			return from
		}
		return from + " – " + to
	}
	if from != "" {
		return "From " + from
	}
	if to != "" {
		return "Until " + to
	}
	return ""
}

func buildDatePresets(urlForRange func(from, to string) string) []filterOption {
	now := time.Now().UTC()
	today := now.Format("2006-01-02")
	presets := []struct {
		label string
		days  int
	}{
		{"Today", 0},
		{"Last 7d", 7},
		{"Last 30d", 30},
		{"Last 90d", 90},
	}
	out := make([]filterOption, 0, len(presets))
	for _, p := range presets {
		from := now.AddDate(0, 0, -p.days).Format("2006-01-02")
		out = append(out, filterOption{
			Label: p.label,
			URL:   urlForRange(from, today),
		})
	}
	return out
}

func filterHiddenParams(all []hiddenParam, exclude ...string) []hiddenParam {
	var out []hiddenParam
	for _, p := range all {
		if p.Value == "" || slices.Contains(exclude, p.Name) {
			continue
		}
		out = append(out, p)
	}
	return out
}

func parseSortDir(q url.Values) string {
	if strings.EqualFold(strings.TrimSpace(q.Get("dir")), db.SortDirAsc) {
		return db.SortDirAsc
	}
	return db.SortDirDesc
}

func toggleSortDir(dir string) string {
	if dir == db.SortDirAsc {
		return db.SortDirDesc
	}
	return db.SortDirAsc
}

func parsePage(q url.Values) int {
	if pStr := strings.TrimSpace(q.Get("page")); pStr != "" {
		if parsed, err := strconv.Atoi(pStr); err == nil && parsed > 0 {
			return parsed
		}
	}
	return 1
}

func buildFilterURL(basePath string, vals url.Values, page int) string {
	if page > 1 {
		vals.Set("page", strconv.Itoa(page))
	}
	enc := vals.Encode()
	if enc == "" {
		return basePath
	}
	return basePath + "?" + enc
}

func buildPagination(label, target, action string, page, totalPages int, hidden []hiddenParam, urlFn func(int) string) paginationData {
	if totalPages <= 1 {
		return paginationData{}
	}
	if page < 1 {
		page = 1
	} else if page > totalPages {
		page = totalPages
	}
	data := paginationData{
		Label:        label,
		Target:       target,
		Action:       action,
		Page:         page,
		TotalPages:   totalPages,
		HasPrev:      page > 1,
		HasNext:      page < totalPages,
		HiddenFields: hidden,
	}
	if data.HasPrev {
		data.PrevURL = urlFn(page - 1)
	}
	if data.HasNext {
		data.NextURL = urlFn(page + 1)
	}

	addPage := func(n int) {
		data.Items = append(data.Items, paginationItem{
			Page:    n,
			URL:     urlFn(n),
			Current: n == page,
		})
	}
	addEllipsis := func() {
		data.Items = append(data.Items, paginationItem{Ellipsis: true})
	}

	if totalPages <= 9 {
		for n := 1; n <= totalPages; n++ {
			addPage(n)
		}
		return data
	}

	// Keep a strictly constant 9 slots (2 adjacent pages in the middle) so
	// Previous/Next buttons never shift horizontally while paging.
	switch {
	case page <= 5:
		for n := 1; n <= 7; n++ {
			addPage(n)
		}
		addEllipsis()
		addPage(totalPages)
	case page >= totalPages-4:
		addPage(1)
		addEllipsis()
		for n := totalPages - 6; n <= totalPages; n++ {
			addPage(n)
		}
	default:
		addPage(1)
		addEllipsis()
		for n := page - 2; n <= page+2; n++ {
			addPage(n)
		}
		addEllipsis()
		addPage(totalPages)
	}
	return data
}
