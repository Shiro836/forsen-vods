package web

import (
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// Shared view models for web/templates/partials/filter_bar.html and filter_picker_items.html.

type filterHiddenField struct {
	Name        string
	Value       string
	Display     string
	Avatar      string
	AvatarShape string // "" (circle) or "rect" (3:4 box art)
	ChipGroup   string
	ChipLabel   string // empty for avatar chips (e.g. Channel, Game)
	ChipSub     string
}

type filterChip struct {
	Group       string
	Label       string
	Value       string
	SubID       string
	Avatar      string
	AvatarShape string
	Title       string
}

type filterOption struct {
	Value      string
	Label      string
	ChipLabel  string
	ShortLabel string
	Checked    bool
}

type filterCategory struct {
	ID                string
	SubID             string
	Group             string
	Label             string
	Icon              string // user | gamepad | calendar | video | sparkle | clock | eye | link | volume
	Active            bool
	Kind              string // picker | date | radio
	PickerURL         string
	PickerParam       string
	PickerField       string
	PickerPlaceholder string
	PickerLoading     string
	PickerData        *filterPickerData
	DateFrom          string
	DateTo            string
	Options           []filterOption
}

type filterBarData struct {
	Prefix            string
	FormID            string
	Action            string
	Target            string
	SearchID          string
	SearchLabel       string
	SearchPlaceholder string
	SearchValue       string
	Sort              string
	SortLabel         string
	Dir               string
	DefaultSort       string
	DefaultDir        string
	HasFilters        bool
	ActiveCount       int
	Fields            []filterHiddenField
	Chips             []filterChip
	Categories        []filterCategory
	SortOptions       []filterOption
}

type filterPickerItem struct {
	Value     string
	Label     string
	AvatarURL string
	Count     int
	Selected  bool
}

type filterPickerData struct {
	Field       string
	Query       string
	EmptyNoun   string
	GroupLabel  string
	AvatarShape string // "" (circle) or "rect"
	Items       []filterPickerItem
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

func parseSortDir(q url.Values) string {
	if strings.EqualFold(strings.TrimSpace(q.Get("dir")), db.SortDirAsc) {
		return db.SortDirAsc
	}
	return db.SortDirDesc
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

type paginationItem struct {
	Page      int
	URL       string
	Current   bool
	Ellipsis  bool
	ScrollTop bool
}

type paginationData struct {
	Label      string
	Target     string
	Page       int
	TotalPages int
	HasPrev    bool
	PrevURL    string
	HasNext    bool
	NextURL    string
	Items      []paginationItem
}

func buildPagination(label, target string, page, totalPages int, urlFn func(int) string) paginationData {
	if totalPages <= 1 {
		return paginationData{}
	}
	if page < 1 {
		page = 1
	} else if page > totalPages {
		page = totalPages
	}
	data := paginationData{
		Label:      label,
		Target:     target,
		Page:       page,
		TotalPages: totalPages,
		HasPrev:    page > 1,
		HasNext:    page < totalPages,
	}
	if data.HasPrev {
		data.PrevURL = urlFn(page - 1)
	}
	if data.HasNext {
		data.NextURL = urlFn(page + 1)
	}

	addPage := func(n int) {
		data.Items = append(data.Items, paginationItem{
			Page:      n,
			URL:       urlFn(n),
			Current:   n == page,
			ScrollTop: n > page,
		})
	}
	addEllipsis := func() {
		data.Items = append(data.Items, paginationItem{Ellipsis: true})
	}

	if totalPages <= 7 {
		for n := 1; n <= totalPages; n++ {
			addPage(n)
		}
		return data
	}

	start := max(2, page-1)
	end := min(totalPages-1, page+1)
	if page <= 3 {
		end = max(end, 4)
	}
	if page >= totalPages-2 {
		start = min(start, totalPages-3)
	}
	// Never emit a single-page gap like "1 … 3".
	if start <= 3 {
		start = 2
	}
	if end >= totalPages-2 {
		end = totalPages - 1
	}

	addPage(1)
	if start > 2 {
		addEllipsis()
	}
	for n := start; n <= end; n++ {
		addPage(n)
	}
	if end < totalPages-1 {
		addEllipsis()
	}
	addPage(totalPages)
	return data
}
