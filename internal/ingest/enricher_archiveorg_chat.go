package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	// ArchiveOrgChatHeaderEnricherName is the registry name for the @forsenbug chat.json header enricher.
	ArchiveOrgChatHeaderEnricherName = "archive_org_chat_header"

	chatHeaderInitialRangeBytes = 64 * 1024
	chatHeaderMaxRangeBytes     = 256 * 1024
	chatHeaderMatchWindow       = 3 * time.Hour
)

// DefaultArchiveOrgChatItems maps calendar year -> Archive.org item containing daily TwitchDownloader
// "[YYYY-MM-DD] chat.json" files with full Twitch video & chapter headers.
var DefaultArchiveOrgChatItems = map[int]string{
	2026: "2025-forsen-archive_202601",
	2025: "2025-forsen-archive",
	2024: "2024-forsen-archive",
	2023: "2023-forsen-archive",
}

// ArchiveOrgChatHeaderEnricherConfig configures ArchiveOrgChatHeaderEnricher.
type ArchiveOrgChatHeaderEnricherConfig struct {
	BaseURL    string
	YearItems  map[int]string
	HTTPClient *http.Client
}

// ArchiveOrgChatHeaderEnricher hydrates stream title, Twitch VOD ID, and exact millisecond
// game chapters from the tiny leading "video" header inside Archive.org TwitchDownloader chat.json
// files using HTTP Range requests (downloading ~64 KiB instead of 200+ MB).
type ArchiveOrgChatHeaderEnricher struct {
	baseURL    string
	yearItems  map[int]string
	httpClient *http.Client

	mu        sync.Mutex
	dayFiles  map[int]map[string][]string // year -> "YYYY-MM-DD" -> []filename
	itemMeta  map[string]*archiveOrgMetadata
	metaCache map[string]*EnrichedMetadata
}

// NewArchiveOrgChatHeaderEnricher constructs an ArchiveOrgChatHeaderEnricher with defaults.
func NewArchiveOrgChatHeaderEnricher(cfg ArchiveOrgChatHeaderEnricherConfig) *ArchiveOrgChatHeaderEnricher {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if base == "" {
		base = defaultArchiveOrgBaseURL
	}
	items := make(map[int]string, len(DefaultArchiveOrgChatItems))
	if len(cfg.YearItems) > 0 {
		for k, v := range cfg.YearItems {
			items[k] = strings.TrimSpace(v)
		}
	} else {
		for k, v := range DefaultArchiveOrgChatItems {
			items[k] = v
		}
	}
	client := cfg.HTTPClient
	if client == nil {
		client = newDirectExternalHTTPClient()
	}
	return &ArchiveOrgChatHeaderEnricher{
		baseURL:    base,
		yearItems:  items,
		httpClient: client,
		dayFiles:   make(map[int]map[string][]string),
		itemMeta:   make(map[string]*archiveOrgMetadata),
		metaCache:  make(map[string]*EnrichedMetadata),
	}
}

func (e *ArchiveOrgChatHeaderEnricher) Name() string { return ArchiveOrgChatHeaderEnricherName }

var reChatFileDate = regexp.MustCompile(`\[(\d{4})-(\d{1,2})-(\d{1,2})\]`)

func (e *ArchiveOrgChatHeaderEnricher) Enrich(ctx context.Context, c VODCandidate) (*EnrichedMetadata, error) {
	if c.StartedAt.IsZero() {
		return nil, nil
	}
	startUTC := c.StartedAt.UTC()
	// Check exact UTC day first, then adjacent days in case of UTC midnight boundary drift.
	candidateDays := []time.Time{
		startUTC,
		startUTC.AddDate(0, 0, -1),
		startUTC.AddDate(0, 0, 1),
	}

	var best *EnrichedMetadata
	var bestDiff time.Duration
	for _, day := range candidateDays {
		year := day.Year()
		itemID := e.yearItems[year]
		if itemID == "" {
			continue
		}
		filesByDay, err := e.loadYearDayFiles(ctx, year, itemID)
		if err != nil {
			return nil, err
		}
		dayKey := day.Format("2006-01-02")
		for _, fname := range filesByDay[dayKey] {
			meta, err := e.fetchChatHeader(ctx, itemID, fname)
			if err != nil || meta == nil {
				continue
			}
			if c.TwitchVODID != "" && meta.TwitchVODID == c.TwitchVODID {
				return meta, nil
			}
			if !meta.StartedAt.IsZero() {
				diff := meta.StartedAt.Sub(startUTC)
				if diff < 0 {
					diff = -diff
				}
				// When the chat.json header includes a real VOD duration, avoid matching
				// a candidate that starts after this VOD already ended (multi-stream days).
				if meta.DurationMS > 0 {
					vodEnd := meta.StartedAt.Add(time.Duration(meta.DurationMS)*time.Millisecond + 5*time.Minute)
					vodStart := meta.StartedAt.Add(-15 * time.Minute)
					if startUTC.Before(vodStart) || startUTC.After(vodEnd) {
						continue
					}
					if best == nil || diff < bestDiff {
						best = meta
						bestDiff = diff
					}
				} else if diff <= chatHeaderMatchWindow && (best == nil || diff < bestDiff) {
					best = meta
					bestDiff = diff
				}
			}
		}
		if best != nil && bestDiff <= 15*time.Minute {
			return best, nil
		}
	}
	return best, nil
}

func (e *ArchiveOrgChatHeaderEnricher) loadYearDayFiles(ctx context.Context, year int, itemID string) (map[string][]string, error) {
	e.mu.Lock()
	if cached, ok := e.dayFiles[year]; ok {
		e.mu.Unlock()
		return cached, nil
	}
	e.mu.Unlock()

	meta, err := fetchArchiveOrgItemMetadata(ctx, e.httpClient, e.baseURL, itemID)
	if err != nil {
		return nil, fmt.Errorf("ingest: load archive.org chat index %s: %w", itemID, err)
	}

	byDay := make(map[string][]string)
	for _, f := range meta.Files {
		if f.Source != "" && f.Source != "original" {
			continue
		}
		name := strings.TrimSpace(f.Name)
		if !strings.HasSuffix(strings.ToLower(name), ".json") {
			continue
		}
		m := reChatFileDate.FindStringSubmatch(name)
		if len(m) != 4 {
			continue
		}
		dayKey := fmt.Sprintf("%s-%02s-%02s", m[1], m[2], m[3])
		byDay[dayKey] = append(byDay[dayKey], name)
	}

	e.mu.Lock()
	e.dayFiles[year] = byDay
	e.itemMeta[itemID] = meta
	e.mu.Unlock()
	return byDay, nil
}

type twitchDownloaderVideoHeader struct {
	Title     string `json:"title"`
	ID        string `json:"id"`
	CreatedAt string `json:"created_at"`
	Length    int64  `json:"length"`
	Chapters  []struct {
		StartMilliseconds  int64  `json:"startMilliseconds"`
		LengthMilliseconds int64  `json:"lengthMilliseconds"`
		Description        string `json:"description"`
		GameID             string `json:"gameId"`
		GameDisplayName    string `json:"gameDisplayName"`
		GameBoxArtURL      string `json:"gameBoxArtUrl"`
	} `json:"chapters"`
}

func (e *ArchiveOrgChatHeaderEnricher) fetchChatHeader(ctx context.Context, itemID, fileName string) (*EnrichedMetadata, error) {
	cacheKey := itemID + "/" + fileName
	e.mu.Lock()
	if cached, ok := e.metaCache[cacheKey]; ok {
		e.mu.Unlock()
		return cached, nil
	}
	imeta := e.itemMeta[itemID]
	e.mu.Unlock()

	dlURL := archiveOrgDirectFileURL(e.baseURL, imeta, itemID, fileName)
	for _, maxBytes := range []int{chatHeaderInitialRangeBytes, chatHeaderMaxRangeBytes} {
		reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, dlURL, nil)
		if err != nil {
			cancel()
			return nil, err
		}
		req.Header.Set("User-Agent", archiveOrgUserAgent)
		req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", maxBytes-1))

		resp, err := e.httpClient.Do(req)
		if err != nil {
			cancel()
			return nil, err
		}
		chunk, readErr := io.ReadAll(io.LimitReader(resp.Body, int64(maxBytes)))
		resp.Body.Close()
		cancel()
		if readErr != nil {
			return nil, readErr
		}
		if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
			return nil, &httpStatusError{URL: dlURL, StatusCode: resp.StatusCode, Status: resp.Status}
		}

		meta, ok, parseErr := parseTwitchDownloaderVideoHeader(chunk)
		if parseErr != nil {
			return nil, parseErr
		}
		if ok {
			e.mu.Lock()
			e.metaCache[cacheKey] = meta
			e.mu.Unlock()
			return meta, nil
		}
		if resp.StatusCode == http.StatusOK {
			break
		}
	}
	return nil, nil
}

// parseTwitchDownloaderVideoHeader extracts the top-level "video":{...} object from a
// truncated prefix of a TwitchDownloader chat.json file without reading comments[].
func parseTwitchDownloaderVideoHeader(prefix []byte) (*EnrichedMetadata, bool, error) {
	idx := bytes.Index(prefix, []byte(`"video"`))
	if idx < 0 {
		return nil, false, nil
	}
	rest := prefix[idx+len(`"video"`):]
	braceStart := bytes.IndexByte(rest, '{')
	if braceStart < 0 {
		return nil, false, nil
	}
	objSlice, complete := extractBalancedJSONObject(rest[braceStart:])
	if !complete {
		return nil, false, nil
	}

	var hdr twitchDownloaderVideoHeader
	if err := json.Unmarshal(objSlice, &hdr); err != nil {
		return nil, false, fmt.Errorf("ingest: decode chat.json video header: %w", err)
	}

	var startedAt time.Time
	if raw := strings.TrimSpace(hdr.CreatedAt); raw != "" {
		if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
			startedAt = t.UTC()
		}
	}

	chapters := make([]ChapterSpec, 0, len(hdr.Chapters))
	for _, ch := range hdr.Chapters {
		gameName := strings.TrimSpace(ch.GameDisplayName)
		if gameName == "" {
			gameName = strings.TrimSpace(ch.Description)
		}
		boxArt := normalizeTwitchBoxArtURL(strings.TrimSpace(ch.GameBoxArtURL))
		chapters = append(chapters, ChapterSpec{
			OffsetMS:   ch.StartMilliseconds,
			DurationMS: ch.LengthMilliseconds,
			GameID:     strings.TrimSpace(ch.GameID),
			GameName:   gameName,
			Title:      strings.TrimSpace(hdr.Title),
			BoxArtURL:  boxArt,
		})
	}

	return &EnrichedMetadata{
		TwitchVODID:  strings.TrimSpace(hdr.ID),
		Title:        strings.TrimSpace(hdr.Title),
		StartedAt:    startedAt,
		VODStartedAt: startedAt,
		DurationMS:   hdr.Length * 1000,
		Chapters:     chapters,
	}, true, nil
}

func extractBalancedJSONObject(b []byte) ([]byte, bool) {
	if len(b) == 0 || b[0] != '{' {
		return nil, false
	}
	depth := 0
	inStr := false
	escaped := false
	for i, ch := range b {
		if inStr {
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inStr = false
			}
			continue
		}
		switch ch {
		case '"':
			inStr = true
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return b[:i+1], true
			}
		}
	}
	return nil, false
}

// normalizeTwitchBoxArtURL upgrades tiny 40x53 TwitchDownloader thumbnails to crisp 285x380 box art.
func normalizeTwitchBoxArtURL(raw string) string {
	if raw == "" {
		return ""
	}
	return strings.ReplaceAll(raw, "-40x53.jpg", "-285x380.jpg")
}
