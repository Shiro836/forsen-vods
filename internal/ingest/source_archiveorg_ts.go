package ingest

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// ArchiveOrgTSSourceName is the canonical registry name for Archive.org monolithic
// single-file .ts/.mp4 stream archives (e.g. @forsenarchive).
const ArchiveOrgTSSourceName = "archive_org_ts"

// ArchiveOrgTSSourceConfig configures ArchiveOrgTSSource.
type ArchiveOrgTSSourceConfig struct {
	BaseURL    string
	Account    string // Archive.org account screenname, e.g. "@forsenarchive"
	Uploader   string // Archive.org uploader email for fast date-windowed search, e.g. "forsenarchival@gmail.com"
	HTTPClient *http.Client
}

// ArchiveOrgTSSource discovers and resolves monolithic raw .ts/.mp4 streams uploaded
// by an Archive.org account (such as @forsenarchive, which omits "forsen" from 2021+ IDs).
type ArchiveOrgTSSource struct {
	baseURL    string
	account    string
	uploader   string
	httpClient *http.Client
}

// NewArchiveOrgTSSource constructs an ArchiveOrgTSSource with explicit defaults.
func NewArchiveOrgTSSource(cfg ArchiveOrgTSSourceConfig) *ArchiveOrgTSSource {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if base == "" {
		base = defaultArchiveOrgBaseURL
	}
	account := strings.TrimSpace(cfg.Account)
	if account == "" {
		account = "@forsenarchive"
	}
	if !strings.HasPrefix(account, "@") {
		account = "@" + account
	}
	uploader := strings.TrimSpace(cfg.Uploader)
	if uploader == "" && strings.EqualFold(account, "@forsenarchive") {
		uploader = "forsenarchival@gmail.com"
	}
	client := cfg.HTTPClient
	if client == nil {
		client = newDirectExternalHTTPClient()
	}
	return &ArchiveOrgTSSource{
		baseURL:    base,
		account:    account,
		uploader:   uploader,
		httpClient: client,
	}
}

func (s *ArchiveOrgTSSource) Name() string { return ArchiveOrgTSSourceName }

type archiveOrgPageProductionResp struct {
	Response struct {
		Body struct {
			PageElements struct {
				Uploads struct {
					Hits struct {
						Total int `json:"total"`
						Hits  []struct {
							Fields struct {
								Identifier string `json:"identifier"`
								Title      any    `json:"title"`
								Date       string `json:"date"`
								PublicDate string `json:"publicdate"`
								ItemSize   int64  `json:"item_size"`
							} `json:"fields"`
						} `json:"hits"`
					} `json:"hits"`
				} `json:"uploads"`
			} `json:"page_elements"`
		} `json:"body"`
	} `json:"response"`
}

func (s *ArchiveOrgTSSource) List(ctx context.Context, q SourceListQuery) ([]VODCandidate, error) {
	if id := strings.TrimSpace(q.ID); id != "" {
		meta, err := fetchArchiveOrgItemMetadata(ctx, s.httpClient, s.baseURL, id)
		if err != nil {
			return nil, err
		}
		file := findArchiveOrgPrimaryMediaFile(meta.Files)
		if file == nil {
			return nil, fmt.Errorf("%w: archive.org item %q has no .ts/.mp4 video file", ErrSourceNotFound, id)
		}
		startedAt := parseArchiveOrgTimestamp(id, meta.Metadata.Date, meta.Metadata.PublicDate)
		title := strings.TrimSpace(meta.Metadata.Title)
		if title == "" {
			title = id
		}
		return []VODCandidate{{
			SourceName:    ArchiveOrgTSSourceName,
			ArchiveSource: db.SourceExternalImport,
			ExternalID:    id,
			TwitchVODID:   extractTwitchVODIDFromIdentifier(id),
			Title:         title,
			StartedAt:     startedAt,
			DurationMS:    effectiveTSDurationMS(file.durationMS(), file.sizeBytes()),
			SizeBytes:     file.sizeBytes(),
			SourceURL:     archiveOrgDetailsURL(s.baseURL, id),
		}}, nil
	}

	var out []VODCandidate
	if s.uploader != "" {
		searchQuery := fmt.Sprintf(`uploader:%q`, s.uploader)
		if !q.From.IsZero() || !q.To.IsZero() {
			fromStr := "*"
			if !q.From.IsZero() {
				fromStr = q.From.UTC().AddDate(0, 0, -2).Format("2006-01-02")
			}
			toStr := "*"
			if !q.To.IsZero() {
				// Pad upper publicdate generously for late uploads; MatchesTimeWindow filters exact stream timestamps.
				toStr = q.To.UTC().AddDate(0, 0, 30).Format("2006-01-02")
			}
			searchQuery = fmt.Sprintf(`%s AND publicdate:[%s TO %s]`, searchQuery, fromStr, toStr)
		}

		const rowsPerPage = 500
		for page := 1; ; page++ {
			params := url.Values{}
			params.Set("q", searchQuery)
			params.Add("fl[]", "identifier")
			params.Add("fl[]", "title")
			params.Add("fl[]", "date")
			params.Add("fl[]", "publicdate")
			params.Add("fl[]", "item_size")
			params.Set("rows", fmt.Sprintf("%d", rowsPerPage))
			params.Set("page", fmt.Sprintf("%d", page))
			params.Set("output", "json")
			params.Add("sort[]", "publicdate desc")

			searchURL := fmt.Sprintf("%s/advancedsearch.php?%s", s.baseURL, params.Encode())
			var resp archiveOrgAdvancedSearchResp
			if _, err := fetchArchiveOrgJSON(ctx, s.httpClient, searchURL, &resp); err != nil {
				return nil, fmt.Errorf("ingest: archive_org_ts search %s page %d: %w", s.account, page, err)
			}
			if len(resp.Response.Docs) == 0 {
				break
			}
			for _, doc := range resp.Response.Docs {
				id := strings.TrimSpace(doc.Identifier)
				if id == "" || doc.ItemSize < archiveOrgMinVideoBytes {
					continue
				}
				startedAt := parseArchiveOrgTimestamp(id, doc.Date, doc.PublicDate)
				if !q.MatchesTimeWindow(startedAt) {
					continue
				}
				title := strings.TrimSpace(fmt.Sprint(doc.Title))
				if title == "" || title == "<nil>" {
					title = id
				}
				out = append(out, VODCandidate{
					SourceName:    ArchiveOrgTSSourceName,
					ArchiveSource: db.SourceExternalImport,
					ExternalID:    id,
					TwitchVODID:   extractTwitchVODIDFromIdentifier(id),
					Title:         title,
					StartedAt:     startedAt,
					SizeBytes:     doc.ItemSize,
					SourceURL:     archiveOrgDetailsURL(s.baseURL, id),
				})
			}
			if page*rowsPerPage >= resp.Response.NumFound {
				break
			}
		}
	} else {
		const hitsPerPage = 500
		for page := 1; page <= 20; page++ {
			params := url.Values{}
			params.Set("page_type", "account_details")
			params.Set("page_target", s.account)
			params.Set("page_elements", `["uploads"]`)
			params.Set("hits_per_page", fmt.Sprintf("%d", hitsPerPage))
			params.Set("page", fmt.Sprintf("%d", page))

			apiURL := fmt.Sprintf("%s/services/search/beta/page_production/?%s", s.baseURL, params.Encode())
			var resp archiveOrgPageProductionResp
			if _, err := fetchArchiveOrgJSON(ctx, s.httpClient, apiURL, &resp); err != nil {
				return nil, fmt.Errorf("ingest: archive_org_ts list %s page %d: %w", s.account, page, err)
			}

			hitsObj := resp.Response.Body.PageElements.Uploads.Hits
			if len(hitsObj.Hits) == 0 {
				break
			}
			for _, h := range hitsObj.Hits {
				f := h.Fields
				id := strings.TrimSpace(f.Identifier)
				if id == "" || f.ItemSize < archiveOrgMinVideoBytes {
					continue
				}
				startedAt := parseArchiveOrgTimestamp(id, f.Date, f.PublicDate)
				if !q.MatchesTimeWindow(startedAt) {
					continue
				}
				title := strings.TrimSpace(fmt.Sprint(f.Title))
				if title == "" || title == "<nil>" {
					title = id
				}
				out = append(out, VODCandidate{
					SourceName:    ArchiveOrgTSSourceName,
					ArchiveSource: db.SourceExternalImport,
					ExternalID:    id,
					TwitchVODID:   extractTwitchVODIDFromIdentifier(id),
					Title:         title,
					StartedAt:     startedAt,
					SizeBytes:     f.ItemSize,
					SourceURL:     archiveOrgDetailsURL(s.baseURL, id),
				})
			}
			if page*hitsPerPage >= hitsObj.Total {
				break
			}
		}
	}

	sortCandidates(out, q.SortAsc)
	if q.Limit > 0 && len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out, nil
}

func (s *ArchiveOrgTSSource) Resolve(ctx context.Context, c VODCandidate) (*ResolvedVOD, error) {
	id := strings.TrimSpace(c.ExternalID)
	if id == "" {
		return nil, fmt.Errorf("%w: empty archive.org identifier", ErrSourceNotFound)
	}
	meta, err := fetchArchiveOrgItemMetadata(ctx, s.httpClient, s.baseURL, id)
	if err != nil {
		return nil, err
	}

	file := findArchiveOrgPrimaryMediaFile(meta.Files)
	if file == nil {
		return nil, fmt.Errorf("%w: archive.org item %q has no original .ts/.mp4 media file", ErrSourceNotFound, id)
	}

	startedAt := c.StartedAt.UTC()
	if startedAt.IsZero() {
		startedAt = parseArchiveOrgTimestamp(id, meta.Metadata.Date, meta.Metadata.PublicDate)
	}

	ext := strings.ToLower(filepath.Ext(file.Name))
	if ext == "" {
		ext = ".ts"
	}

	fileURLs := archiveOrgDirectFileURLs(s.baseURL, meta, id, file.Name)
	concurrency := archiveOrgDownloadConcurrencyForClient(s.httpClient)

	// Probe leading .ts bytes for Twitch's authoritative in-band ID3v2.4 TDEN timestamp so
	// uploader clock skew (e.g. @forsenarchive filename 10-24m fast) is corrected upfront.
	if ext == ".ts" && len(fileURLs) > 0 {
		fallbackURL := ""
		if len(fileURLs) > 1 {
			fallbackURL = fileURLs[1]
		}
		if id3Start, ok, _ := probeRemoteSegmentID3WallTime(ctx, s.httpClient, fileURLs[0], fallbackURL); ok && !id3Start.IsZero() {
			startedAt = id3Start
		}
	}

	return &ResolvedVOD{
		Kind:                MediaKindSingleFile,
		StartedAt:           startedAt,
		DurationMS:          effectiveTSDurationMS(file.durationMS(), file.sizeBytes()),
		TwitchVODID:         extractTwitchVODIDFromIdentifier(id),
		FileURL:             fileURLs[0],
		FileFallbackURLs:    fileURLs[1:],
		FileExt:             ext,
		HTTPClient:          s.httpClient,
		DownloadConcurrency: concurrency,
	}, nil
}

// ArchiveOrgTSItem describes a resolved monolithic .ts/.mp4 recording from ArchiveOrgTSSource.
type ArchiveOrgTSItem struct {
	Identifier string
	StartedAt  time.Time
	DurationMS int64
	SizeBytes  int64
	FileExt    string
	FileURLs   []string
	SourceURL  string
}

// FindMatchingItems discovers all monolithic recordings from this account that overlap
// the broadcast [startedAt, startedAt+durationMS] (including mid-stream reconnect splits).
func (s *ArchiveOrgTSSource) FindMatchingItems(ctx context.Context, startedAt time.Time, durationMS int64) ([]ArchiveOrgTSItem, error) {
	if startedAt.IsZero() {
		return nil, nil
	}
	winDur := time.Duration(durationMS) * time.Millisecond
	if winDur <= 0 {
		winDur = 6 * time.Hour
	}
	winStart := startedAt.UTC().Add(-90 * time.Minute)
	winEnd := startedAt.UTC().Add(winDur + 30*time.Minute)

	var cands []VODCandidate
	if s.uploader != "" {
		fromDate := startedAt.UTC().AddDate(0, 0, -1).Format("2006-01-02")
		toDate := startedAt.UTC().AddDate(0, 0, 2).Format("2006-01-02")
		params := url.Values{}
		params.Set("q", fmt.Sprintf(`uploader:%q AND publicdate:[%s TO %s]`, s.uploader, fromDate, toDate))
		params.Add("fl[]", "identifier")
		params.Add("fl[]", "title")
		params.Add("fl[]", "date")
		params.Add("fl[]", "publicdate")
		params.Add("fl[]", "item_size")
		params.Set("rows", "50")
		params.Set("output", "json")

		searchURL := fmt.Sprintf("%s/advancedsearch.php?%s", s.baseURL, params.Encode())
		var resp archiveOrgAdvancedSearchResp
		if _, err := fetchArchiveOrgJSON(ctx, s.httpClient, searchURL, &resp); err == nil {
			for _, doc := range resp.Response.Docs {
				id := strings.TrimSpace(doc.Identifier)
				if id == "" || doc.ItemSize < archiveOrgMinVideoBytes {
					continue
				}
				ts := parseArchiveOrgTimestamp(id, doc.Date, doc.PublicDate)
				if ts.IsZero() || ts.Before(winStart) || ts.After(winEnd) {
					continue
				}
				cands = append(cands, VODCandidate{
					SourceName:    ArchiveOrgTSSourceName,
					ArchiveSource: db.SourceExternalImport,
					ExternalID:    id,
					StartedAt:     ts,
					SizeBytes:     doc.ItemSize,
					SourceURL:     archiveOrgDetailsURL(s.baseURL, id),
				})
			}
		} else {
			// Fallback to List when test server or custom account lacks advancedsearch.php.
			cands, err = s.List(ctx, SourceListQuery{From: winStart, To: winEnd, SortAsc: true})
			if err != nil {
				return nil, err
			}
		}
	} else {
		var err error
		cands, err = s.List(ctx, SourceListQuery{From: winStart, To: winEnd, SortAsc: true})
		if err != nil {
			return nil, err
		}
	}

	sortCandidates(cands, true)
	out := make([]ArchiveOrgTSItem, 0, len(cands))
	for _, c := range cands {
		meta, err := fetchArchiveOrgItemMetadata(ctx, s.httpClient, s.baseURL, c.ExternalID)
		if err != nil {
			continue
		}
		file := findArchiveOrgPrimaryMediaFile(meta.Files)
		if file == nil {
			continue
		}
		ext := strings.ToLower(filepath.Ext(file.Name))
		if ext == "" {
			ext = ".ts"
		}
		out = append(out, ArchiveOrgTSItem{
			Identifier: c.ExternalID,
			StartedAt:  c.StartedAt.UTC(),
			DurationMS: effectiveTSDurationMS(file.durationMS(), file.sizeBytes()),
			SizeBytes:  file.sizeBytes(),
			FileExt:    ext,
			FileURLs:   archiveOrgDirectFileURLs(s.baseURL, meta, c.ExternalID, file.Name),
			SourceURL:  c.SourceURL,
		})
	}
	return out, nil
}

func findArchiveOrgPrimaryMediaFile(files []archiveOrgFile) *archiveOrgFile {
	var best *archiveOrgFile
	var bestSize int64
	for i := range files {
		f := &files[i]
		if f.Source != "" && f.Source != "original" {
			continue
		}
		low := strings.ToLower(strings.TrimSpace(f.Name))
		if !strings.HasSuffix(low, ".ts") && !strings.HasSuffix(low, ".mp4") && !strings.HasSuffix(low, ".mkv") {
			continue
		}
		// Skip rendered chat sidecar videos when a full stream file is present.
		if strings.HasSuffix(low, "chat.mp4") {
			continue
		}
		sz := f.sizeBytes()
		if best == nil || sz > bestSize {
			best = f
			bestSize = sz
		}
	}
	return best
}
