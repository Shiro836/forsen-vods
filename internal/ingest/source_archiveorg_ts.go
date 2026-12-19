package ingest

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// ArchiveOrgTSSourceName is the canonical registry name for Archive.org monolithic
// single-file .ts/.mp4 stream archives (e.g. @forsenarchive).
const ArchiveOrgTSSourceName = "archive_org_ts"

// ArchiveOrgTSSourceConfig configures ArchiveOrgTSSource.
type ArchiveOrgTSSourceConfig struct {
	BaseURL    string
	Account    string // Archive.org account screenname, e.g. "@forsenarchive"
	HTTPClient *http.Client
}

// ArchiveOrgTSSource discovers and resolves monolithic raw .ts/.mp4 streams uploaded
// by an Archive.org account (such as @forsenarchive, which omits "forsen" from 2021+ IDs).
type ArchiveOrgTSSource struct {
	baseURL    string
	account    string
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
	client := cfg.HTTPClient
	if client == nil {
		client = newDirectExternalHTTPClient()
	}
	return &ArchiveOrgTSSource{
		baseURL:    base,
		account:    account,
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
			DurationMS:    file.durationMS(),
			SourceURL:     archiveOrgDetailsURL(s.baseURL, id),
		}}, nil
	}

	var out []VODCandidate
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
	concurrency := 6 * len(fileURLs)
	if concurrency < 6 {
		concurrency = 6
	}

	return &ResolvedVOD{
		Kind:                MediaKindSingleFile,
		StartedAt:           startedAt,
		DurationMS:          file.durationMS(),
		TwitchVODID:         extractTwitchVODIDFromIdentifier(id),
		FileURL:             fileURLs[0],
		FileFallbackURLs:    fileURLs[1:],
		FileExt:             ext,
		HTTPClient:          s.httpClient,
		DownloadConcurrency: concurrency,
	}, nil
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
