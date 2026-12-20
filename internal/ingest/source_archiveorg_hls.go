package ingest

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

// ArchiveOrgHLSSourceName is the canonical registry name for Archive.org chunked HLS items
// (e.g. @internetchonker's twitch-chunked/index.m3u8 + *.ts captures).
const ArchiveOrgHLSSourceName = "archive_org_hls"

// ArchiveOrgHLSSourceConfig configures ArchiveOrgHLSSource.
type ArchiveOrgHLSSourceConfig struct {
	BaseURL         string
	Uploader        string // e.g. "internetchonker@pm.me"
	QueryFilter     string // e.g. "forsen"
	HTTPClient      *http.Client
	Quota           *storage.QuotaGuard
	FFprobeBin      string
	MinSourceHeight int
}

// ArchiveOrgHLSSource discovers and resolves Archive.org items containing native HLS .m3u8 + .ts segments.
type ArchiveOrgHLSSource struct {
	baseURL         string
	uploader        string
	queryFilter     string
	httpClient      *http.Client
	quota           *storage.QuotaGuard
	ffprobeBin      string
	minSourceHeight int
}

// NewArchiveOrgHLSSource constructs an ArchiveOrgHLSSource with explicit defaults.
func NewArchiveOrgHLSSource(cfg ArchiveOrgHLSSourceConfig) *ArchiveOrgHLSSource {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if base == "" {
		base = defaultArchiveOrgBaseURL
	}
	uploader := strings.TrimSpace(cfg.Uploader)
	if uploader == "" {
		uploader = "internetchonker@pm.me"
	}
	queryFilter := strings.TrimSpace(cfg.QueryFilter)
	if queryFilter == "" {
		queryFilter = "forsen"
	}
	client := cfg.HTTPClient
	if client == nil {
		client = newDirectExternalHTTPClient()
	}
	ffprobeBin := strings.TrimSpace(cfg.FFprobeBin)
	if ffprobeBin == "" {
		ffprobeBin = "ffprobe"
	}
	minH := cfg.MinSourceHeight
	if minH < 1080 {
		minH = 1080
	}
	return &ArchiveOrgHLSSource{
		baseURL:         base,
		uploader:        uploader,
		queryFilter:     queryFilter,
		httpClient:      client,
		quota:           cfg.Quota,
		ffprobeBin:      ffprobeBin,
		minSourceHeight: minH,
	}
}

func (s *ArchiveOrgHLSSource) Name() string { return ArchiveOrgHLSSourceName }

type archiveOrgAdvancedSearchResp struct {
	Response struct {
		NumFound int `json:"numFound"`
		Docs     []struct {
			Identifier string `json:"identifier"`
			Title      any    `json:"title"`
			Date       string `json:"date"`
			PublicDate string `json:"publicdate"`
			ItemSize   int64  `json:"item_size"`
		} `json:"docs"`
	} `json:"response"`
}

func (s *ArchiveOrgHLSSource) List(ctx context.Context, q SourceListQuery) ([]VODCandidate, error) {
	if id := strings.TrimSpace(q.ID); id != "" {
		meta, err := fetchArchiveOrgItemMetadata(ctx, s.httpClient, s.baseURL, id)
		if err != nil {
			return nil, err
		}
		if findArchiveOrgHLSPlaylist(meta.Files) == "" {
			return nil, fmt.Errorf("%w: archive.org item %q has no HLS .m3u8 playlist", ErrSourceNotFound, id)
		}
		startedAt := parseArchiveOrgTimestamp(id, meta.Metadata.Date, meta.Metadata.PublicDate)
		title := strings.TrimSpace(meta.Metadata.Title)
		if title == "" {
			title = id
		}
		return []VODCandidate{{
			SourceName:    ArchiveOrgHLSSourceName,
			ArchiveSource: db.SourceExternalImport,
			ExternalID:    id,
			TwitchVODID:   extractTwitchVODIDFromIdentifier(id),
			Title:         title,
			StartedAt:     startedAt,
			SourceURL:     archiveOrgDetailsURL(s.baseURL, id),
		}}, nil
	}

	searchQuery := fmt.Sprintf(`uploader:%q AND %s`, s.uploader, s.queryFilter)
	if !q.From.IsZero() || !q.To.IsZero() {
		fromStr := "*"
		if !q.From.IsZero() {
			// Broaden by 1 day on the Archive.org date index, then filter exact timestamps locally.
			fromStr = q.From.UTC().AddDate(0, 0, -1).Format("2006-01-02")
		}
		toStr := "*"
		if !q.To.IsZero() {
			toStr = q.To.UTC().AddDate(0, 0, 1).Format("2006-01-02")
		}
		searchQuery = fmt.Sprintf(`%s AND date:[%s TO %s]`, searchQuery, fromStr, toStr)
	}

	var out []VODCandidate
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
		params.Add("sort[]", "date desc")

		searchURL := fmt.Sprintf("%s/advancedsearch.php?%s", s.baseURL, params.Encode())
		var resp archiveOrgAdvancedSearchResp
		if _, err := fetchArchiveOrgJSON(ctx, s.httpClient, searchURL, &resp); err != nil {
			return nil, fmt.Errorf("ingest: archive_org_hls search page %d: %w", page, err)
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
				SourceName:    ArchiveOrgHLSSourceName,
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

	sortCandidates(out, q.SortAsc)
	if q.Limit > 0 && len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out, nil
}

func (s *ArchiveOrgHLSSource) Resolve(ctx context.Context, c VODCandidate) (*ResolvedVOD, error) {
	id := strings.TrimSpace(c.ExternalID)
	if id == "" {
		return nil, fmt.Errorf("%w: empty archive.org identifier", ErrSourceNotFound)
	}
	meta, err := fetchArchiveOrgItemMetadata(ctx, s.httpClient, s.baseURL, id)
	if err != nil {
		return nil, err
	}

	playlistFile := findArchiveOrgHLSPlaylist(meta.Files)
	if playlistFile == "" {
		return nil, fmt.Errorf("%w: archive.org item %q has no HLS .m3u8 playlist", ErrSourceNotFound, id)
	}
	playlistURLs := archiveOrgDirectFileURLs(s.baseURL, meta, id, playlistFile)
	playlistURL := playlistURLs[0]

	var (
		body       string
		statusCode int
	)
	for i, candidateURL := range playlistURLs {
		plCtx, cancel := context.WithTimeout(ctx, playlistFetchTimeout)
		body, statusCode, err = fetchPlaylist(plCtx, s.httpClient, candidateURL)
		cancel()
		if err == nil && statusCode == http.StatusOK {
			playlistURL = candidateURL
			break
		}
		if i+1 < len(playlistURLs) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("ingest: fetch archive.org playlist %s: %w", candidateURL, err)
		}
		return nil, &httpStatusError{URL: candidateURL, StatusCode: statusCode, Status: http.StatusText(statusCode)}
	}

	pl, err := twitch.ParseMediaPlaylist(body, playlistURL)
	if err != nil {
		return nil, fmt.Errorf("ingest: parse archive.org playlist %s: %w", playlistURL, err)
	}

	// Build secondary mirror playlist segment URLs when Archive.org exposes both d1 and d2 so
	// downloads stripe evenly across both storage nodes and fail over cleanly on retry.
	var mirrorPlaylists []*twitch.MediaPlaylist
	for _, mURL := range playlistURLs {
		if mURL == playlistURL {
			mirrorPlaylists = append(mirrorPlaylists, pl)
			continue
		}
		if mpl, mErr := twitch.ParseMediaPlaylist(body, mURL); mErr == nil && len(mpl.Segments) == len(pl.Segments) {
			mirrorPlaylists = append(mirrorPlaylists, mpl)
		}
	}

	segs := make([]MediaSegment, 0, len(pl.Segments))
	var totalMS int64
	startedAt := c.StartedAt.UTC()
	for segIdx, seg := range pl.Segments {
		if seg.IsAd {
			continue
		}
		durMS := max(int64(0), seg.DurationMS)
		if startedAt.IsZero() && !seg.ProgramDate.IsZero() {
			startedAt = seg.ProgramDate.UTC()
		} else if len(segs) == 0 && !seg.ProgramDate.IsZero() {
			// Prefer exact millisecond PDT from segment 0 over coarse filename timestamp.
			startedAt = seg.ProgramDate.UTC()
		}
		primaryURL := seg.URL
		fallbackURL := ""
		if len(mirrorPlaylists) > 1 {
			mPrimary := len(segs) % len(mirrorPlaylists)
			mFallback := (mPrimary + 1) % len(mirrorPlaylists)
			primaryURL = mirrorPlaylists[mPrimary].Segments[segIdx].URL
			fallbackURL = mirrorPlaylists[mFallback].Segments[segIdx].URL
		}
		segs = append(segs, MediaSegment{
			URL:           primaryURL,
			FallbackURL:   fallbackURL,
			DurationMS:    durMS,
			Discontinuity: seg.Discontinuity,
			Muted:         seg.Muted,
			ProgramDate:   seg.ProgramDate,
		})
		totalMS += durMS
	}
	if len(segs) == 0 {
		return nil, fmt.Errorf("ingest: archive.org playlist %s has 0 playable segments", playlistURL)
	}

	// Probe the first .ts segment so width, height, and fps reflect actual video metadata
	// and strictly enforce the >=1920x1080 archival invariant.
	width, height, fps, err := s.probeSegmentZero(ctx, segs[0].URL)
	if err != nil {
		return nil, fmt.Errorf("ingest: probe archive.org %s segment 0: %w", id, err)
	}
	if err := validateArchivalResolution(id, width, height, s.minSourceHeight); err != nil {
		return nil, err
	}

	// Stripe 6 workers per Archive.org storage node (12 across d1+d2, 6 on single mirror).
	concurrency := 6 * len(mirrorPlaylists)
	if concurrency < 6 {
		concurrency = 6
	}

	return &ResolvedVOD{
		Kind:                MediaKindHLS,
		Width:               width,
		Height:              height,
		FPS:                 sanitizeFPS(fps),
		StartedAt:           startedAt,
		DurationMS:          totalMS,
		TwitchVODID:         extractTwitchVODIDFromIdentifier(id),
		Segments:            segs,
		HTTPClient:          s.httpClient,
		DownloadConcurrency: concurrency,
		SegmentTimeout:      90 * time.Second,
	}, nil
}

func (s *ArchiveOrgHLSSource) probeSegmentZero(ctx context.Context, segURL string) (int, int, float64, error) {
	if s.quota == nil {
		return 0, 0, 0, fmt.Errorf("ingest: archive_org_hls probe requires QuotaGuard")
	}
	dlCtx, cancel := context.WithTimeout(ctx, backfillSegmentTimeout)
	data, err := downloadSegmentWithRetry(dlCtx, s.httpClient, segURL, maxSegmentBytes, segmentDownloadAttempts)
	cancel()
	if err != nil {
		return 0, 0, 0, err
	}
	tmpDir, err := s.quota.EnsureDir(filepath.Join("ingest", "probe_"+uuid.NewString()))
	if err != nil {
		return 0, 0, 0, err
	}
	defer os.RemoveAll(tmpDir)

	segPath := filepath.Join(tmpDir, "seg0.ts")
	if err := os.WriteFile(segPath, data, 0o600); err != nil {
		return 0, 0, 0, err
	}
	info, err := mediautil.ProbeVideoStream(ctx, s.ffprobeBin, segPath)
	if err != nil {
		return 0, 0, 0, err
	}
	return info.Width, info.Height, info.FPS, nil
}

func findArchiveOrgHLSPlaylist(files []archiveOrgFile) string {
	// Prefer twitch-chunked/index.m3u8; otherwise take any original .m3u8 playlist.
	var fallback string
	for _, f := range files {
		if f.Source != "" && f.Source != "original" {
			continue
		}
		name := strings.TrimSpace(f.Name)
		low := strings.ToLower(name)
		if !strings.HasSuffix(low, ".m3u8") {
			continue
		}
		if strings.HasSuffix(low, "twitch-chunked/index.m3u8") {
			return name
		}
		if fallback == "" {
			fallback = name
		}
	}
	return fallback
}
