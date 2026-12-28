package ingest

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path"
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

// ArchiveOrgHLSSegment describes one playable segment resolved from an Archive.org HLS item.
type ArchiveOrgHLSSegment struct {
	Index         int
	StartMS       int64
	DurationMS    int64
	URL           string
	FallbackURL   string
	MirrorURLs    []string
	Discontinuity bool
	RawMuted      bool // true when index.m3u8 referenced a -muted.ts segment
	Muted         bool // true only when no unmuted .ts sibling exists in Archive.org metadata
	ProgramDate   time.Time
}

// ArchiveOrgHLSPlan holds the resolved segment timeline for an Archive.org HLS item,
// preferring unmuted sibling .ts files whenever present alongside -muted.ts entries.
type ArchiveOrgHLSPlan struct {
	Identifier       string
	StartedAt        time.Time
	TotalDurationMS  int64
	MirrorCount      int
	Segments         []ArchiveOrgHLSSegment
	MutedSegments    []db.MutedSegment
	RawMutedSegments []db.MutedSegment
}

// ResolvePlan fetches Archive.org item metadata + HLS playlist and resolves all playable
// segments, rewriting -muted.ts entries to their unmuted .ts siblings whenever present.
func (s *ArchiveOrgHLSSource) ResolvePlan(ctx context.Context, identifier string, hintStartedAt time.Time) (*ArchiveOrgHLSPlan, error) {
	id := strings.TrimSpace(identifier)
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

	// Build original file lookup so -muted.ts playlist entries can be upgraded to unmuted .ts
	// siblings when @internetchonker archived both live unmuted and post-VOD muted files.
	origFiles := make(map[string]struct{}, len(meta.Files))
	for _, f := range meta.Files {
		if f.Source != "" && f.Source != "original" {
			continue
		}
		if name := strings.TrimSpace(f.Name); name != "" {
			origFiles[name] = struct{}{}
		}
	}
	playlistDir := path.Dir(strings.TrimLeft(playlistFile, "/"))
	if playlistDir == "." {
		playlistDir = ""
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

	segs := make([]ArchiveOrgHLSSegment, 0, len(pl.Segments))
	var totalMS int64
	startedAt := hintStartedAt.UTC()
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
		var mirrorURLs []string
		if len(mirrorPlaylists) > 1 {
			mirrorURLs = make([]string, 0, len(mirrorPlaylists))
			for _, mpl := range mirrorPlaylists {
				mirrorURLs = append(mirrorURLs, mpl.Segments[segIdx].URL)
			}
			primaryURL = mirrorURLs[0]
			fallbackURL = mirrorURLs[1]
		} else {
			mirrorURLs = []string{primaryURL}
		}

		rawMuted := seg.Muted
		effectiveMuted := seg.Muted
		if rawMuted {
			if unmutedURLs, ok := resolveUnmutedSiblingURLList(origFiles, playlistDir, mirrorURLs); ok {
				mirrorURLs = unmutedURLs
				primaryURL = mirrorURLs[0]
				if len(mirrorURLs) > 1 {
					fallbackURL = mirrorURLs[1]
				}
				effectiveMuted = false
			}
		}

		segs = append(segs, ArchiveOrgHLSSegment{
			Index:         len(segs),
			StartMS:       totalMS,
			DurationMS:    durMS,
			URL:           primaryURL,
			FallbackURL:   fallbackURL,
			MirrorURLs:    mirrorURLs,
			Discontinuity: seg.Discontinuity,
			RawMuted:      rawMuted,
			Muted:         effectiveMuted,
			ProgramDate:   seg.ProgramDate,
		})
		totalMS += durMS
	}
	if len(segs) == 0 {
		return nil, fmt.Errorf("ingest: archive.org playlist %s has 0 playable segments", playlistURL)
	}

	return &ArchiveOrgHLSPlan{
		Identifier:       id,
		StartedAt:        startedAt,
		TotalDurationMS:  totalMS,
		MirrorCount:      max(1, len(mirrorPlaylists)),
		Segments:         segs,
		MutedSegments:    collectArchiveOrgMutedRanges(segs, false),
		RawMutedSegments: collectArchiveOrgMutedRanges(segs, true),
	}, nil
}

func (s *ArchiveOrgHLSSource) Resolve(ctx context.Context, c VODCandidate) (*ResolvedVOD, error) {
	plan, err := s.ResolvePlan(ctx, c.ExternalID, c.StartedAt)
	if err != nil {
		return nil, err
	}

	segs := make([]MediaSegment, len(plan.Segments))
	for i, seg := range plan.Segments {
		segs[i] = MediaSegment{
			URL:           seg.URL,
			FallbackURL:   seg.FallbackURL,
			MirrorURLs:    seg.MirrorURLs,
			DurationMS:    seg.DurationMS,
			Discontinuity: seg.Discontinuity,
			Muted:         seg.Muted,
			ProgramDate:   seg.ProgramDate,
		}
	}

	// Probe the first .ts segment across all mirrors so width, height, and fps reflect actual
	// video metadata and strictly enforce the >=1920x1080 archival invariant without dying on one slow node.
	probeURLs := segs[0].allURLs()
	width, height, fps, err := s.probeSegmentZero(ctx, probeURLs)
	if err != nil {
		return nil, fmt.Errorf("ingest: probe archive.org %s segment 0: %w", plan.Identifier, err)
	}
	if err := validateArchivalResolution(plan.Identifier, width, height, s.minSourceHeight); err != nil {
		return nil, err
	}

	concurrency := archiveOrgDownloadConcurrencyForClient(s.httpClient)

	return &ResolvedVOD{
		Kind:                MediaKindHLS,
		Width:               width,
		Height:              height,
		FPS:                 sanitizeFPS(fps),
		StartedAt:           plan.StartedAt,
		DurationMS:          plan.TotalDurationMS,
		TwitchVODID:         extractTwitchVODIDFromIdentifier(plan.Identifier),
		Segments:            segs,
		HTTPClient:          s.httpClient,
		DownloadConcurrency: concurrency,
		SegmentTimeout:      180 * time.Second,
		MutedSegments:       plan.MutedSegments,
	}, nil
}

func resolveUnmutedSiblingURLs(origFiles map[string]struct{}, playlistDir, primaryURL, fallbackURL string) (string, string, bool) {
	u, err := url.Parse(primaryURL)
	if err != nil {
		return primaryURL, fallbackURL, false
	}
	base := path.Base(u.Path)
	low := strings.ToLower(base)
	if !strings.HasSuffix(low, "-muted.ts") {
		return primaryURL, fallbackURL, false
	}
	unmutedBase := base[:len(base)-len("-muted.ts")] + ".ts"
	relPath := unmutedBase
	if playlistDir != "" {
		relPath = playlistDir + "/" + unmutedBase
	}
	if _, exists := origFiles[relPath]; !exists {
		return primaryURL, fallbackURL, false
	}

	rewrite := func(rawURL string) string {
		if rawURL == "" {
			return ""
		}
		pu, pErr := url.Parse(rawURL)
		if pErr != nil {
			return rawURL
		}
		if strings.HasSuffix(strings.ToLower(pu.Path), "-muted.ts") {
			pu.Path = pu.Path[:len(pu.Path)-len("-muted.ts")] + ".ts"
		}
		return pu.String()
	}

	return rewrite(primaryURL), rewrite(fallbackURL), true
}

func resolveUnmutedSiblingURLList(origFiles map[string]struct{}, playlistDir string, urls []string) ([]string, bool) {
	if len(urls) == 0 {
		return urls, false
	}
	primary, _, ok := resolveUnmutedSiblingURLs(origFiles, playlistDir, urls[0], "")
	if !ok {
		return urls, false
	}
	out := make([]string, len(urls))
	out[0] = primary
	for i := 1; i < len(urls); i++ {
		rewritten, _, _ := resolveUnmutedSiblingURLs(origFiles, playlistDir, urls[i], "")
		out[i] = rewritten
	}
	return out, true
}

func collectArchiveOrgMutedRanges(segs []ArchiveOrgHLSSegment, raw bool) []db.MutedSegment {
	var out []db.MutedSegment
	inRun := false
	var runStartMS, runEndMS int64
	for _, seg := range segs {
		muted := seg.Muted
		if raw {
			muted = seg.RawMuted
		}
		if muted {
			if !inRun {
				inRun = true
				runStartMS = seg.StartMS
			}
			runEndMS = seg.StartMS + seg.DurationMS
			continue
		}
		if inRun {
			out = append(out, db.MutedSegment{
				OffsetMS:   runStartMS,
				DurationMS: runEndMS - runStartMS,
			})
			inRun = false
		}
	}
	if inRun {
		out = append(out, db.MutedSegment{
			OffsetMS:   runStartMS,
			DurationMS: runEndMS - runStartMS,
		})
	}
	return out
}

const (
	archiveOrgProbeTotalTimeout   = 360 * time.Second
	archiveOrgProbeAttemptTimeout = 180 * time.Second
)

func (s *ArchiveOrgHLSSource) probeSegmentZero(ctx context.Context, segURLs []string) (int, int, float64, error) {
	if s.quota == nil {
		return 0, 0, 0, fmt.Errorf("ingest: archive_org_hls probe requires QuotaGuard")
	}
	dlCtx, cancel := context.WithTimeout(ctx, archiveOrgProbeTotalTimeout)
	attempts := max(segmentDownloadAttempts, len(segURLs)*2)
	data, err := downloadSegmentFromMirrorsAdaptive(dlCtx, s.httpClient, newMirrorSelector(), segURLs, maxSegmentBytes, attempts, archiveOrgProbeAttemptTimeout)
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
