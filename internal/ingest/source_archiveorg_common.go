package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	defaultArchiveOrgBaseURL      = "https://archive.org"
	archiveOrgUserAgent           = "forsen-vods/1.0 (+https://vods.forsen.fun)"
	archiveOrgMinVideoBytes       = 100 * 1024 * 1024 // Skip 0-byte failed captures & non-VOD text items
	archiveOrgDownloadConcurrency = 8                 // Per-VOD concurrency (3 parallel download_vod lanes x 8 <= 24 total sockets)
)

type archiveOrgMetadata struct {
	D1              string   `json:"d1"`
	D2              string   `json:"d2"`
	WorkableServers []string `json:"workable_servers"`
	Dir             string   `json:"dir"`
	Metadata struct {
		Identifier  string `json:"identifier"`
		Title       string `json:"title"`
		Creator     any    `json:"creator"`
		Uploader    string `json:"uploader"`
		Date        string `json:"date"`
		PublicDate  string `json:"publicdate"`
		MediaType   string `json:"mediatype"`
		Description any    `json:"description"`
	} `json:"metadata"`
	Files []archiveOrgFile `json:"files"`
}

type archiveOrgFile struct {
	Name   string `json:"name"`
	Source string `json:"source"`
	Size   string `json:"size"`
	Format string `json:"format"`
	Length string `json:"length"`
	Width  string `json:"width"`
	Height string `json:"height"`
}

func (f archiveOrgFile) sizeBytes() int64 {
	n, _ := strconv.ParseInt(strings.TrimSpace(f.Size), 10, 64)
	return n
}

func (f archiveOrgFile) durationMS() int64 {
	sec, err := strconv.ParseFloat(strings.TrimSpace(f.Length), 64)
	if err != nil || sec <= 0 {
		return 0
	}
	return int64(sec * 1000)
}

// NewArchiveOrgHTTPClient constructs an HTTP client for Archive.org metadata and media
// downloads, optionally routing requests through an HTTP/HTTPS/SOCKS5 proxy when proxyRaw
// is non-empty. Client.Timeout stays 0 so streaming segment and range-chunk transfers rely
// on per-request contexts and Transport.ResponseHeaderTimeout.
func NewArchiveOrgHTTPClient(proxyRaw string) (*http.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 64
	transport.MaxIdleConnsPerHost = 32
	transport.IdleConnTimeout = 90 * time.Second
	transport.ResponseHeaderTimeout = 45 * time.Second
	if p := strings.TrimSpace(proxyRaw); p != "" {
		u, err := url.Parse(p)
		if err != nil || u.Host == "" {
			return nil, fmt.Errorf("ingest: parse ARCHIVE_ORG_PROXY_URL: invalid proxy URL %q", p)
		}
		switch strings.ToLower(u.Scheme) {
		case "http", "https", "socks5", "socks5h":
		default:
			return nil, fmt.Errorf("ingest: parse ARCHIVE_ORG_PROXY_URL: unsupported scheme %q", u.Scheme)
		}
		transport.Proxy = http.ProxyURL(u)
	}
	return &http.Client{
		Transport: transport,
	}, nil
}

func newDirectExternalHTTPClient() *http.Client {
	client, err := NewArchiveOrgHTTPClient("")
	if err != nil {
		panic(err)
	}
	return client
}

func archiveOrgDownloadURL(baseURL, identifier, filePath string) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		base = defaultArchiveOrgBaseURL
	}
	parts := strings.Split(strings.TrimLeft(filePath, "/"), "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return fmt.Sprintf("%s/download/%s/%s", base, url.PathEscape(identifier), strings.Join(parts, "/"))
}

// archiveOrgDirectFileURLs resolves all direct Archive.org storage node mirror URLs
// (d1 and d2 + dir from /metadata/<id>) when using production archive.org, eliminating 302
// redirect hops and allowing concurrent striping/failover across both storage mirrors.
// Falls back to /download/<id>/<path> for custom/test base URLs.
func archiveOrgDirectFileURLs(baseURL string, meta *archiveOrgMetadata, identifier, filePath string) []string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		base = defaultArchiveOrgBaseURL
	}
	if meta != nil && strings.EqualFold(base, defaultArchiveOrgBaseURL) {
		dir := strings.Trim(strings.TrimSpace(meta.Dir), "/")
		if dir != "" {
			parts := strings.Split(strings.TrimLeft(filePath, "/"), "/")
			for i, p := range parts {
				parts[i] = url.PathEscape(p)
			}
			escapedPath := strings.Join(parts, "/")
			var urls []string
			seen := make(map[string]struct{}, 2+len(meta.WorkableServers))
			// Prefer Archive.org's reported workable_servers before d1/d2 so currently
			// healthier storage nodes are tried first on single-shot fetches and cold probes.
			hosts := make([]string, 0, len(meta.WorkableServers)+2)
			hosts = append(hosts, meta.WorkableServers...)
			hosts = append(hosts, meta.D1, meta.D2)
			for _, rawHost := range hosts {
				host := strings.TrimSpace(rawHost)
				if host == "" {
					continue
				}
				if _, dup := seen[host]; dup {
					continue
				}
				seen[host] = struct{}{}
				urls = append(urls, fmt.Sprintf("https://%s/%s/%s", host, dir, escapedPath))
			}
			if len(urls) > 0 {
				return urls
			}
		}
	}
	return []string{archiveOrgDownloadURL(base, identifier, filePath)}
}

// archiveOrgDirectFileURL resolves the primary direct Archive.org storage node URL.
func archiveOrgDirectFileURL(baseURL string, meta *archiveOrgMetadata, identifier, filePath string) string {
	return archiveOrgDirectFileURLs(baseURL, meta, identifier, filePath)[0]
}

func archiveOrgDetailsURL(baseURL, identifier string) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		base = defaultArchiveOrgBaseURL
	}
	return fmt.Sprintf("%s/details/%s", base, url.PathEscape(identifier))
}

func fetchArchiveOrgJSON(ctx context.Context, client *http.Client, targetURL string, dst any) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("User-Agent", archiveOrgUserAgent)
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 32*1024*1024))
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, &httpStatusError{
			URL:        targetURL,
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
		}
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return resp.StatusCode, fmt.Errorf("ingest: decode archive.org JSON %s: %w", targetURL, err)
	}
	return resp.StatusCode, nil
}

func fetchArchiveOrgItemMetadata(ctx context.Context, client *http.Client, baseURL, identifier string) (*archiveOrgMetadata, error) {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		base = defaultArchiveOrgBaseURL
	}
	metaURL := fmt.Sprintf("%s/metadata/%s", base, url.PathEscape(strings.TrimSpace(identifier)))
	var meta archiveOrgMetadata
	status, err := fetchArchiveOrgJSON(ctx, client, metaURL, &meta)
	if err != nil {
		if status == http.StatusNotFound {
			return nil, fmt.Errorf("%w: archive.org item %q", ErrSourceNotFound, identifier)
		}
		return nil, err
	}
	if strings.TrimSpace(meta.Metadata.Identifier) == "" && len(meta.Files) == 0 {
		return nil, fmt.Errorf("%w: archive.org item %q empty metadata", ErrSourceNotFound, identifier)
	}
	return &meta, nil
}

var (
	// Matches internetchonker / blamedrop IDs: forsen-20261031-150024 or forsen-20260125-150154-twitch-v-2679833234
	reChonkerTimestamp = regexp.MustCompile(`(\d{8})-(\d{6})`)
	// Matches Twitch VOD suffix: -twitch-v-2679833234
	reTwitchVSuffix = regexp.MustCompile(`(?i)twitch-v-(\d+)`)
	// Matches @forsenarchive 2022–2026 IDs: Jan10_2026_15_02_58, Oct25_2023_16_04_40
	reMonthDayTimestamp = regexp.MustCompile(`^([A-Z][a-z]{2})(\d{1,2})_(\d{4})_(\d{2})_(\d{2})_(\d{2})`)
	// Matches @forsenarchive 2019–2021 IDs: Games_and_shit-07-13-2021-17_02_20
	reDashMDYTimestamp = regexp.MustCompile(`-(\d{2})-(\d{2})-(\d{4})-(\d{2})_(\d{2})_(\d{2})`)
)

// parseArchiveOrgTimestamp extracts a precise UTC broadcast start timestamp from known
// Archive.org Forsen identifier naming conventions, falling back to metadata date fields.
func parseArchiveOrgTimestamp(identifier, dateStr, publicDateStr string) time.Time {
	id := strings.TrimSpace(identifier)

	if m := reChonkerTimestamp.FindStringSubmatch(id); len(m) == 3 {
		if t, err := time.Parse("20060102150405", m[1]+m[2]); err == nil {
			return t.UTC()
		}
	}
	if m := reMonthDayTimestamp.FindStringSubmatch(id); len(m) == 7 {
		raw := fmt.Sprintf("%s %s %s %s:%s:%s", m[1], m[2], m[3], m[4], m[5], m[6])
		if t, err := time.Parse("Jan 2 2006 15:04:05", raw); err == nil {
			return t.UTC()
		}
	}
	if m := reDashMDYTimestamp.FindStringSubmatch(id); len(m) == 7 {
		raw := fmt.Sprintf("%s-%s-%s %s:%s:%s", m[3], m[1], m[2], m[4], m[5], m[6])
		if t, err := time.Parse("2006-01-02 15:04:05", raw); err == nil {
			return t.UTC()
		}
	}

	for _, raw := range []string{strings.TrimSpace(dateStr), strings.TrimSpace(publicDateStr)} {
		if raw == "" {
			continue
		}
		for _, layout := range []string{
			time.RFC3339,
			"2006-01-02 15:04:05",
			"2006-01-02",
		} {
			if t, err := time.Parse(layout, raw); err == nil {
				return t.UTC()
			}
		}
	}
	return time.Time{}
}

func extractTwitchVODIDFromIdentifier(identifier string) string {
	if m := reTwitchVSuffix.FindStringSubmatch(identifier); len(m) == 2 {
		return m[1]
	}
	return ""
}

func isArchiveOrgRetryableStatus(err error) bool {
	var se *httpStatusError
	if errors.As(err, &se) {
		return se.StatusCode == http.StatusTooManyRequests || se.StatusCode >= 500
	}
	return false
}
