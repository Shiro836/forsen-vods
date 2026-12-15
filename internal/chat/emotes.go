package chat

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

const (
	DefaultSevenTVBaseURL        = "https://api.7tv.app"
	DefaultBTTVBaseURL           = "https://api.betterttv.net"
	DefaultBTTVCDNBaseURL        = "https://cdn.betterttv.net"
	DefaultFFZBaseURL            = "https://api.frankerfacez.com"
	DefaultTwitchEmoteCDNBaseURL = "https://static-cdn.jtvnw.net"

	defaultEmoteScale        = "2x"
	defaultMirrorConcurrency = 8
	maxEmoteAssetBytes       = 10 * 1024 * 1024 // 10 MiB safety limit per emote/badge image
	maxAPIResponseBytes      = 16 * 1024 * 1024 // 16 MiB safety limit per provider JSON response
	emoteDownloadTimeout     = 20 * time.Second
)

// emoteAssetDB abstracts the subset of *db.Store used by EmoteMirror.
type emoteAssetDB interface {
	GetEmoteAsset(ctx context.Context, provider, externalID, scale string) (*db.EmoteAsset, error)
	UpsertEmoteAsset(ctx context.Context, asset db.EmoteAsset) error
	ListExistingEmoteKeys(ctx context.Context, provider, scale string, externalIDs []string) (map[string]db.EmoteAsset, error)
}

// objectWriter abstracts the subset of *storage.Client used by the chat package.
type objectWriter interface {
	PutBytes(ctx context.Context, key string, data []byte, contentType, contentEncoding string) error
}

// helixBadgeClient abstracts the subset of *twitch.HelixClient used by EmoteMirror.
type helixBadgeClient interface {
	GetGlobalChatBadges(ctx context.Context) ([]twitch.BadgeSet, error)
	GetChannelChatBadges(ctx context.Context, broadcasterID string) ([]twitch.BadgeSet, error)
}

type assetCacheKey struct {
	provider   string
	externalID string
	scale      string
}

type inflightMirror struct {
	done  chan struct{}
	asset db.EmoteAsset
	err   error
}

// EmoteMirror snapshots 7TV, BetterTTV, FrankerFaceZ, and Twitch chat badges/emotes,
// deduplicates them against PostgreSQL emote_assets, and mirrors missing image binaries to MinIO.
type EmoteMirror struct {
	db         emoteAssetDB
	store      objectWriter
	helix      helixBadgeClient
	httpClient *http.Client
	logger     *slog.Logger

	concurrency int

	sevenTVBaseURL        string
	bttvBaseURL           string
	bttvCDNBaseURL        string
	ffzBaseURL            string
	twitchEmoteCDNBaseURL string

	cacheMu    sync.RWMutex
	cache      map[assetCacheKey]db.EmoteAsset
	inflightMu sync.Mutex
	inflight   map[string]*inflightMirror
}

// NewEmoteMirror constructs an EmoteMirror with production provider endpoints and safe defaults.
func NewEmoteMirror(
	database *db.Store,
	store *storage.Client,
	helix *twitch.HelixClient,
	httpClient *http.Client,
	logger *slog.Logger,
) *EmoteMirror {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: emoteDownloadTimeout}
	}
	if logger == nil {
		logger = slog.Default()
	}

	m := &EmoteMirror{
		httpClient:            httpClient,
		logger:                logger,
		concurrency:           defaultMirrorConcurrency,
		sevenTVBaseURL:        DefaultSevenTVBaseURL,
		bttvBaseURL:           DefaultBTTVBaseURL,
		bttvCDNBaseURL:        DefaultBTTVCDNBaseURL,
		ffzBaseURL:            DefaultFFZBaseURL,
		twitchEmoteCDNBaseURL: DefaultTwitchEmoteCDNBaseURL,
		cache:                 make(map[assetCacheKey]db.EmoteAsset),
		inflight:              make(map[string]*inflightMirror),
	}
	// Avoid Go typed-nil interface traps when callers omit optional deps in tests.
	if database != nil {
		m.db = database
	}
	if store != nil {
		m.store = store
	}
	if helix != nil {
		m.helix = helix
	}
	return m
}

// candidateAsset represents one badge or emote discovered from a provider API.
type candidateAsset struct {
	isBadge     bool
	provider    string
	externalID  string // emote ID or "{set_id}/{version_id}" for badges
	setID       string // badge only
	versionID   string // badge only
	code        string // emote text token (emote only)
	downloadURL string
	defaultExt  string
	width       int
	height      int
	animated    bool
	zeroWidth   bool
}

// SnapshotChannel concurrently fetches Twitch global/channel badges plus 7TV, BTTV, and FFZ
// global & channel emote sets, deduplicates against emote_assets, mirrors missing binaries
// to MinIO with bounded concurrency, and returns a Manifest populated with /media/assets/... URLs.
//
// Third-party API hiccups are logged at WARN level and tolerated gracefully so live capture
// never crashes if a single provider is temporarily unreachable.
func (m *EmoteMirror) SnapshotChannel(ctx context.Context, broadcasterID string) (*Manifest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	broadcasterID = strings.TrimSpace(broadcasterID)

	var (
		globalBadges  []candidateAsset
		channelBadges []candidateAsset
		sevenTVGlobal []candidateAsset
		sevenTVChan   []candidateAsset
		bttvGlobal    []candidateAsset
		bttvChan      []candidateAsset
		ffzGlobal     []candidateAsset
		ffzChan       []candidateAsset
	)

	var wg sync.WaitGroup
	fetch := func(name string, fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(); err != nil {
				if ctx.Err() != nil {
					return
				}
				m.logger.Warn("chat emote snapshot source failed",
					"source", name,
					"broadcaster_id", broadcasterID,
					"err", err,
				)
			}
		}()
	}

	if m.helix != nil {
		fetch("twitch_global_badges", func() error {
			sets, err := m.helix.GetGlobalChatBadges(ctx)
			if err != nil {
				return err
			}
			globalBadges = badgeSetsToCandidates(sets)
			return nil
		})
		if broadcasterID != "" {
			fetch("twitch_channel_badges", func() error {
				sets, err := m.helix.GetChannelChatBadges(ctx, broadcasterID)
				if err != nil {
					return err
				}
				channelBadges = badgeSetsToCandidates(sets)
				return nil
			})
		}
	}

	fetch("7tv_global", func() error {
		items, err := m.fetch7TVGlobal(ctx)
		if err != nil {
			return err
		}
		sevenTVGlobal = items
		return nil
	})
	if broadcasterID != "" {
		fetch("7tv_channel", func() error {
			items, err := m.fetch7TVChannel(ctx, broadcasterID)
			if err != nil {
				return err
			}
			sevenTVChan = items
			return nil
		})
	}

	fetch("bttv_global", func() error {
		items, err := m.fetchBTTVGlobal(ctx)
		if err != nil {
			return err
		}
		bttvGlobal = items
		return nil
	})
	if broadcasterID != "" {
		fetch("bttv_channel", func() error {
			items, err := m.fetchBTTVChannel(ctx, broadcasterID)
			if err != nil {
				return err
			}
			bttvChan = items
			return nil
		})
	}

	fetch("ffz_global", func() error {
		items, err := m.fetchFFZGlobal(ctx)
		if err != nil {
			return err
		}
		ffzGlobal = items
		return nil
	})
	if broadcasterID != "" {
		fetch("ffz_channel", func() error {
			items, err := m.fetchFFZChannel(ctx, broadcasterID)
			if err != nil {
				return err
			}
			ffzChan = items
			return nil
		})
	}

	wg.Wait()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Merge candidates in precedence order (global first, channel second so channel overrides).
	badgeByKey := make(map[string]candidateAsset, len(globalBadges)+len(channelBadges))
	for _, b := range globalBadges {
		badgeByKey[b.externalID] = b
	}
	for _, b := range channelBadges {
		badgeByKey[b.externalID] = b
	}

	emoteOrder := [][]candidateAsset{
		ffzGlobal,
		bttvGlobal,
		sevenTVGlobal,
		ffzChan,
		bttvChan,
		sevenTVChan,
	}
	emoteByCode := make(map[string]candidateAsset)
	for _, group := range emoteOrder {
		for _, e := range group {
			if e.code == "" || e.externalID == "" || e.downloadURL == "" {
				continue
			}
			emoteByCode[e.code] = e
		}
	}

	// Deduplicate all unique assets by (provider, externalID) for mirroring.
	uniqueAssets := make(map[assetCacheKey]candidateAsset, len(badgeByKey)+len(emoteByCode))
	for _, b := range badgeByKey {
		k := assetCacheKey{provider: b.provider, externalID: b.externalID, scale: defaultEmoteScale}
		uniqueAssets[k] = b
	}
	for _, e := range emoteByCode {
		k := assetCacheKey{provider: e.provider, externalID: e.externalID, scale: defaultEmoteScale}
		uniqueAssets[k] = e
	}

	resolved, err := m.ensureMirrored(ctx, uniqueAssets)
	if err != nil {
		return nil, err
	}

	manifest := NewManifest(DefaultBucketMS)
	for key, cand := range badgeByKey {
		ak := assetCacheKey{provider: cand.provider, externalID: cand.externalID, scale: defaultEmoteScale}
		asset, ok := resolved[ak]
		if !ok || asset.StorageKey == "" {
			continue
		}
		manifest.Badges[key] = MediaURL(asset.StorageKey)
	}

	for code, cand := range emoteByCode {
		ak := assetCacheKey{provider: cand.provider, externalID: cand.externalID, scale: defaultEmoteScale}
		asset, ok := resolved[ak]
		if !ok || asset.StorageKey == "" {
			continue
		}
		w, h := asset.Width, asset.Height
		if w == 0 {
			w = cand.width
		}
		if h == 0 {
			h = cand.height
		}
		manifest.Emotes[code] = ManifestEmote{
			Provider:  cand.provider,
			URL:       MediaURL(asset.StorageKey),
			Width:     w,
			Height:    h,
			ZeroWidth: cand.zeroWidth || asset.ZeroWidth,
		}
	}

	return manifest, nil
}

// MirrorTwitchEmote lazily mirrors a native Twitch emote (by emote ID) from Twitch's static CDN
// into MinIO at assets/emotes/twitch/{id}/2x.{ext} and records it in emote_assets.
// Returns the public /media/assets/... URL.
//
// In-memory caching, in-flight request coalescing, and PostgreSQL lookups guarantee zero
// duplicate downloads during heavy chat spam.
func (m *EmoteMirror) MirrorTwitchEmote(ctx context.Context, emoteID string) (string, error) {
	asset, err := m.mirrorTwitchEmoteAsset(ctx, emoteID)
	if err != nil {
		return "", err
	}
	return MediaURL(asset.StorageKey), nil
}

func (m *EmoteMirror) mirrorTwitchEmoteAsset(ctx context.Context, emoteID string) (db.EmoteAsset, error) {
	emoteID = strings.TrimSpace(emoteID)
	if emoteID == "" {
		return db.EmoteAsset{}, errors.New("chat: emoteID is required")
	}

	ck := assetCacheKey{
		provider:   db.ProviderTwitch,
		externalID: emoteID,
		scale:      defaultEmoteScale,
	}

	// Fast path: in-memory cache hit.
	if cached, ok := m.getCached(ck); ok {
		return cached, nil
	}

	// Coalesce concurrent requests for the same emote ID.
	m.inflightMu.Lock()
	if call, ok := m.inflight[emoteID]; ok {
		m.inflightMu.Unlock()
		select {
		case <-call.done:
			return call.asset, call.err
		case <-ctx.Done():
			return db.EmoteAsset{}, ctx.Err()
		}
	}
	call := &inflightMirror{done: make(chan struct{})}
	m.inflight[emoteID] = call
	m.inflightMu.Unlock()

	asset, err := m.doMirrorTwitchEmote(ctx, emoteID, ck)

	call.asset = asset
	call.err = err
	close(call.done)

	m.inflightMu.Lock()
	delete(m.inflight, emoteID)
	m.inflightMu.Unlock()

	return asset, err
}

func (m *EmoteMirror) doMirrorTwitchEmote(ctx context.Context, emoteID string, ck assetCacheKey) (db.EmoteAsset, error) {
	// Re-check cache after acquiring singleflight leadership.
	if cached, ok := m.getCached(ck); ok {
		return cached, nil
	}

	// Check PostgreSQL emote_assets before downloading.
	if m.db != nil {
		existing, err := m.db.GetEmoteAsset(ctx, db.ProviderTwitch, emoteID, defaultEmoteScale)
		if err == nil && existing != nil {
			m.putCached(ck, *existing)
			return *existing, nil
		}
		if err != nil && !errors.Is(err, db.ErrNotFound) {
			m.logger.Warn("chat: lookup twitch emote in db failed, falling back to mirror",
				"emote_id", emoteID,
				"err", err,
			)
		}
	}

	downloadURL := fmt.Sprintf("%s/emoticons/v2/%s/default/dark/2.0",
		strings.TrimRight(m.twitchEmoteCDNBaseURL, "/"),
		url.PathEscape(emoteID),
	)

	cand := candidateAsset{
		provider:    db.ProviderTwitch,
		externalID:  emoteID,
		downloadURL: downloadURL,
		defaultExt:  "webp",
	}

	asset, err := m.downloadAndStoreAsset(ctx, cand)
	if err != nil {
		return db.EmoteAsset{}, err
	}
	m.putCached(ck, asset)
	return asset, nil
}

func (m *EmoteMirror) ensureMirrored(ctx context.Context, candidates map[assetCacheKey]candidateAsset) (map[assetCacheKey]db.EmoteAsset, error) {
	resolved := make(map[assetCacheKey]db.EmoteAsset, len(candidates))
	byProvider := make(map[string][]candidateAsset)

	// 1. Satisfy from in-memory cache first.
	for k, cand := range candidates {
		if cached, ok := m.getCached(k); ok {
			resolved[k] = cached
			continue
		}
		byProvider[cand.provider] = append(byProvider[cand.provider], cand)
	}

	// 2. Batch query PostgreSQL emote_assets per provider for remaining items.
	var toDownload []candidateAsset
	for provider, list := range byProvider {
		var existing map[string]db.EmoteAsset
		if m.db != nil && len(list) > 0 {
			ids := make([]string, len(list))
			for i, c := range list {
				ids[i] = c.externalID
			}
			var err error
			existing, err = m.db.ListExistingEmoteKeys(ctx, provider, defaultEmoteScale, ids)
			if err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				m.logger.Warn("chat: batch lookup emote_assets failed",
					"provider", provider,
					"count", len(ids),
					"err", err,
				)
			}
		}

		for _, cand := range list {
			k := assetCacheKey{provider: cand.provider, externalID: cand.externalID, scale: defaultEmoteScale}
			if asset, ok := existing[cand.externalID]; ok {
				m.putCached(k, asset)
				resolved[k] = asset
				continue
			}
			toDownload = append(toDownload, cand)
		}
	}

	if len(toDownload) == 0 {
		return resolved, nil
	}

	// 3. Download and mirror missing assets with bounded concurrency.
	workers := m.concurrency
	if workers < 1 {
		workers = defaultMirrorConcurrency
	}
	if workers > len(toDownload) {
		workers = len(toDownload)
	}

	jobs := make(chan candidateAsset, len(toDownload))
	for _, cand := range toDownload {
		jobs <- cand
	}
	close(jobs)

	var (
		resMu sync.Mutex
		wg    sync.WaitGroup
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for cand := range jobs {
				if ctx.Err() != nil {
					return
				}
				asset, err := m.downloadAndStoreAsset(ctx, cand)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					m.logger.Warn("chat: mirror emote/badge asset failed",
						"provider", cand.provider,
						"external_id", cand.externalID,
						"url", cand.downloadURL,
						"err", err,
					)
					continue
				}
				k := assetCacheKey{provider: cand.provider, externalID: cand.externalID, scale: defaultEmoteScale}
				m.putCached(k, asset)
				resMu.Lock()
				resolved[k] = asset
				resMu.Unlock()
			}
		}()
	}
	wg.Wait()

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return resolved, nil
}

func (m *EmoteMirror) downloadAndStoreAsset(ctx context.Context, cand candidateAsset) (db.EmoteAsset, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cand.downloadURL, nil)
	if err != nil {
		return db.EmoteAsset{}, fmt.Errorf("chat: build download request for %s/%s: %w", cand.provider, cand.externalID, err)
	}

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return db.EmoteAsset{}, fmt.Errorf("chat: download %s/%s: %w", cand.provider, cand.externalID, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return db.EmoteAsset{}, fmt.Errorf("chat: download %s/%s: unexpected status %d", cand.provider, cand.externalID, resp.StatusCode)
	}

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxEmoteAssetBytes+1))
	if err != nil {
		return db.EmoteAsset{}, fmt.Errorf("chat: read body for %s/%s: %w", cand.provider, cand.externalID, err)
	}
	if len(data) == 0 {
		return db.EmoteAsset{}, fmt.Errorf("chat: empty image body for %s/%s", cand.provider, cand.externalID)
	}
	if len(data) > maxEmoteAssetBytes {
		return db.EmoteAsset{}, fmt.Errorf("chat: image body exceeds %d bytes for %s/%s", maxEmoteAssetBytes, cand.provider, cand.externalID)
	}

	contentType, ext := detectImageTypeAndExt(resp.Header.Get("Content-Type"), data, cand.defaultExt)
	var storageKey string
	if cand.isBadge {
		storageKey = BadgeStorageKey(cand.setID, cand.versionID, defaultEmoteScale, ext)
	} else {
		storageKey = EmoteStorageKey(cand.provider, cand.externalID, defaultEmoteScale, ext)
	}

	if m.store != nil {
		if err := m.store.PutBytes(ctx, storageKey, data, contentType, ""); err != nil {
			return db.EmoteAsset{}, fmt.Errorf("chat: upload %s: %w", storageKey, err)
		}
	}

	w, h := cand.width, cand.height
	if w == 0 || h == 0 {
		dw, dh := detectImageDimensions(data, contentType)
		if w == 0 {
			w = dw
		}
		if h == 0 {
			h = dh
		}
	}

	animated := cand.animated || contentType == "image/gif"
	asset := db.EmoteAsset{
		Provider:    cand.provider,
		ExternalID:  cand.externalID,
		Scale:       defaultEmoteScale,
		StorageKey:  storageKey,
		Width:       w,
		Height:      h,
		Animated:    animated,
		ZeroWidth:   cand.zeroWidth,
		ContentType: contentType,
	}

	if m.db != nil {
		if err := m.db.UpsertEmoteAsset(ctx, asset); err != nil {
			return db.EmoteAsset{}, fmt.Errorf("chat: record emote_asset %s/%s: %w", cand.provider, cand.externalID, err)
		}
	}
	return asset, nil
}

func (m *EmoteMirror) getCached(k assetCacheKey) (db.EmoteAsset, bool) {
	m.cacheMu.RLock()
	a, ok := m.cache[k]
	m.cacheMu.RUnlock()
	return a, ok
}

func (m *EmoteMirror) putCached(k assetCacheKey, a db.EmoteAsset) {
	m.cacheMu.Lock()
	m.cache[k] = a
	m.cacheMu.Unlock()
}

func (m *EmoteMirror) fetchJSON(ctx context.Context, rawURL string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return fmt.Errorf("build request %s: %w", rawURL, err)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("get %s: %w", rawURL, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNotFound {
		return nil // Channel has no emote set on this third-party provider.
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("get %s: status %d", rawURL, resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxAPIResponseBytes))
	if err != nil {
		return fmt.Errorf("read %s: %w", rawURL, err)
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("decode %s: %w", rawURL, err)
	}
	return nil
}

// --- Twitch Badges ---

func badgeSetsToCandidates(sets []twitch.BadgeSet) []candidateAsset {
	out := make([]candidateAsset, 0, len(sets)*2)
	for _, set := range sets {
		setID := strings.TrimSpace(set.SetID)
		if setID == "" {
			continue
		}
		for _, v := range set.Versions {
			verID := strings.TrimSpace(v.ID)
			if verID == "" {
				continue
			}
			imgURL := firstNonEmpty(v.ImageURL2x, v.ImageURL4x, v.ImageURL1x)
			if imgURL == "" {
				continue
			}
			out = append(out, candidateAsset{
				isBadge:     true,
				provider:    db.ProviderTwitchBadge,
				externalID:  setID + "/" + verID,
				setID:       setID,
				versionID:   verID,
				downloadURL: normalizeURL(imgURL),
				defaultExt:  "png",
			})
		}
	}
	return out
}

// --- 7TV v3 ---

type sevenTVFile struct {
	Name   string `json:"name"`
	Width  int    `json:"width"`
	Height int    `json:"height"`
	Format string `json:"format"`
}

type sevenTVHost struct {
	URL   string        `json:"url"`
	Files []sevenTVFile `json:"files"`
}

type sevenTVEmoteData struct {
	ID       string      `json:"id"`
	Name     string      `json:"name"`
	Flags    int         `json:"flags"`
	Animated bool        `json:"animated"`
	Host     sevenTVHost `json:"host"`
}

type sevenTVActiveEmote struct {
	ID    string            `json:"id"`
	Name  string            `json:"name"`
	Flags int               `json:"flags"`
	Data  *sevenTVEmoteData `json:"data"`
}

type sevenTVEmoteSet struct {
	ID     string               `json:"id"`
	Name   string               `json:"name"`
	Emotes []sevenTVActiveEmote `json:"emotes"`
}

type sevenTVUserResponse struct {
	EmoteSet *sevenTVEmoteSet `json:"emote_set"`
}

func (m *EmoteMirror) fetch7TVChannel(ctx context.Context, broadcasterID string) ([]candidateAsset, error) {
	u := fmt.Sprintf("%s/v3/users/twitch/%s", strings.TrimRight(m.sevenTVBaseURL, "/"), url.PathEscape(broadcasterID))
	var resp sevenTVUserResponse
	if err := m.fetchJSON(ctx, u, &resp); err != nil {
		return nil, err
	}
	if resp.EmoteSet == nil {
		return nil, nil
	}
	return parse7TVEmotes(resp.EmoteSet.Emotes), nil
}

func (m *EmoteMirror) fetch7TVGlobal(ctx context.Context) ([]candidateAsset, error) {
	u := fmt.Sprintf("%s/v3/emote-sets/global", strings.TrimRight(m.sevenTVBaseURL, "/"))
	var resp sevenTVEmoteSet
	if err := m.fetchJSON(ctx, u, &resp); err != nil {
		return nil, err
	}
	return parse7TVEmotes(resp.Emotes), nil
}

func parse7TVEmotes(emotes []sevenTVActiveEmote) []candidateAsset {
	out := make([]candidateAsset, 0, len(emotes))
	for _, e := range emotes {
		if e.Data == nil {
			continue
		}
		id := firstNonEmpty(e.ID, e.Data.ID)
		name := firstNonEmpty(e.Name, e.Data.Name)
		hostURL := normalizeURL(e.Data.Host.URL)
		if id == "" || name == "" || hostURL == "" {
			continue
		}

		chosen, ok := pick7TVFile(e.Data.Host.Files)
		if !ok {
			continue
		}

		ext := strings.TrimPrefix(strings.ToLower(path.Ext(chosen.Name)), ".")
		if ext == "" {
			ext = strings.ToLower(chosen.Format)
		}
		if ext == "" {
			ext = "webp"
		}

		// ActiveEmote flag bit 0 (1) marks zero-width overlay emotes; EmoteModel flag bit 8 (256) also marks zero-width.
		zeroWidth := (e.Flags&1) == 1 || (e.Data.Flags&256) == 256

		out = append(out, candidateAsset{
			provider:    db.Provider7TV,
			externalID:  id,
			code:        name,
			downloadURL: strings.TrimRight(hostURL, "/") + "/" + strings.TrimLeft(chosen.Name, "/"),
			defaultExt:  ext,
			width:       chosen.Width,
			height:      chosen.Height,
			animated:    e.Data.Animated,
			zeroWidth:   zeroWidth,
		})
	}
	return out
}

func pick7TVFile(files []sevenTVFile) (sevenTVFile, bool) {
	if len(files) == 0 {
		return sevenTVFile{}, false
	}
	// Exact preferred match: 2x.webp
	for _, f := range files {
		if strings.EqualFold(f.Name, "2x.webp") {
			return f, true
		}
	}
	// Best available 2x file (webp > gif > png > avif > any other 2x).
	bestScore := -1
	var best sevenTVFile
	for _, f := range files {
		lower := strings.ToLower(f.Name)
		if !strings.HasPrefix(lower, "2x.") {
			continue
		}
		score := 1
		switch {
		case strings.HasSuffix(lower, ".webp"):
			score = 5
		case strings.HasSuffix(lower, ".gif"):
			score = 4
		case strings.HasSuffix(lower, ".png"):
			score = 3
		case strings.HasSuffix(lower, ".avif"):
			score = 2
		}
		if score > bestScore {
			bestScore = score
			best = f
		}
	}
	if bestScore >= 0 {
		return best, true
	}
	// Fallback: 1x.webp or first available file.
	for _, f := range files {
		if strings.EqualFold(f.Name, "1x.webp") {
			return f, true
		}
	}
	return files[0], true
}

// --- BetterTTV v3 ---

type bttvEmote struct {
	ID        string `json:"id"`
	Code      string `json:"code"`
	ImageType string `json:"imageType"`
	Animated  bool   `json:"animated"`
	Width     int    `json:"width"`
	Height    int    `json:"height"`
}

type bttvUserResponse struct {
	ChannelEmotes []bttvEmote `json:"channelEmotes"`
	SharedEmotes  []bttvEmote `json:"sharedEmotes"`
}

func (m *EmoteMirror) fetchBTTVChannel(ctx context.Context, broadcasterID string) ([]candidateAsset, error) {
	u := fmt.Sprintf("%s/3/cached/users/twitch/%s", strings.TrimRight(m.bttvBaseURL, "/"), url.PathEscape(broadcasterID))
	var resp bttvUserResponse
	if err := m.fetchJSON(ctx, u, &resp); err != nil {
		return nil, err
	}
	combined := make([]bttvEmote, 0, len(resp.ChannelEmotes)+len(resp.SharedEmotes))
	combined = append(combined, resp.ChannelEmotes...)
	combined = append(combined, resp.SharedEmotes...)
	return m.parseBTTVEmotes(combined), nil
}

func (m *EmoteMirror) fetchBTTVGlobal(ctx context.Context) ([]candidateAsset, error) {
	u := fmt.Sprintf("%s/3/cached/emotes/global", strings.TrimRight(m.bttvBaseURL, "/"))
	var resp []bttvEmote
	if err := m.fetchJSON(ctx, u, &resp); err != nil {
		return nil, err
	}
	return m.parseBTTVEmotes(resp), nil
}

func (m *EmoteMirror) parseBTTVEmotes(emotes []bttvEmote) []candidateAsset {
	cdnBase := strings.TrimRight(m.bttvCDNBaseURL, "/")
	out := make([]candidateAsset, 0, len(emotes))
	for _, e := range emotes {
		if e.ID == "" || e.Code == "" {
			continue
		}
		ext := strings.ToLower(strings.TrimSpace(e.ImageType))
		if ext == "" {
			if e.Animated {
				ext = "gif"
			} else {
				ext = "png"
			}
		}
		out = append(out, candidateAsset{
			provider:    db.ProviderBTTV,
			externalID:  e.ID,
			code:        e.Code,
			downloadURL: fmt.Sprintf("%s/emote/%s/2x", cdnBase, url.PathEscape(e.ID)),
			defaultExt:  ext,
			width:       e.Width,
			height:      e.Height,
			animated:    e.Animated || ext == "gif",
		})
	}
	return out
}

// --- FrankerFaceZ v1 ---

type ffzEmoticon struct {
	ID       int               `json:"id"`
	Name     string            `json:"name"`
	Height   int               `json:"height"`
	Width    int               `json:"width"`
	URLs     map[string]string `json:"urls"`
	Animated json.RawMessage   `json:"animated"`
}

type ffzSet struct {
	ID        int           `json:"id"`
	Emoticons []ffzEmoticon `json:"emoticons"`
}

type ffzRoomResponse struct {
	Room struct {
		Set int `json:"set"`
	} `json:"room"`
	Sets map[string]ffzSet `json:"sets"`
}

type ffzGlobalResponse struct {
	DefaultSets []int             `json:"default_sets"`
	Sets        map[string]ffzSet `json:"sets"`
}

func (m *EmoteMirror) fetchFFZChannel(ctx context.Context, broadcasterID string) ([]candidateAsset, error) {
	u := fmt.Sprintf("%s/v1/room/id/%s", strings.TrimRight(m.ffzBaseURL, "/"), url.PathEscape(broadcasterID))
	var resp ffzRoomResponse
	if err := m.fetchJSON(ctx, u, &resp); err != nil {
		return nil, err
	}
	var setIDs []string
	if resp.Room.Set != 0 {
		setIDs = []string{strconv.Itoa(resp.Room.Set)}
	}
	return parseFFZSets(resp.Sets, setIDs), nil
}

func (m *EmoteMirror) fetchFFZGlobal(ctx context.Context) ([]candidateAsset, error) {
	u := fmt.Sprintf("%s/v1/set/global", strings.TrimRight(m.ffzBaseURL, "/"))
	var resp ffzGlobalResponse
	if err := m.fetchJSON(ctx, u, &resp); err != nil {
		return nil, err
	}
	setIDs := make([]string, 0, len(resp.DefaultSets))
	for _, id := range resp.DefaultSets {
		setIDs = append(setIDs, strconv.Itoa(id))
	}
	return parseFFZSets(resp.Sets, setIDs), nil
}

func parseFFZSets(sets map[string]ffzSet, preferredSetIDs []string) []candidateAsset {
	if len(sets) == 0 {
		return nil
	}

	keys := preferredSetIDs
	if len(keys) == 0 {
		keys = make([]string, 0, len(sets))
		for k := range sets {
			keys = append(keys, k)
		}
		sort.Strings(keys)
	}

	var out []candidateAsset
	for _, k := range keys {
		set, ok := sets[k]
		if !ok {
			continue
		}
		for _, em := range set.Emoticons {
			if em.ID == 0 || em.Name == "" {
				continue
			}
			imgURL, scaleMult, animated := pickFFZURL(em)
			if imgURL == "" {
				continue
			}
			defaultExt := "png"
			if animated {
				defaultExt = "webp"
			}
			out = append(out, candidateAsset{
				provider:    db.ProviderFFZ,
				externalID:  strconv.Itoa(em.ID),
				code:        em.Name,
				downloadURL: normalizeURL(imgURL),
				defaultExt:  defaultExt,
				width:       em.Width * scaleMult,
				height:      em.Height * scaleMult,
				animated:    animated,
			})
		}
	}
	return out
}

func pickFFZURL(em ffzEmoticon) (rawURL string, scaleMult int, animated bool) {
	// FFZ v1 represents `animated` either as a map[string]string of animated URLs, a bool, or null.
	if len(em.Animated) > 0 && string(em.Animated) != "null" {
		var animURLs map[string]string
		if json.Unmarshal(em.Animated, &animURLs) == nil && len(animURLs) > 0 {
			for _, scale := range []string{"2", "1", "4"} {
				if u := strings.TrimSpace(animURLs[scale]); u != "" {
					mult, _ := strconv.Atoi(scale)
					if mult <= 0 {
						mult = 1
					}
					return u, mult, true
				}
			}
		} else {
			var isAnim bool
			if json.Unmarshal(em.Animated, &isAnim) == nil {
				animated = isAnim
			}
		}
	}

	for _, scale := range []string{"2", "1", "4"} {
		if u := strings.TrimSpace(em.URLs[scale]); u != "" {
			mult, _ := strconv.Atoi(scale)
			if mult <= 0 {
				mult = 1
			}
			return u, mult, animated
		}
	}
	return "", 1, animated
}

// --- Image & URL helpers ---

func normalizeURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "//") {
		return "https:" + raw
	}
	return raw
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func detectImageTypeAndExt(headerCT string, data []byte, defaultExt string) (contentType, ext string) {
	ct := ""
	if headerCT != "" {
		if parsed, _, err := mime.ParseMediaType(headerCT); err == nil {
			ct = strings.ToLower(parsed)
		}
	}
	if ct == "" || ct == "application/octet-stream" {
		ct = strings.ToLower(http.DetectContentType(data))
	}
	// http.DetectContentType does not recognize AVIF; check ISO BMFF ftyp box.
	if ct == "application/octet-stream" && len(data) >= 12 && string(data[4:8]) == "ftyp" {
		brand := string(data[8:12])
		if brand == "avif" || brand == "avis" {
			ct = "image/avif"
		}
	}

	switch ct {
	case "image/webp":
		return "image/webp", "webp"
	case "image/png":
		return "image/png", "png"
	case "image/gif":
		return "image/gif", "gif"
	case "image/avif":
		return "image/avif", "avif"
	case "image/jpeg", "image/jpg":
		return "image/jpeg", "jpg"
	}

	ext = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(defaultExt), "."))
	switch ext {
	case "webp":
		return "image/webp", "webp"
	case "gif":
		return "image/gif", "gif"
	case "avif":
		return "image/avif", "avif"
	case "jpg", "jpeg":
		return "image/jpeg", "jpg"
	default:
		return "image/png", "png"
	}
}

func detectImageDimensions(data []byte, contentType string) (int, int) {
	if contentType == "image/webp" {
		return parseWebPDimensions(data)
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return 0, 0
	}
	return cfg.Width, cfg.Height
}

// parseWebPDimensions extracts width & height from VP8, VP8L, or VP8X WebP headers.
func parseWebPDimensions(data []byte) (int, int) {
	if len(data) < 30 || string(data[0:4]) != "RIFF" || string(data[8:12]) != "WEBP" {
		return 0, 0
	}
	chunk := string(data[12:16])
	switch chunk {
	case "VP8X":
		// Canvas width/height are stored as 24-bit little-endian minus 1 at offsets 24..29.
		w := (int(data[24]) | int(data[25])<<8 | int(data[26])<<16) + 1
		h := (int(data[27]) | int(data[28])<<8 | int(data[29])<<16) + 1
		return w, h
	case "VP8 ":
		if len(data) < 30 || data[23] != 0x9d || data[24] != 0x01 || data[25] != 0x2a {
			return 0, 0
		}
		w := int(binary.LittleEndian.Uint16(data[26:28]) & 0x3fff)
		h := int(binary.LittleEndian.Uint16(data[28:30]) & 0x3fff)
		return w, h
	case "VP8L":
		if len(data) < 25 || data[20] != 0x2f {
			return 0, 0
		}
		b := binary.LittleEndian.Uint32(data[21:25])
		w := int(b&0x3fff) + 1
		h := int((b>>14)&0x3fff) + 1
		return w, h
	default:
		return 0, 0
	}
}
