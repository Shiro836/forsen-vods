package chat

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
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

// EmoteAssetDB abstracts the subset of *db.Store used by EmoteMirror.
type EmoteAssetDB interface {
	GetEmoteAsset(ctx context.Context, provider, externalID, scale string) (*db.EmoteAsset, error)
	UpsertEmoteAsset(ctx context.Context, asset db.EmoteAsset) error
	ListExistingEmoteKeys(ctx context.Context, provider, scale string, externalIDs []string) (map[string]db.EmoteAsset, error)
}

// ObjectWriter abstracts the subset of *storage.Client used by the chat package.
type ObjectWriter interface {
	PutBytes(ctx context.Context, key string, data []byte, contentType, contentEncoding string) error
}

// HelixBadgeClient abstracts the subset of *twitch.HelixClient used by EmoteMirror.
type HelixBadgeClient interface {
	GetGlobalChatBadges(ctx context.Context) ([]twitch.BadgeSet, error)
	GetChannelChatBadges(ctx context.Context, broadcasterID string) ([]twitch.BadgeSet, error)
}

type emoteAssetDB = EmoteAssetDB
type objectWriter = ObjectWriter
type helixBadgeClient = HelixBadgeClient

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
	database EmoteAssetDB,
	store ObjectWriter,
	helix HelixBadgeClient,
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
					metrics.EmotesMirroredTotal.WithLabelValues(cand.provider, "error").Inc()
					m.logger.Warn("chat: mirror emote/badge asset failed",
						"provider", cand.provider,
						"external_id", cand.externalID,
						"url", cand.downloadURL,
						"err", err,
					)
					continue
				}
				metrics.EmotesMirroredTotal.WithLabelValues(cand.provider, "ok").Inc()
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

// mirrorTwitchEmotesMap mirrors all observed native Twitch emote IDs concurrently
// and records any missing codes into manifest.Emotes.
func mirrorTwitchEmotesMap(
	ctx context.Context,
	mirror *EmoteMirror,
	seen map[string]string,
	manifest *Manifest,
	logger *slog.Logger,
) {
	if mirror == nil || len(seen) == 0 {
		return
	}
	if logger == nil {
		logger = slog.Default()
	}

	refs := make([]twitchEmoteRef, 0, len(seen))
	for id, code := range seen {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if manifest != nil && code != "" {
			if existing, exists := manifest.Emotes[code]; exists && existing.Provider == db.ProviderTwitch {
				continue
			}
		}
		refs = append(refs, twitchEmoteRef{id: id, code: code})
	}
	if len(refs) == 0 {
		return
	}

	workers := vodEmoteMirrorWorkers
	if workers > len(refs) {
		workers = len(refs)
	}
	jobs := make(chan twitchEmoteRef, len(refs))
	for _, ref := range refs {
		jobs <- ref
	}
	close(jobs)

	var (
		mu sync.Mutex
		wg sync.WaitGroup
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ref := range jobs {
				if ctx.Err() != nil {
					return
				}
				asset, err := mirror.mirrorTwitchEmoteAsset(ctx, ref.id)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					logger.Warn("chat: twitch emote mirror failed",
						"emote_id", ref.id,
						"code", ref.code,
						"err", err,
					)
					continue
				}
				if manifest == nil || ref.code == "" {
					continue
				}
				mu.Lock()
				if _, exists := manifest.Emotes[ref.code]; !exists {
					manifest.Emotes[ref.code] = ManifestEmote{
						Provider:  db.ProviderTwitch,
						URL:       MediaURL(asset.StorageKey),
						Width:     asset.Width,
						Height:    asset.Height,
						ZeroWidth: false,
					}
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
}
