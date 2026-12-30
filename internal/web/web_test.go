package web

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/cutter"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

// --- In-memory test doubles ---

type fakeDB struct {
	mu            sync.Mutex
	pingErr       error
	pingCalls     int
	roleCalls     int
	archives      map[uuid.UUID]*db.Archive
	chapters          map[uuid.UUID][]db.ArchiveChapter
	viewerSamples     map[uuid.UUID][]db.ViewerSample
	games             []db.GameOption
	recentGames       []db.RecentGameOption
	lastArchiveFilter db.ArchiveFilter
	clips         map[uuid.UUID]*db.Clip
	links          map[uuid.UUID]*db.ArchiveLink
	linkOrder      []uuid.UUID
	linkChannels   []db.LinkChannelOption
	lastLinkFilter db.LinkFilter
	retriedIDs    []uuid.UUID
	users             map[string]*db.User
	lastSeenTouches   map[string]int
	siteCounters      map[string]int64
	permissions       map[string]map[string]*db.PermissionEntry
	vodCatalogRes     *db.VODCatalogListResult
	lastCatalogFilter db.VODCatalogFilter
	linkSignalsStats  *db.LinkSignalsStats
}

func (f *fakeDB) Ping(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pingCalls++
	return f.pingErr
}

func (f *fakeDB) ListArchives(_ context.Context, filter db.ArchiveFilter) (*db.ArchiveListResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastArchiveFilter = filter
	q := strings.ToLower(strings.TrimSpace(filter.Query))
	items := make([]db.ArchiveSummary, 0, len(f.archives))
	for _, a := range f.archives {
		if filter.Status != "" {
			if a.Status != filter.Status {
				continue
			}
		} else if a.Status == db.StatusImporting || (!filter.IncludeFailed && a.Status == db.StatusFailed) {
			continue
		}
		if filter.Codec != "" && a.ActiveCodec != filter.Codec {
			continue
		}
		if q != "" && !strings.Contains(strings.ToLower(a.Title), q) {
			continue
		}
		chs := f.chapters[a.ID]
		gameNames := make([]string, 0, len(chs))
		matchedGame := filter.Game == ""
		for _, ch := range chs {
			if ch.GameName != "" {
				gameNames = append(gameNames, ch.GameName)
				if filter.Game != "" && strings.EqualFold(ch.GameName, filter.Game) {
					matchedGame = true
				}
			}
		}
		if !matchedGame {
			continue
		}
		linkCount := 0
		for _, l := range f.links {
			if l.ArchiveID == a.ID {
				linkCount++
			}
		}
		items = append(items, db.ArchiveSummary{
			Archive:   *a,
			Chapters:  chs,
			GameNames: gameNames,
			LinkCount: linkCount,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		if !items[i].StartedAt.Equal(items[j].StartedAt) {
			return items[i].StartedAt.After(items[j].StartedAt)
		}
		return items[i].ID.String() > items[j].ID.String()
	})
	perPage := filter.PerPage
	if perPage <= 0 {
		perPage = 24
	}
	totalCount := len(items)
	if len(items) > perPage {
		items = items[:perPage]
	}
	totalPages := max(1, (totalCount+perPage-1)/perPage)
	return &db.ArchiveListResult{
		Items:      items,
		TotalCount: totalCount,
		Page:       max(1, filter.Page),
		PerPage:    perPage,
		TotalPages: totalPages,
	}, nil
}

func (f *fakeDB) ListRecentGames(_ context.Context, limit int) ([]db.RecentGameOption, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.recentGames) > 0 {
		if limit > 0 && len(f.recentGames) > limit {
			return append([]db.RecentGameOption(nil), f.recentGames[:limit]...), nil
		}
		return append([]db.RecentGameOption(nil), f.recentGames...), nil
	}
	byGame := make(map[string]*db.RecentGameOption)
	seen := make(map[string]map[uuid.UUID]struct{})
	for id, a := range f.archives {
		for _, ch := range f.chapters[id] {
			if ch.GameName == "" || strings.EqualFold(ch.GameName, "Just Chatting") {
				continue
			}
			key := strings.ToLower(ch.GameName)
			opt, ok := byGame[key]
			if !ok {
				opt = &db.RecentGameOption{
					GameID:       ch.GameID,
					GameName:     ch.GameName,
					BoxArtURL:    ch.BoxArtURL,
					LastPlayedAt: a.StartedAt,
				}
				byGame[key] = opt
				seen[key] = make(map[uuid.UUID]struct{})
			}
			if a.StartedAt.After(opt.LastPlayedAt) {
				opt.LastPlayedAt = a.StartedAt
			}
			if opt.BoxArtURL == "" && ch.BoxArtURL != "" {
				opt.BoxArtURL = ch.BoxArtURL
			}
			seen[key][id] = struct{}{}
			opt.ArchiveCount = len(seen[key])
		}
	}
	out := make([]db.RecentGameOption, 0, len(byGame))
	for _, opt := range byGame {
		out = append(out, *opt)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].LastPlayedAt.Equal(out[j].LastPlayedAt) {
			return out[i].LastPlayedAt.After(out[j].LastPlayedAt)
		}
		return out[i].ArchiveCount > out[j].ArchiveCount
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (f *fakeDB) ListDistinctGames(_ context.Context, query string, limit int) ([]db.GameOption, error) {
	q := strings.ToLower(strings.TrimSpace(query))
	out := make([]db.GameOption, 0, len(f.games))
	for _, g := range f.games {
		if q != "" && !strings.Contains(strings.ToLower(g.GameName), q) {
			continue
		}
		out = append(out, g)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (f *fakeDB) GetGameBoxArtURL(_ context.Context, gameName string) (string, error) {
	for _, g := range f.games {
		if strings.EqualFold(g.GameName, strings.TrimSpace(gameName)) {
			return g.BoxArtURL, nil
		}
	}
	return "", nil
}

func (f *fakeDB) GetArchiveByID(_ context.Context, id uuid.UUID) (*db.Archive, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.archives[id]
	if !ok {
		return nil, db.ErrNotFound
	}
	cp := *a
	return &cp, nil
}

func (f *fakeDB) GetAdjacentArchives(_ context.Context, id uuid.UUID, startedAt time.Time) (*db.AdjacentArchive, *db.AdjacentArchive, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var prev, next *db.AdjacentArchive
	for _, a := range f.archives {
		if a.ID == id || a.Status == db.StatusFailed {
			continue
		}
		isBefore := a.StartedAt.Before(startedAt) || (a.StartedAt.Equal(startedAt) && a.ID.String() < id.String())
		if isBefore {
			if prev == nil || a.StartedAt.After(prev.StartedAt) || (a.StartedAt.Equal(prev.StartedAt) && a.ID.String() > prev.ID.String()) {
				prev = &db.AdjacentArchive{ID: a.ID, Title: a.Title, StartedAt: a.StartedAt}
			}
		} else {
			if next == nil || a.StartedAt.Before(next.StartedAt) || (a.StartedAt.Equal(next.StartedAt) && a.ID.String() < next.ID.String()) {
				next = &db.AdjacentArchive{ID: a.ID, Title: a.Title, StartedAt: a.StartedAt}
			}
		}
	}
	return prev, next, nil
}

func (f *fakeDB) UpdateArchiveTitle(_ context.Context, id uuid.UUID, title string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.archives[id]
	if !ok {
		return db.ErrNotFound
	}
	a.Title = strings.TrimSpace(title)
	return nil
}

func (f *fakeDB) DeleteArchive(_ context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.archives[id]; !ok {
		return db.ErrNotFound
	}
	delete(f.archives, id)
	return nil
}

func (f *fakeDB) ListChapters(_ context.Context, archiveID uuid.UUID) ([]db.ArchiveChapter, error) {
	return f.chapters[archiveID], nil
}

func (f *fakeDB) ListViewerSamples(_ context.Context, archiveID uuid.UUID) ([]db.ViewerSample, error) {
	return f.viewerSamples[archiveID], nil
}

func (f *fakeDB) GetViewerSampleStats(_ context.Context, archiveID uuid.UUID) (int, int, error) {
	peak, avg := computeViewerStats(f.viewerSamples[archiveID])
	return peak, avg, nil
}

func (f *fakeDB) ListRecentClips(_ context.Context, limit int) ([]db.ClipWithArchive, error) {
	out := make([]db.ClipWithArchive, 0, len(f.clips))
	for _, c := range f.clips {
		var title string
		if arch, ok := f.archives[c.ArchiveID]; ok {
			title = arch.Title
		}
		out = append(out, db.ClipWithArchive{
			Clip:         *c,
			ArchiveTitle: title,
		})
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (f *fakeDB) ListClipsByArchive(_ context.Context, archiveID uuid.UUID, limit int) ([]db.Clip, error) {
	var out []db.Clip
	for _, c := range f.clips {
		if c.ArchiveID == archiveID {
			out = append(out, *c)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (f *fakeDB) GetClip(_ context.Context, id uuid.UUID) (*db.Clip, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.clips[id]
	if !ok {
		return nil, db.ErrNotFound
	}
	cp := *c
	return &cp, nil
}

func (f *fakeDB) CountActiveClipsByUser(_ context.Context, createdBy string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.clips {
		if strings.EqualFold(c.CreatedBy, createdBy) && (c.Status == db.ClipQueued || c.Status == db.ClipRunning) {
			n++
		}
	}
	return n, nil
}

func (f *fakeDB) DeleteClip(_ context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.clips, id)
	return nil
}

func (f *fakeDB) MarkArchiveRecordedForRetry(_ context.Context, id uuid.UUID) error {
	f.retriedIDs = append(f.retriedIDs, id)
	return nil
}

func (f *fakeDB) ListLinksFeed(_ context.Context, filter db.LinkFilter) (*db.LinkListResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastLinkFilter = filter
	q := strings.ToLower(strings.TrimSpace(filter.Query))
	kind := strings.TrimSpace(filter.Kind)
	var items []db.ArchiveLinkWithVOD
	for _, id := range f.linkOrder {
		l, ok := f.links[id]
		if !ok {
			continue
		}
		if kind != "" && l.Kind != kind {
			continue
		}
		if filter.ArchiveID != nil && l.ArchiveID != *filter.ArchiveID {
			continue
		}
		var archTitle, archStatus string
		var archStarted time.Time
		if a, ok := f.archives[l.ArchiveID]; ok {
			archTitle = a.Title
			archStarted = a.StartedAt
			archStatus = a.Status
		}
		if q != "" {
			hay := strings.ToLower(l.Title + " " + l.ChannelName + " " + l.Tag + " " + l.YouTubeID + " " + archTitle)
			if !strings.Contains(hay, q) {
				continue
			}
		}
		items = append(items, db.ArchiveLinkWithVOD{
			ArchiveLink:      *l,
			ArchiveTitle:     archTitle,
			ArchiveStartedAt: archStarted,
			ArchiveStatus:    archStatus,
		})
	}
	perPage := filter.PerPage
	if perPage <= 0 {
		perPage = 24
	}
	totalPages := 0
	if len(items) > 0 {
		totalPages = (len(items) + perPage - 1) / perPage
	}
	return &db.LinkListResult{
		Items:      items,
		TotalCount: len(items),
		Page:       max(1, filter.Page),
		PerPage:    perPage,
		TotalPages: totalPages,
	}, nil
}

func (f *fakeDB) ListDistinctLinkChannels(_ context.Context, query string, limit int) ([]db.LinkChannelOption, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := strings.ToLower(strings.TrimSpace(query))
	out := make([]db.LinkChannelOption, 0, len(f.linkChannels))
	for _, ch := range f.linkChannels {
		if q != "" && !strings.Contains(strings.ToLower(ch.ChannelName), q) {
			continue
		}
		out = append(out, ch)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (f *fakeDB) GetChannelAvatarKey(_ context.Context, channelName string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, ch := range f.linkChannels {
		if strings.EqualFold(ch.ChannelName, strings.TrimSpace(channelName)) {
			return ch.AvatarKey, nil
		}
	}
	return "", nil
}

func (f *fakeDB) ListArchiveLinks(_ context.Context, archiveID uuid.UUID) ([]db.ArchiveLink, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]db.ArchiveLink, 0)
	for _, id := range f.linkOrder {
		l, ok := f.links[id]
		if ok && l.ArchiveID == archiveID {
			out = append(out, *l)
		}
	}
	return out, nil
}

func (f *fakeDB) GetArchiveLinkByID(_ context.Context, id uuid.UUID) (*db.ArchiveLink, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	l, ok := f.links[id]
	if !ok {
		return nil, db.ErrNotFound
	}
	cp := *l
	return &cp, nil
}

func (f *fakeDB) CreateArchiveLink(_ context.Context, link db.ArchiveLink) (*db.ArchiveLink, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.links == nil {
		f.links = make(map[uuid.UUID]*db.ArchiveLink)
	}
	if link.ID == uuid.Nil {
		link.ID = uuid.New()
	}
	if link.CreatedAt.IsZero() {
		link.CreatedAt = time.Now().UTC()
	}
	cp := link
	f.links[cp.ID] = &cp
	f.linkOrder = append(f.linkOrder, cp.ID)
	ret := cp
	return &ret, nil
}

func (f *fakeDB) UpdateArchiveLink(_ context.Context, id uuid.UUID, p db.UpdateArchiveLinkParams) (*db.ArchiveLink, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	l, ok := f.links[id]
	if !ok {
		return nil, db.ErrNotFound
	}
	l.Title = strings.TrimSpace(p.Title)
	l.URL = strings.TrimSpace(p.URL)
	l.ChannelName = strings.TrimSpace(p.ChannelName)
	l.ChannelURL = strings.TrimSpace(p.ChannelURL)
	l.Tag = strings.TrimSpace(p.Tag)
	l.StartMS = p.StartMS
	l.EndMS = p.EndMS
	if p.WatchedMS > 0 {
		l.WatchedMS = p.WatchedMS
	} else if p.EndMS > p.StartMS {
		l.WatchedMS = p.EndMS - p.StartMS
	}
	l.YTStartSec = p.YTStartSec
	if p.UpdateThumbnail {
		l.ThumbnailKey = strings.TrimSpace(p.ThumbnailKey)
	}
	cp := *l
	return &cp, nil
}

func (f *fakeDB) DeleteArchiveLink(_ context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.links[id]; !ok {
		return db.ErrNotFound
	}
	delete(f.links, id)
	return nil
}

func (f *fakeDB) UpdateArchiveLinksScanStatus(_ context.Context, archiveID uuid.UUID, status, warning string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.archives[archiveID]
	if !ok {
		return db.ErrNotFound
	}
	a.LinksScanStatus = status
	a.LinksScanWarning = warning
	return nil
}

func (f *fakeDB) ListArchivesWithLinkWarnings(_ context.Context, limit int) ([]db.Archive, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []db.Archive
	for _, a := range f.archives {
		if a.LinksScanStatus == db.LinksScanWarning || a.LinksScanStatus == db.LinksScanFailed {
			out = append(out, *a)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (f *fakeDB) ListVODCatalog(_ context.Context, filter db.VODCatalogFilter) (*db.VODCatalogListResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastCatalogFilter = filter
	if f.vodCatalogRes != nil {
		cp := *f.vodCatalogRes
		cp.Page = max(filter.Page, 1)
		cp.PerPage = max(filter.PerPage, 25)
		return &cp, nil
	}
	return &db.VODCatalogListResult{
		Page:    max(filter.Page, 1),
		PerPage: max(filter.PerPage, 25),
	}, nil
}

func (f *fakeDB) UpsertUser(_ context.Context, twitchUserID, login, displayName, avatarURL string) (*db.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.users == nil {
		f.users = make(map[string]*db.User)
	}
	now := time.Now().UTC()
	u, ok := f.users[twitchUserID]
	if !ok {
		u = &db.User{
			ID:           uuid.New(),
			TwitchUserID: twitchUserID,
			CreatedAt:    now,
		}
		f.users[twitchUserID] = u
	}
	u.TwitchLogin = strings.ToLower(strings.TrimSpace(login))
	u.DisplayName = displayName
	u.AvatarURL = avatarURL
	u.LastSeenAt = &now
	u.UpdatedAt = now
	cp := *u
	return &cp, nil
}

func (f *fakeDB) TouchUserLastSeen(_ context.Context, twitchUserID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lastSeenTouches == nil {
		f.lastSeenTouches = make(map[string]int)
	}
	f.lastSeenTouches[twitchUserID]++
	return nil
}

func (f *fakeDB) IncrementSiteCounter(_ context.Context, key string, delta int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.siteCounters == nil {
		f.siteCounters = make(map[string]int64)
	}
	f.siteCounters[key] += delta
	return nil
}

func (f *fakeDB) GetUserRoles(_ context.Context, twitchUserID string) (bool, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.roleCalls++
	roles := f.permissions[twitchUserID]
	var isMod, isAdmin bool
	if e := roles[db.RoleMod]; e != nil && e.Status == db.PermissionStatusGranted {
		isMod = true
	}
	if e := roles[db.RoleAdmin]; e != nil && e.Status == db.PermissionStatusGranted {
		isAdmin = true
		isMod = true
	}
	return isMod, isAdmin, nil
}

func (f *fakeDB) GrantRole(_ context.Context, twitchUserID, twitchLogin, role, grantedBy string) error {
	normRole, err := db.NormalizeRole(role)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.permissions == nil {
		f.permissions = make(map[string]map[string]*db.PermissionEntry)
	}
	if f.permissions[twitchUserID] == nil {
		f.permissions[twitchUserID] = make(map[string]*db.PermissionEntry)
	}
	now := time.Now().UTC()
	entry, ok := f.permissions[twitchUserID][normRole]
	if !ok {
		entry = &db.PermissionEntry{
			ID:           uuid.New(),
			TwitchUserID: twitchUserID,
			Role:         normRole,
			CreatedAt:    now,
		}
		f.permissions[twitchUserID][normRole] = entry
	}
	entry.TwitchLogin = strings.ToLower(strings.TrimSpace(twitchLogin))
	entry.Status = db.PermissionStatusGranted
	entry.GrantedBy = strings.ToLower(strings.TrimSpace(grantedBy))
	entry.UpdatedAt = now
	return nil
}

func (f *fakeDB) RevokeRole(_ context.Context, twitchUserID, role, revokedBy string) error {
	normRole, err := db.NormalizeRole(role)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	entry := f.permissions[twitchUserID][normRole]
	if entry == nil || entry.Status != db.PermissionStatusGranted {
		return db.ErrNotFound
	}
	if normRole == db.RoleAdmin {
		otherAdmins := 0
		for uid, roleMap := range f.permissions {
			if uid == twitchUserID {
				continue
			}
			if a := roleMap[db.RoleAdmin]; a != nil && a.Status == db.PermissionStatusGranted {
				otherAdmins++
			}
		}
		if otherAdmins == 0 {
			return db.ErrLastAdmin
		}
	}
	entry.Status = db.PermissionStatusDenied
	entry.GrantedBy = strings.ToLower(strings.TrimSpace(revokedBy))
	entry.UpdatedAt = time.Now().UTC()
	return nil
}

func (f *fakeDB) ListGrantedRoles(_ context.Context, role string) ([]db.PermissionEntry, error) {
	normRole, err := db.NormalizeRole(role)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]db.PermissionEntry, 0)
	for _, roleMap := range f.permissions {
		if e := roleMap[normRole]; e != nil && e.Status == db.PermissionStatusGranted {
			out = append(out, *e)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return strings.ToLower(out[i].TwitchLogin) < strings.ToLower(out[j].TwitchLogin)
	})
	return out, nil
}

func (f *fakeDB) GetLinkSignalsStats(_ context.Context) (*db.LinkSignalsStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.linkSignalsStats != nil {
		cp := *f.linkSignalsStats
		return &cp, nil
	}
	return &db.LinkSignalsStats{}, nil
}

type fakeTwitchUserResolver struct {
	users map[string]*twitch.User
	err   error
}

func (f *fakeTwitchUserResolver) GetUserByLogin(_ context.Context, login string) (*twitch.User, error) {
	if f.err != nil {
		return nil, f.err
	}
	u, ok := f.users[strings.ToLower(strings.TrimSpace(login))]
	if !ok {
		return nil, twitch.ErrNotFound
	}
	cp := *u
	return &cp, nil
}

type fakeStore struct {
	mu              sync.Mutex
	bucketErr       error
	bucketCalls     int
	objects         map[string][]byte
	segIndices      map[string]*mediautil.SegmentIndex
	getStreamCalls  []string
	openReaders     int
	maxOpenReaders  int
	deletedKeys     []string
	deletedPrefixes []string
	deletePrefixErr error
}

type trackingReadCloser struct {
	io.Reader
	onClose func()
	closed  bool
}

func (t *trackingReadCloser) Close() error {
	if !t.closed {
		t.closed = true
		if t.onClose != nil {
			t.onClose()
		}
	}
	return nil
}

func (f *fakeStore) EnsureBucket(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bucketCalls++
	return f.bucketErr
}

func (f *fakeStore) PresignGetURI(_ context.Context, key string, _ time.Duration, downloadFilename string) (string, error) {
	uri := "/forsen-vods/" + strings.TrimLeft(key, "/") + "?X-Amz-Signature=deadbeef"
	if downloadFilename != "" {
		uri += "&response-content-disposition=" + url.QueryEscape(`attachment; filename="`+downloadFilename+`"`)
	}
	return uri, nil
}

func (f *fakeStore) GetStream(_ context.Context, key string) (io.ReadCloser, storage.ObjectInfo, error) {
	f.mu.Lock()
	data, ok := f.objects[key]
	if ok {
		f.getStreamCalls = append(f.getStreamCalls, key)
		f.openReaders++
		if f.openReaders > f.maxOpenReaders {
			f.maxOpenReaders = f.openReaders
		}
	}
	f.mu.Unlock()
	if !ok {
		return nil, storage.ObjectInfo{}, storage.ErrNotFound
	}
	return &trackingReadCloser{
			Reader: bytes.NewReader(data),
			onClose: func() {
				f.mu.Lock()
				f.openReaders--
				f.mu.Unlock()
			},
		}, storage.ObjectInfo{
			Key:         key,
			Size:        int64(len(data)),
			ContentType: "application/octet-stream",
		}, nil
}

func (f *fakeStore) GetStreamRange(_ context.Context, key string, start, end int64) (io.ReadCloser, storage.ObjectInfo, error) {
	f.mu.Lock()
	data, ok := f.objects[key]
	if ok {
		f.getStreamCalls = append(f.getStreamCalls, fmt.Sprintf("%s[%d-%d]", key, start, end))
	}
	f.mu.Unlock()
	if !ok {
		return nil, storage.ObjectInfo{}, storage.ErrNotFound
	}
	if start < 0 || end < start || end >= int64(len(data)) {
		return nil, storage.ObjectInfo{}, fmt.Errorf("invalid range [%d, %d] for len %d", start, end, len(data))
	}
	slice := data[start : end+1]
	return io.NopCloser(bytes.NewReader(slice)), storage.ObjectInfo{
		Key:         key,
		Size:        int64(len(slice)),
		ContentType: "application/octet-stream",
	}, nil
}

func (f *fakeStore) GetBytes(_ context.Context, key string) ([]byte, error) {
	f.mu.Lock()
	data, ok := f.objects[key]
	if ok {
		f.getStreamCalls = append(f.getStreamCalls, key)
	}
	f.mu.Unlock()
	if !ok {
		return nil, storage.ErrNotFound
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	return cp, nil
}

func (f *fakeStore) Head(_ context.Context, key string) (storage.ObjectInfo, error) {
	f.mu.Lock()
	data, ok := f.objects[key]
	f.mu.Unlock()
	if !ok {
		return storage.ObjectInfo{}, storage.ErrNotFound
	}
	return storage.ObjectInfo{
		Key:         key,
		Size:        int64(len(data)),
		ContentType: "application/octet-stream",
	}, nil
}

func (f *fakeStore) GetSegmentIndex(_ context.Context, key string) (*mediautil.SegmentIndex, error) {
	f.mu.Lock()
	if f.segIndices != nil {
		if idx, ok := f.segIndices[key]; ok {
			f.mu.Unlock()
			return idx, nil
		}
	}
	data, ok := f.objects[key]
	f.mu.Unlock()
	if !ok {
		return nil, storage.ErrNotFound
	}
	return mediautil.UnmarshalSegmentIndex(data)
}

func (f *fakeStore) DeleteObject(_ context.Context, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletedKeys = append(f.deletedKeys, key)
	delete(f.objects, key)
	return nil
}

func (f *fakeStore) DeletePrefix(_ context.Context, prefix string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deletePrefixErr != nil {
		return 0, f.deletePrefixErr
	}
	f.deletedPrefixes = append(f.deletedPrefixes, prefix)
	removed := 0
	for k := range f.objects {
		if strings.HasPrefix(k, prefix) {
			delete(f.objects, k)
			removed++
		}
	}
	return removed, nil
}

type fakeQuota struct {
	freeGiB float64
	minGiB  int
	err     error
}

func (f *fakeQuota) FreeGiB() (float64, error) { return f.freeGiB, f.err }
func (f *fakeQuota) MinFreeGiB() int           { return f.minGiB }
func (f *fakeQuota) BaseDir() string           { return "/tmp/forsen-vods" }

type fakeCutter struct {
	running  int
	submitFn func(ctx context.Context, archiveID uuid.UUID, startMS, endMS int64, format, createdBy string) (*db.Clip, error)
}

func (f *fakeCutter) SubmitClip(ctx context.Context, archiveID uuid.UUID, startMS, endMS int64, format, createdBy string) (*db.Clip, error) {
	if f.submitFn != nil {
		return f.submitFn(ctx, archiveID, startMS, endMS, format, createdBy)
	}
	return &db.Clip{
		ID:        uuid.New(),
		ArchiveID: archiveID,
		CreatedBy: createdBy,
		StartMS:   startMS,
		EndMS:     endMS,
		Format:    format,
		Status:    db.ClipQueued,
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
		ExpiresAt: time.Now().UTC().Add(24 * time.Hour),
	}, nil
}

func (f *fakeCutter) RunningCount() int { return f.running }

func (f *fakeCutter) DownloadFilename(archive *db.Archive, clip *db.Clip) string {
	return cutter.DownloadFilename(archive, clip)
}

type fakeIngest struct {
	state           LiveState
	liveArchiveID   uuid.UUID
	liveUserMsgs    map[string][]chat.Message
}

func (f *fakeIngest) LiveState() LiveState { return f.state }

func (f *fakeIngest) LiveUserMessageCount(archiveID uuid.UUID, twitchUserID string) (int, bool) {
	if f.liveArchiveID == uuid.Nil || f.liveArchiveID != archiveID {
		return 0, false
	}
	return len(f.liveUserMsgs[chat.NormalizeUserID(twitchUserID)]), true
}

func (f *fakeIngest) LiveUserMessages(archiveID uuid.UUID, twitchUserID string) ([]chat.Message, bool) {
	if f.liveArchiveID == uuid.Nil || f.liveArchiveID != archiveID {
		return nil, false
	}
	return chat.MergeSortedUserMessages(f.liveUserMsgs[chat.NormalizeUserID(twitchUserID)]), true
}

type fakeTranscode struct {
	running int
}

func (f *fakeTranscode) RunningCount() int { return f.running }

func newTestServer(t *testing.T, cfg config.Config, fdb *fakeDB, fstore *fakeStore, fq *fakeQuota, fc *fakeCutter, fi *fakeIngest, ft *fakeTranscode) *Server {
	t.Helper()
	return newTestServerWithDeps(t, Deps{
		Config:    cfg,
		DB:        fdb,
		Store:     fstore,
		Quota:     fq,
		Cutter:    fc,
		Ingest:    fi,
		Transcode: ft,
	})
}

func newTestServerWithDeps(t *testing.T, deps Deps) *Server {
	t.Helper()
	if deps.Logger == nil {
		deps.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	srv, err := NewServer(deps)
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	return srv
}

func sampleFixtures() (uuid.UUID, uuid.UUID, *fakeDB) {
	archID := uuid.MustParse("550e8400-e29b-41d4-a716-446655440000")
	failedID := uuid.MustParse("660e8400-e29b-41d4-a716-446655440001")
	clipReadyID := uuid.MustParse("770e8400-e29b-41d4-a716-446655440002")
	clipQueuedID := uuid.MustParse("880e8400-e29b-41d4-a716-446655440003")
	clipFailedID := uuid.MustParse("990e8400-e29b-41d4-a716-446655440004")

	started := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)
	snapStart := int64(60000)
	snapEnd := int64(92000)

	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			archID: {
				ID:                archID,
				Source:            db.SourceLive,
				Status:            db.StatusReady,
				ActiveCodec:       db.CodecAV1,
				Title:             `Games and Shit </script><script>alert(1)</script>`,
				Width:             1920,
				Height:            1080,
				FPS:               60,
				StartedAt:         started,
				DurationMS:        21_600_000,
				SourceSizeBytes:   19_300_000_000,
				ArchivedSizeBytes: 5_200_000_000,
				HLSH264Key:        "archives/" + archID.String() + "/h264/playlist.m3u8",
				HLSAV1Key:         "archives/" + archID.String() + "/av1/playlist.m3u8",
				SegmentIndexKey:   "archives/" + archID.String() + "/av1/segments.json",
				ThumbsVTTKey:      "archives/" + archID.String() + "/thumbs/thumbs.vtt",
				EmoteManifestKey:  "archives/" + archID.String() + "/chat/manifest.json",
				ChatChunkCount:    72,
				MutedSegments:     []db.MutedSegment{{OffsetMS: 300_000, DurationMS: 120_000}},
			},
			failedID: {
				ID:              failedID,
				Source:          db.SourceVODBackfill,
				Status:          db.StatusFailed,
				ActiveCodec:     db.CodecH264,
				Title:           "Failed Backfill Stream",
				Width:           1920,
				Height:          1080,
				FPS:             60,
				StartedAt:       started.Add(-24 * time.Hour),
				DurationMS:      7_200_000,
				SourceSizeBytes: 6_400_000_000,
				ErrorMessage:    "svt-av1 chunk failed",
			},
		},
		chapters: map[uuid.UUID][]db.ArchiveChapter{
			archID: {
				{
					ID:         1,
					ArchiveID:  archID,
					OffsetMS:   0,
					DurationMS: 3_600_000,
					GameID:     "509658",
					GameName:   "Just Chatting",
					BoxArtURL:  "https://static-cdn.jtvnw.net/ttv-boxart/509658-{width}x{height}.jpg",
				},
				{
					ID:         2,
					ArchiveID:  archID,
					OffsetMS:   3_600_000,
					DurationMS: 18_000_000,
					GameID:     "27471",
					GameName:   "Minecraft",
					BoxArtURL:  "https://static-cdn.jtvnw.net/ttv-boxart/27471-{width}x{height}.jpg",
				},
			},
		},
		viewerSamples: map[uuid.UUID][]db.ViewerSample{
			archID: {
				{ArchiveID: archID, OffsetMS: 0, ViewerCount: 8400},
				{ArchiveID: archID, OffsetMS: 3_600_000, ViewerCount: 12500},
				{ArchiveID: archID, OffsetMS: 10_800_000, ViewerCount: 15200},
				{ArchiveID: archID, OffsetMS: 21_600_000, ViewerCount: 9800},
			},
		},
		games: []db.GameOption{
			{GameID: "509658", GameName: "Just Chatting", ArchiveCount: 42},
			{GameID: "27471", GameName: "Minecraft", ArchiveCount: 18},
		},
		clips: map[uuid.UUID]*db.Clip{
			clipReadyID: {
				ID:             clipReadyID,
				ArchiveID:      archID,
				StartMS:        62000,
				EndMS:          90000,
				Format:         db.ClipModeCopy,
				Status:         db.ClipReady,
				SnappedStartMS: &snapStart,
				SnappedEndMS:   &snapEnd,
				FilePath:       "archives/" + archID.String() + "/clips/" + clipReadyID.String() + ".mp4",
				FileSizeBytes:  14_200_000,
				CreatedAt:      started.Add(2 * time.Hour),
				UpdatedAt:      started.Add(2 * time.Hour),
				ExpiresAt:      started.Add(26 * time.Hour),
			},
			clipQueuedID: {
				ID:        clipQueuedID,
				ArchiveID: archID,
				StartMS:   120000,
				EndMS:     150000,
				Format:    db.ClipModeH264,
				Status:    db.ClipQueued,
				CreatedAt: started.Add(3 * time.Hour),
				UpdatedAt: started.Add(3 * time.Hour),
				ExpiresAt: started.Add(27 * time.Hour),
			},
			clipFailedID: {
				ID:           clipFailedID,
				ArchiveID:    archID,
				StartMS:      10000,
				EndMS:        20000,
				Format:       db.ClipModeH264,
				Status:       db.ClipFailed,
				ErrorMessage: "nvenc timeout",
				CreatedAt:    started.Add(4 * time.Hour),
				UpdatedAt:    started.Add(4 * time.Hour),
				ExpiresAt:    started.Add(28 * time.Hour),
			},
		},
	}

	return archID, clipReadyID, fdb
}

func TestValidateMediaKey(t *testing.T) {
	validUUID := "550e8400-e29b-41d4-a716-446655440000"

	valid := []string{
		"archives/" + validUUID + "/h264/playlist.m3u8",
		"archives/" + validUUID + "/h264/segments.json",
		"archives/" + validUUID + "/h264/seg_000000.ts",
		"archives/" + validUUID + "/av1/playlist.m3u8",
		"archives/" + validUUID + "/av1/init.mp4",
		"archives/" + validUUID + "/av1/segments.json",
		"archives/" + validUUID + "/av1/seg_012345.m4s",
		"archives/" + validUUID + "/thumbs/thumbs.vtt",
		"archives/" + validUUID + "/thumbs/poster.webp",
		"archives/" + validUUID + "/thumbs/sprite_000.webp",
		"archives/" + validUUID + "/thumbs/sprite_042.webp",
		"archives/" + validUUID + "/chat/manifest.json",
		"archives/" + validUUID + "/chat/chunk_0000.json.gz",
		"archives/" + validUUID + "/chat/chunk_0123.json.gz",
		"assets/emotes/7tv/01F6MDFCSR0000W57B00000000/2x.webp",
		"assets/emotes/twitch/521050/2x.webp",
		"assets/badges/subscriber/36/2x.png",
	}

	for _, k := range valid {
		got, err := ValidateMediaKey(k)
		if err != nil {
			t.Errorf("ValidateMediaKey(%q) unexpected error: %v", k, err)
		}
		if got != k {
			t.Errorf("ValidateMediaKey(%q) = %q, want %q", k, got, k)
		}
	}

	invalid := []string{
		"",
		"/" + "archives/" + validUUID + "/av1/playlist.m3u8",
		"archives/" + validUUID + "/clips/" + validUUID + ".mp4",
		"archives/" + validUUID + "/av1/../h264/playlist.m3u8",
		"assets/emotes/../../etc/passwd",
		"assets/emotes/./foo.webp",
		"assets/emotes/foo\\bar.webp",
		"assets/emotes/foo\x00.webp",
		"assets/emotes/",
		"assets/private/secret.txt",
		"archives/not-a-uuid/av1/playlist.m3u8",
		"archives/" + validUUID + "/vp9/playlist.m3u8",
		"archives/" + validUUID + "/av1/seg_123.m4s",
		"archives/" + validUUID + "/thumbs/sprite_12.webp",
		"archives/" + validUUID + "/chat/chunk_12.json.gz",
		"secret.env",
	}

	for _, k := range invalid {
		if _, err := ValidateMediaKey(k); err == nil {
			t.Errorf("ValidateMediaKey(%q) expected error, got nil", k)
		}
	}
}

func TestMediaAccelRedirectAndCacheHeaders(t *testing.T) {
	archID, clipReadyID, fdb := sampleFixtures()
	cfg := config.Defaults()

	ingest := &fakeIngest{
		state: LiveState{
			State:      "recording",
			ArchiveID:  archID.String(),
			Title:      "Live Stream",
			GameName:   "Just Chatting",
			DurationMS: 650_000, // chunk 2 active
		},
	}

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, ingest, &fakeTranscode{})

	tests := []struct {
		name           string
		path           string
		wantStatus     int
		wantPrefix     string
		wantCacheMatch string
	}{
		{
			name:           "immutable av1 segment uses cache prefix",
			path:           "/media/archives/" + archID.String() + "/av1/seg_000010.m4s",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_cache/forsen-vods/archives/",
			wantCacheMatch: "immutable",
		},
		{
			name:           "live playlist uses nocache prefix",
			path:           "/media/archives/" + archID.String() + "/h264/playlist.m3u8",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_nocache/forsen-vods/archives/",
			wantCacheMatch: "no-store",
		},
		{
			name:           "live archive manifest uses nocache prefix",
			path:           "/media/archives/" + archID.String() + "/chat/manifest.json",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_nocache/forsen-vods/archives/",
			wantCacheMatch: "no-store",
		},
		{
			name:           "live archive active tail chat chunk uses nocache prefix",
			path:           "/vod/" + archID.String() + "/chat/2",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_nocache/forsen-vods/archives/",
			wantCacheMatch: "no-store",
		},
		{
			name:           "live archive older chat chunk also stays nocache until finalized",
			path:           "/vod/" + archID.String() + "/chat/0",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_nocache/forsen-vods/archives/",
			wantCacheMatch: "no-store",
		},
		{
			name:           "emote asset uses cache prefix",
			path:           "/media/assets/emotes/7tv/01F6/2x.webp",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_cache/forsen-vods/assets/",
			wantCacheMatch: "immutable",
		},
		{
			name:       "clip object rejected via /media/",
			path:       "/media/archives/" + archID.String() + "/clips/" + clipReadyID.String() + ".mp4",
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "encoded traversal rejected",
			path:       "/media/assets/emotes/%2e%2e/secret.txt",
			wantStatus: http.StatusForbidden,
		},
		{
			name:           "clip download endpoint uses nocache prefix and attachment disposition",
			path:           "/clips/" + clipReadyID.String() + "/download",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_nocache/forsen-vods/archives/",
			wantCacheMatch: "immutable",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Media, chat chunks, and clip downloads are public with ZERO DB role queries.
			fdb.mu.Lock()
			fdb.roleCalls = 0
			fdb.mu.Unlock()

			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("GET %s status = %d, want %d (body: %s)", tc.path, rec.Code, tc.wantStatus, rec.Body.String())
			}
			fdb.mu.Lock()
			rc := fdb.roleCalls
			fdb.mu.Unlock()
			if rc != 0 {
				t.Errorf("GET %s made %d DB GetUserRoles calls, want 0", tc.path, rc)
			}
			if tc.wantPrefix != "" {
				accel := rec.Header().Get("X-Accel-Redirect")
				if !strings.HasPrefix(accel, tc.wantPrefix) {
					t.Errorf("X-Accel-Redirect = %q, want prefix %q", accel, tc.wantPrefix)
				}
				if rec.Body.Len() != 0 {
					t.Errorf("X-Accel-Redirect response must have empty body, got %d bytes", rec.Body.Len())
				}
			}
			if tc.wantCacheMatch != "" {
				cc := rec.Header().Get("Cache-Control")
				if !strings.Contains(cc, tc.wantCacheMatch) {
					t.Errorf("Cache-Control = %q, want substring %q", cc, tc.wantCacheMatch)
				}
			}
		})
	}
}

func TestMediaLiveCacheSafetyDuringStartupRecovery(t *testing.T) {
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	recordingID := uuid.New()
	offlineID := uuid.New()

	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			recordingID: {ID: recordingID, Status: db.StatusRecording, ActiveCodec: db.CodecH264},
			offlineID:   {ID: offlineID, Status: db.StatusRecorded, ActiveCodec: db.CodecH264},
		},
	}
	// Simulate the brief startup window before live_hls recovery attaches: LiveState is still idle.
	ingest := &fakeIngest{state: LiveState{State: "idle"}}
	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, ingest, &fakeTranscode{})

	for _, tc := range []struct {
		name      string
		path      string
		wantCache string
	}{
		{
			name:      "recording h264 playlist stays no-store even when live state is idle",
			path:      "/media/archives/" + recordingID.String() + "/h264/playlist.m3u8",
			wantCache: "no-store",
		},
		{
			name:      "recording chat chunk stays no-store even when live state is idle",
			path:      "/vod/" + recordingID.String() + "/chat/0",
			wantCache: "no-store",
		},
		{
			name:      "offline h264 playlist uses no-cache revalidation",
			path:      "/media/archives/" + offlineID.String() + "/h264/playlist.m3u8",
			wantCache: "no-cache",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", tc.path, rec.Code)
			}
			if got := rec.Header().Get("Cache-Control"); got != tc.wantCache {
				t.Errorf("GET %s Cache-Control = %q, want %q", tc.path, got, tc.wantCache)
			}
			if accel := rec.Header().Get("X-Accel-Redirect"); !strings.HasPrefix(accel, "/_minio_nocache/") {
				t.Errorf("GET %s X-Accel-Redirect = %q, want /_minio_nocache/", tc.path, accel)
			}
		})
	}
}

func TestMediaSignedCacheVersionRedirect(t *testing.T) {
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	archID := uuid.New()
	otherID := uuid.New()
	liveID := uuid.New()
	updatedAt := time.Unix(1798075017, 0).UTC()

	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			archID: {ID: archID, Status: db.StatusReady, ActiveCodec: db.CodecAV1, UpdatedAt: updatedAt},
			liveID: {ID: liveID, Status: db.StatusRecording, ActiveCodec: db.CodecH264, UpdatedAt: updatedAt},
		},
	}
	ingest := &fakeIngest{state: LiveState{State: "recording", ArchiveID: liveID.String()}}
	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, ingest, &fakeTranscode{})

	validVer := srv.signMediaCacheVersion(archID.String(), updatedAt)
	if validVer == "" {
		t.Fatal("signMediaCacheVersion returned empty token")
	}
	otherVer := srv.signMediaCacheVersion(otherID.String(), updatedAt)

	tests := []struct {
		name       string
		path       string
		wantPrefix string
	}{
		{
			name:       "valid signed chat chunk version propagates to Nginx cache prefix",
			path:       "/vod/" + archID.String() + "/chat/6?v=" + validVer,
			wantPrefix: "/_minio_cache/v" + validVer + "/forsen-vods/archives/" + archID.String() + "/chat/chunk_0006.json.gz",
		},
		{
			name:       "valid signed chat manifest version propagates to Nginx cache prefix",
			path:       "/media/archives/" + archID.String() + "/chat/manifest.json?v=" + validVer,
			wantPrefix: "/_minio_cache/v" + validVer + "/forsen-vods/archives/" + archID.String() + "/chat/manifest.json",
		},
		{
			name:       "forged version is ignored to prevent cache-key DoS",
			path:       "/vod/" + archID.String() + "/chat/6?v=1798075017_deadbeef00",
			wantPrefix: "/_minio_cache/forsen-vods/archives/" + archID.String() + "/chat/chunk_0006.json.gz",
		},
		{
			name:       "token signed for another archive is rejected",
			path:       "/vod/" + archID.String() + "/chat/6?v=" + otherVer,
			wantPrefix: "/_minio_cache/forsen-vods/archives/" + archID.String() + "/chat/chunk_0006.json.gz",
		},
		{
			name:       "live archive chat stays nocache even with valid version token",
			path:       "/vod/" + liveID.String() + "/chat/0?v=" + srv.signMediaCacheVersion(liveID.String(), updatedAt),
			wantPrefix: "/_minio_nocache/forsen-vods/archives/" + liveID.String() + "/chat/chunk_0000.json.gz",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", tc.path, rec.Code)
			}
			if got := rec.Header().Get("X-Accel-Redirect"); !strings.HasPrefix(got, tc.wantPrefix) {
				t.Errorf("GET %s X-Accel-Redirect = %q, want prefix %q", tc.path, got, tc.wantPrefix)
			}
		})
	}
}

func testTwitchIDFor(login string) string {
	return "tw-" + strings.ToLower(strings.TrimSpace(login))
}

func mustGrantRole(t *testing.T, fdb *fakeDB, login, role string) {
	t.Helper()
	if err := fdb.GrantRole(context.Background(), testTwitchIDFor(login), login, role, "test"); err != nil {
		t.Fatalf("GrantRole(%s, %s): %v", login, role, err)
	}
}

func mustSessionCookie(t *testing.T, srv *Server, login string) *http.Cookie {
	t.Helper()
	return mustSessionCookieFor(t, srv, testTwitchIDFor(login), login)
}

func mustSessionCookieFor(t *testing.T, srv *Server, twitchID, login string) *http.Cookie {
	t.Helper()
	if srv.cfg.SessionSecret == "" {
		srv.cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	}
	val, err := srv.signSession(SessionUser{
		TwitchID:    twitchID,
		Login:       login,
		DisplayName: login,
		ExpiresAt:   time.Now().UTC().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatalf("signSession: %v", err)
	}
	return &http.Cookie{Name: sessionCookieName, Value: val}
}

func TestDevDirectMediaProxyOnlyInDevelopment(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	key := "archives/" + archID.String() + "/thumbs/thumbs.vtt"
	fstore := &fakeStore{objects: map[string][]byte{key: []byte("WEBVTT\n\n")}}

	// Production with empty NginxAccelCachePrefix must fail loudly (500).
	prodCfg := config.Defaults()
	prodCfg.AppEnv = "production"
	prodCfg.SessionSecret = "test-session-secret-0123456789abcdef"
	prodCfg.NginxAccelCachePrefix = ""
	prodSrv := newTestServer(t, prodCfg, fdb, fstore, &fakeQuota{freeGiB: 50, minGiB: 15}, &fakeCutter{}, &fakeIngest{state: LiveState{State: "idle"}}, &fakeTranscode{})
	req := httptest.NewRequest(http.MethodGet, "/media/"+key, nil)
	req.AddCookie(mustSessionCookie(t, prodSrv, "viewer1"))
	rec := httptest.NewRecorder()
	prodSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("prod empty accel prefix status = %d, want 500", rec.Code)
	}

	// Explicit development mode with empty prefix serves directly.
	devCfg := config.Defaults()
	devCfg.AppEnv = "development"
	devCfg.SessionSecret = "test-session-secret-0123456789abcdef"
	devCfg.NginxAccelCachePrefix = ""
	devSrv := newTestServer(t, devCfg, fdb, fstore, &fakeQuota{freeGiB: 50, minGiB: 15}, &fakeCutter{}, &fakeIngest{state: LiveState{State: "idle"}}, &fakeTranscode{})
	req = httptest.NewRequest(http.MethodGet, "/media/"+key, nil)
	req.AddCookie(mustSessionCookie(t, devSrv, "viewer1"))
	rec = httptest.NewRecorder()
	devSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "WEBVTT\n\n" {
		t.Fatalf("dev direct proxy status=%d body=%q", rec.Code, rec.Body.String())
	}
}

func TestTemplateRenderingAndPages(t *testing.T) {
	archID, clipReadyID, fdb := sampleFixtures()
	clipQueuedID := uuid.MustParse("880e8400-e29b-41d4-a716-446655440003")
	clipFailedID := uuid.MustParse("990e8400-e29b-41d4-a716-446655440004")

	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	ingest := &fakeIngest{
		state: LiveState{
			State:       "recording",
			ArchiveID:   archID.String(),
			Title:       "Forsen Live Test",
			GameName:    "Minecraft",
			ViewerCount: 14200,
			DurationMS:  4_500_000,
		},
	}

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 72.4, minGiB: 15}, &fakeCutter{running: 1}, ingest, &fakeTranscode{running: 1})
	srv.healthCacheTTL = 0
	userCookie := mustSessionCookie(t, srv, "viewer1")
	authedGet := func(target string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, target, nil)
		r.AddCookie(userCookie)
		return r
	}

	// 0. Public viewing: unauthenticated GET / renders Home and GET /vods renders VOD catalog with sidebar and Login link; GET /login renders centered Twitch login page.
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	publicBody := rec.Body.String()
	if rec.Code != http.StatusOK ||
		!strings.Contains(publicBody, "BAJ VODS") ||
		!strings.Contains(publicBody, `id="home-links-section"`) ||
		!strings.Contains(publicBody, `id="home-games-section"`) ||
		!strings.Contains(publicBody, `id="home-streams-section"`) ||
		!strings.Contains(publicBody, `id="tabs"`) ||
		!strings.Contains(publicBody, `href="/login"`) ||
		strings.Contains(publicBody, "<footer") {
		t.Fatalf("unauthenticated GET / should render public Home page with sidebar and Login link: status=%d", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/login", nil))
	loginBody := rec.Body.String()
	if rec.Code != http.StatusOK ||
		!strings.Contains(loginBody, "BAJ VODS") ||
		!strings.Contains(loginBody, "Login with Twitch") ||
		!strings.Contains(loginBody, `data-layout="centered"`) ||
		strings.Contains(loginBody, `id="tabs"`) {
		t.Fatalf("GET /login should render centered BAJ VODS login page: status=%d", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vods", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `id="vod-grid-partial"`) {
		t.Fatalf("unauthenticated GET /vods = %d, want 200 public catalog", rec.Code)
	}

	// 1. Authenticated Home full page
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/"))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "<!DOCTYPE html>") ||
		!strings.Contains(body, `id="home-links-section"`) ||
		!strings.Contains(body, `data-layout="sidebar"`) ||
		!strings.Contains(body, `id="tabs"`) ||
		!strings.Contains(body, "Logout") ||
		strings.Contains(body, "<footer") ||
		strings.Contains(body, "user-chip") {
		t.Errorf("GET / missing expected BAJ AI sidebar shell or contains forbidden footer/user-chip")
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Errorf("missing nosniff header")
	}

	// 2. HTMX partial grid request returns ONLY fragment (no <!DOCTYPE html>)
	htmxReq := authedGet("/vods?codec=av1")
	htmxReq.Header.Set("HX-Request", "true")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, htmxReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vods HX status = %d, want 200", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "<!DOCTYPE html>") {
		t.Errorf("HTMX partial /vods unexpectedly returned full base layout")
	}
	if !strings.Contains(rec.Body.String(), `id="vod-grid-partial"`) {
		t.Errorf("HTMX partial /vods missing #vod-grid-partial")
	}

	// 3. VOD watch page + XSS JSON safety check
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/vod/"+archID.String()))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vod/{id} status = %d, want 200", rec.Code)
	}
	vodBody := rec.Body.String()
	if !strings.Contains(vodBody, `data-layout="full"`) ||
		!strings.Contains(vodBody, `class="header-watch-nav"`) ||
		!strings.Contains(vodBody, `href="/vods"`) ||
		strings.Contains(vodBody, `id="tabs"`) ||
		strings.Contains(vodBody, "<footer") {
		t.Errorf("vod page should render full watch layout with header nav and without sidebar or footer")
	}
	if strings.Contains(vodBody, "<script>alert(1)</script>") {
		t.Errorf("XSS payload was not escaped in vod page!")
	}
	if !strings.Contains(vodBody, "/static/js/player.js") || !strings.Contains(vodBody, "/static/js/chat.js") || !strings.Contains(vodBody, "/static/js/cutter.js") {
		t.Errorf("vod page missing ES module scripts")
	}
	if !strings.Contains(vodBody, "/media/archives/"+archID.String()+"/av1/playlist.m3u8") {
		t.Errorf("vod page missing active AV1 HLS playlist URL")
	}
	const cfgMarker = `<script id="vod-config" type="application/json">`
	startIdx := strings.Index(vodBody, cfgMarker)
	if startIdx < 0 {
		t.Fatalf("vod page missing vod-config json block")
	}
	rest := vodBody[startIdx+len(cfgMarker):]
	endIdx := strings.Index(rest, "</script>")
	if endIdx < 0 {
		t.Fatalf("vod page missing closing script tag for vod-config")
	}
	var parsedCfg vodPlayerConfig
	if err := json.Unmarshal([]byte(rest[:endIdx]), &parsedCfg); err != nil {
		t.Fatalf("vod-config JSON failed to unmarshal: %v", err)
	}
	if parsedCfg.ArchiveID != archID.String() || len(parsedCfg.Chapters) != 2 || len(parsedCfg.MutedSegments) != 1 {
		t.Errorf("unexpected vod-config payload: %+v", parsedCfg)
	}
	for _, want := range []string{
		`commandfor="player-settings-menu"`,
		`command="toggle-popover"`,
		`id="player-settings-menu" class="ctrl-menu ctrl-settings-menu" popover="auto"`,
		`id="quick-jump-menu" class="ctrl-menu ctrl-jump-menu" popover="auto"`,
		`id="vod-share-menu" class="vod-share-popover" popover="auto"`,
		`id="chat-settings-menu" class="chat-settings-popover" popover="auto"`,
		`id="clip-studio-drawer"`,
		`focusgroup="menu nomemory"`,
		`commandfor="shortcuts-dialog"`,
		`command="show-modal"`,
	} {
		if !strings.Contains(vodBody, want) {
			t.Errorf("GET /vod/{id} missing native control markup %q", want)
		}
	}

	// 4. Clip status partials: queued listens on page's single SSE (no nested sse-connect or polling), ready stops trigger & shows download
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/clips/"+clipQueuedID.String()))
	queuedBody := rec.Body.String()
	if rec.Code != http.StatusOK ||
		strings.Contains(queuedBody, `sse-connect`) ||
		!strings.Contains(queuedBody, `hx-trigger="sse:clip.status_changed"`) ||
		strings.Contains(queuedBody, `load delay:`) ||
		strings.Contains(queuedBody, `every 1s`) {
		t.Errorf("queued clip partial should listen on page SSE without nested sse-connect or polling: %s", queuedBody)
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/clips/"+clipReadyID.String()))
	readyBody := rec.Body.String()
	if rec.Code != http.StatusOK ||
		strings.Contains(readyBody, `sse-connect`) ||
		strings.Contains(readyBody, `every 1s`) ||
		!strings.Contains(readyBody, "/clips/"+clipReadyID.String()+"/download") {
		t.Errorf("ready clip partial should omit sse-connect and show download link: %s", readyBody)
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/clips/"+clipFailedID.String()))
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), `sse-connect`) || !strings.Contains(rec.Body.String(), "nvenc timeout") {
		t.Errorf("failed clip partial should omit sse-connect and render error message: %s", rec.Body.String())
	}

	// 5. POST /clips
	form := url.Values{
		"archive_id": {archID.String()},
		"start_ms":   {"10000"},
		"end_ms":     {"40000"},
		"mode":       {"copy"},
	}
	postReq := httptest.NewRequest(http.MethodPost, "/clips", strings.NewReader(form.Encode()))
	postReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	postReq.Header.Set("Sec-Fetch-Site", "same-origin")
	postReq.Header.Set("HX-Request", "true")
	postReq.AddCookie(userCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, postReq)
	postBody := rec.Body.String()
	if rec.Code != http.StatusOK ||
		!strings.Contains(postBody, `id="clip-status-card"`) ||
		!strings.Contains(postBody, `hx-trigger="sse:clip.status_changed, load delay:400ms"`) {
		t.Fatalf("POST /clips should render clip-status-card with one-shot load reconciliation trigger: status=%d body=%s", rec.Code, postBody)
	}

	// 7. Live banner partial (live vs idle)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/partials/live-banner"))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Watch Live") {
		t.Errorf("live banner missing Watch Live CTA: %s", rec.Body.String())
	}

	ingest.state = LiveState{State: "idle"}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/partials/live-banner"))
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "Watch Live") {
		t.Errorf("idle live banner should not show Watch Live: %s", rec.Body.String())
	}

	// 8. Health API
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/health status = %d, want 200", rec.Code)
	}
	var h healthResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &h); err != nil {
		t.Fatalf("unmarshal health json: %v", err)
	}
	if h.Status != "ok" || h.DB != "ok" || h.MinIO != "ok" || h.TranscodeRunning != 1 || h.ClipsRunning != 1 {
		t.Errorf("unexpected health payload: %+v", h)
	}

	// 8b. Degraded health API returns 503 when DB is unreachable
	fdb.pingErr = errors.New("connection refused")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /api/health degraded status = %d, want 503", rec.Code)
	}
	fdb.pingErr = nil

	// 9. Static assets embedded
	for _, assetPath := range []string{
		"/static/css/shell.css",
		"/static/css/catalog.css",
		"/static/css/watch.css",
		"/static/css/admin.css",
		"/static/img/logo.png",
		"/static/vendor/htmx.min.js",
		"/static/vendor/htmx-ext-sse.js",
		"/static/vendor/hls.min.js",
		"/static/js/app.js",
		"/static/js/vod_shared.js",
		"/static/js/player_sse.js",
		"/static/js/player.js",
		"/static/js/cutter.js",
		"/static/js/chat_ui.js",
		"/static/js/chat_mychat.js",
		"/static/js/chat.js",
	} {
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, assetPath, nil))
		if rec.Code != http.StatusOK || rec.Body.Len() == 0 {
			t.Errorf("GET %s failed: status=%d len=%d", assetPath, rec.Code, rec.Body.Len())
		}
		if assetPath == "/static/img/logo.png" {
			if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "image/png") {
				t.Errorf("GET %s Content-Type = %q, want image/png", assetPath, ct)
			}
		}
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/static/js/sse.js", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("removed /static/js/sse.js status = %d, want 404", rec.Code)
	}
}

func TestAdminTwitchOAuthAndActions(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	cfg := config.Defaults()
	cfg.PublicBaseURL = "https://vods.forsen.fun"
	cfg.TwitchClientID = "test-client-id"
	cfg.TwitchClientSecret = "test-client-secret"
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	// Pre-grant admin role in PostgreSQL by Twitch user ID before user ever logs in.
	if err := fdb.GrantRole(context.Background(), "82054454", "shirogopher", db.RoleAdmin, "cli"); err != nil {
		t.Fatalf("GrantRole: %v", err)
	}

	// Mock Twitch OAuth token & Helix users endpoints.
	mockUserID := "82054454"
	mockUserLogin := "shirogopher"
	oauthMux := http.NewServeMux()
	oauthMux.HandleFunc("/oauth2/token", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil || r.FormValue("code") != "good-code" {
			http.Error(w, "bad code", http.StatusBadRequest)
			return
		}
		if r.FormValue("redirect_uri") != "https://vods.forsen.fun/auth/twitch/callback" {
			t.Errorf("redirect_uri = %q", r.FormValue("redirect_uri"))
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "user-tok-123"})
	})
	oauthMux.HandleFunc("/helix/users", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer user-tok-123" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{{
				"id":                mockUserID,
				"login":             mockUserLogin,
				"display_name":      mockUserLogin,
				"profile_image_url": "https://static-cdn.jtvnw.net/avatar.png",
			}},
		})
	})
	oauthSrv := httptest.NewServer(oauthMux)
	defer oauthSrv.Close()

	ingest := &fakeIngest{state: LiveState{State: "idle"}}
	tc := &fakeTranscode{}
	pc := &fakePipelineController{
		backfillBatch:  &jobs.JobBatch{ID: uuid.New(), Name: "backfill"},
		transcodeBatch: &jobs.JobBatch{ID: uuid.New(), Name: "transcode"},
	}
	srv := newTestServerWithDeps(t, Deps{
		Config:    cfg,
		DB:        fdb,
		Store:     &fakeStore{},
		Quota:     &fakeQuota{freeGiB: 65, minGiB: 15},
		Cutter:    &fakeCutter{},
		Ingest:    ingest,
		Transcode: tc,
		Pipeline:  pc,
	})
	srv.oauthAuthURL = oauthSrv.URL + "/oauth2/authorize"
	srv.oauthTokURL = oauthSrv.URL + "/oauth2/token"
	srv.oauthUserURL = oauthSrv.URL + "/helix/users"
	srv.oauthHTTP = oauthSrv.Client()

	// 1. Unauthenticated GET /admin -> 302 redirect to /auth/twitch/login
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin", nil))
	if rec.Code != http.StatusFound || !strings.HasPrefix(rec.Header().Get("Location"), "/auth/twitch/login") {
		t.Fatalf("GET /admin without auth = %d loc=%q, want 302 to /auth/twitch/login", rec.Code, rec.Header().Get("Location"))
	}

	// 2. Full OAuth flow for non-admin viewer -> upserts user in DB, signs in, but GET /admin returns 403
	mockUserID = "99001"
	mockUserLogin = "randomviewer"
	loginRec := httptest.NewRecorder()
	srv.ServeHTTP(loginRec, httptest.NewRequest(http.MethodGet, "/auth/twitch/login", nil))
	if loginRec.Code != http.StatusFound {
		t.Fatalf("login status = %d", loginRec.Code)
	}
	authURL, _ := url.Parse(loginRec.Header().Get("Location"))
	stateParam := authURL.Query().Get("state")
	stateCookies := loginRec.Result().Cookies()

	cbReq := httptest.NewRequest(http.MethodGet, "/auth/twitch/callback?code=good-code&state="+url.QueryEscape(stateParam), nil)
	for _, c := range stateCookies {
		cbReq.AddCookie(c)
	}
	cbRec := httptest.NewRecorder()
	srv.ServeHTTP(cbRec, cbReq)
	if cbRec.Code != http.StatusFound || cbRec.Header().Get("Location") != "/" {
		t.Fatalf("non-admin callback = %d loc=%q, want 302 /", cbRec.Code, cbRec.Header().Get("Location"))
	}
	if _, exists := fdb.users["99001"]; !exists {
		t.Fatalf("expected OAuth callback to upsert viewer into users table")
	}
	var viewerCookie *http.Cookie
	for _, c := range cbRec.Result().Cookies() {
		if c.Name == sessionCookieName {
			viewerCookie = c
		}
	}
	if viewerCookie == nil {
		t.Fatalf("missing session cookie")
	}

	adminReq := httptest.NewRequest(http.MethodGet, "/admin", nil)
	adminReq.AddCookie(viewerCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("GET /admin as non-admin = %d, want 403", rec.Code)
	}

	// 3. Full OAuth flow for admin (shirogopher) -> redirects to /admin & grants full access
	mockUserID = "82054454"
	mockUserLogin = "shirogopher"
	loginRec = httptest.NewRecorder()
	srv.ServeHTTP(loginRec, httptest.NewRequest(http.MethodGet, "/auth/twitch/login", nil))
	authURL, _ = url.Parse(loginRec.Header().Get("Location"))
	stateParam = authURL.Query().Get("state")

	cbReq = httptest.NewRequest(http.MethodGet, "/auth/twitch/callback?code=good-code&state="+url.QueryEscape(stateParam), nil)
	for _, c := range loginRec.Result().Cookies() {
		cbReq.AddCookie(c)
	}
	cbRec = httptest.NewRecorder()
	srv.ServeHTTP(cbRec, cbReq)
	if cbRec.Code != http.StatusFound || cbRec.Header().Get("Location") != "/admin" {
		t.Fatalf("admin callback = %d loc=%q, want 302 /admin", cbRec.Code, cbRec.Header().Get("Location"))
	}
	var adminCookie *http.Cookie
	for _, c := range cbRec.Result().Cookies() {
		if c.Name == sessionCookieName {
			adminCookie = c
		}
	}
	if adminCookie == nil {
		t.Fatalf("missing admin session cookie")
	}

	// Valid admin session -> 200
	req := httptest.NewRequest(http.MethodGet, "/admin", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /admin valid session = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "System Administration") || !strings.Contains(rec.Body.String(), "shirogopher") {
		t.Errorf("GET /admin missing expected sections or username")
	}

	// Tampered cookie -> 302 to login
	badCookie := *adminCookie
	badCookie.Value = badCookie.Value + "tampered"
	req = httptest.NewRequest(http.MethodGet, "/admin", nil)
	req.AddCookie(&badCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusFound {
		t.Fatalf("tampered cookie status = %d, want 302", rec.Code)
	}

	// POST /admin/backfill without auth -> 401
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/backfill", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("POST /admin/backfill without auth status = %d, want 401", rec.Code)
	}

	// POST /admin/backfill with admin cookie -> 200 & queues DAG batch
	bfForm := url.Values{"vod_id": {"23456789"}, "limit": {"3"}}
	req = httptest.NewRequest(http.MethodPost, "/admin/backfill", strings.NewReader(bfForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || pc.lastVODID != "23456789" || pc.lastLimit != 3 || pc.lastBy != "shirogopher" {
		t.Fatalf("POST /admin/backfill unexpected result: status=%d vod=%q limit=%d by=%q",
			rec.Code, pc.lastVODID, pc.lastLimit, pc.lastBy)
	}

	// POST /admin/transcode/{id}/retry with admin cookie -> 200 & queues DAG transcode batch
	req = httptest.NewRequest(http.MethodPost, "/admin/transcode/"+archID.String()+"/retry", nil)
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || pc.lastArchive != archID || pc.lastBy != "shirogopher" {
		t.Fatalf("POST /admin/transcode/retry unexpected result: status=%d archive=%s by=%q",
			rec.Code, pc.lastArchive, pc.lastBy)
	}
}

// --- SSE & DAG Job Batches test doubles and tests ---

type fakeJobController struct {
	mu              sync.Mutex
	batches         map[uuid.UUID]*jobs.JobBatch
	jobs            map[uuid.UUID]*jobs.Job
	cancelledJobs   []uuid.UUID
	cancelledBatch  []uuid.UUID
	retriedJobs     []uuid.UUID
	retriedBatches  []uuid.UUID
}

func (f *fakeJobController) ListBatches(_ context.Context, limit int) ([]*jobs.BatchSummary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*jobs.BatchSummary, 0, len(f.batches))
	for _, b := range f.batches {
		var bJobs []*jobs.Job
		for _, j := range f.jobs {
			if j.BatchID != nil && *j.BatchID == b.ID {
				bJobs = append(bJobs, j)
			}
		}
		sum := summarizeBatch(b, bJobs)
		out = append(out, &sum)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (f *fakeJobController) GetBatch(_ context.Context, id uuid.UUID) (*jobs.JobBatch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.batches[id]
	if !ok {
		return nil, jobs.ErrNotFound
	}
	cp := *b
	return &cp, nil
}

func (f *fakeJobController) ListJobsByBatch(_ context.Context, batchID uuid.UUID) ([]*jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*jobs.Job
	for _, j := range f.jobs {
		if j.BatchID != nil && *j.BatchID == batchID {
			cp := *j
			out = append(out, &cp)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID.String() < out[j].ID.String()
	})
	return out, nil
}

func (f *fakeJobController) ListRecentJobs(_ context.Context, limit int) ([]*jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*jobs.Job, 0, len(f.jobs))
	for _, j := range f.jobs {
		cp := *j
		out = append(out, &cp)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (f *fakeJobController) GetJob(_ context.Context, id uuid.UUID) (*jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[id]
	if !ok {
		return nil, jobs.ErrNotFound
	}
	cp := *j
	return &cp, nil
}

func (f *fakeJobController) CancelJob(_ context.Context, id uuid.UUID) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[id]
	if !ok {
		return false, jobs.ErrNotFound
	}
	f.cancelledJobs = append(f.cancelledJobs, id)
	j.Status = jobs.StatusCancelled
	return true, nil
}

func (f *fakeJobController) CancelBatch(_ context.Context, batchID uuid.UUID) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelledBatch = append(f.cancelledBatch, batchID)
	count := 0
	for _, j := range f.jobs {
		if j.BatchID != nil && *j.BatchID == batchID && !j.IsTerminal() {
			j.Status = jobs.StatusCancelled
			count++
		}
	}
	return count, nil
}

func (f *fakeJobController) RetryJob(_ context.Context, id uuid.UUID) (*jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[id]
	if !ok {
		return nil, jobs.ErrNotFound
	}
	f.retriedJobs = append(f.retriedJobs, id)
	j.Status = jobs.StatusPending
	j.Error = nil
	j.Attempts = 0
	cp := *j
	return &cp, nil
}

func (f *fakeJobController) RetryBatch(_ context.Context, batchID uuid.UUID) ([]*jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.retriedBatches = append(f.retriedBatches, batchID)
	var retried []*jobs.Job
	for _, j := range f.jobs {
		if j.BatchID != nil && *j.BatchID == batchID && j.Status == jobs.StatusFailed {
			j.Status = jobs.StatusPending
			j.Error = nil
			j.Attempts = 0
			cp := *j
			retried = append(retried, &cp)
		}
	}
	return retried, nil
}

func (f *fakeJobController) CountRunning(_ context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, j := range f.jobs {
		if j.Status == jobs.StatusRunning {
			n++
		}
	}
	return n, nil
}

type fakePipelineController struct {
	mu               sync.Mutex
	backfillBatch    *jobs.JobBatch
	syncCatalogBatch *jobs.JobBatch
	stitchBatch      *jobs.JobBatch
	transcodeBatch   *jobs.JobBatch
	extractLinkBatch *jobs.JobBatch
	importChatBatch     *jobs.JobBatch
	unmuteBatch         *jobs.JobBatch
	computeSignalsBatch *jobs.JobBatch
	triggerErr          error
	lastBackfillReq     BackfillRequest
	lastSyncReq         SyncVODCatalogRequest
	lastVODID           string
	lastLimit           int
	lastArchive         uuid.UUID
	lastFullVOD         bool
	lastForceSignals    bool
	lastBy              string
}

func (f *fakePipelineController) TriggerBackfillBatch(_ context.Context, req BackfillRequest) (*jobs.JobBatch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastBackfillReq = req
	f.lastVODID = req.VODID
	f.lastLimit = req.Limit
	f.lastBy = req.CreatedBy
	if f.triggerErr != nil {
		return nil, f.triggerErr
	}
	return f.backfillBatch, nil
}

func (f *fakePipelineController) TriggerSyncVODCatalogBatch(_ context.Context, req SyncVODCatalogRequest) (*jobs.JobBatch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastSyncReq = req
	f.lastBy = req.CreatedBy
	if f.triggerErr != nil {
		return nil, f.triggerErr
	}
	return f.syncCatalogBatch, nil
}

func (f *fakePipelineController) TriggerStitchBatch(_ context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastArchive = archiveID
	f.lastBy = createdBy
	if f.triggerErr != nil {
		return nil, f.triggerErr
	}
	return f.stitchBatch, nil
}

func (f *fakePipelineController) TriggerTranscodeBatch(_ context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastArchive = archiveID
	f.lastBy = createdBy
	if f.triggerErr != nil {
		return nil, f.triggerErr
	}
	return f.transcodeBatch, nil
}

func (f *fakePipelineController) TriggerExtractLinksBatch(_ context.Context, archiveID uuid.UUID, fullVOD bool, createdBy string) (*jobs.JobBatch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastArchive = archiveID
	f.lastFullVOD = fullVOD
	f.lastBy = createdBy
	if f.triggerErr != nil {
		return nil, f.triggerErr
	}
	return f.extractLinkBatch, nil
}

func (f *fakePipelineController) TriggerImportChatBatch(_ context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastArchive = archiveID
	f.lastBy = createdBy
	if f.triggerErr != nil {
		return nil, f.triggerErr
	}
	return f.importChatBatch, nil
}

func (f *fakePipelineController) TriggerUnmuteBatch(_ context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastArchive = archiveID
	f.lastBy = createdBy
	if f.triggerErr != nil {
		return nil, f.triggerErr
	}
	return f.unmuteBatch, nil
}

func (f *fakePipelineController) TriggerComputeSignalsBatch(_ context.Context, force bool, createdBy string) (*jobs.JobBatch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastForceSignals = force
	f.lastBy = createdBy
	if f.triggerErr != nil {
		return nil, f.triggerErr
	}
	return f.computeSignalsBatch, nil
}

type fakeLinkHelper struct {
	mu          sync.Mutex
	resolveMeta *links.VideoMeta
	resolveThumb string
	resolveStart int
	resolveErr  error
	captureKey  string
	captureErr  error
	resolveCalls int
	captureCalls int
}

func (f *fakeLinkHelper) ResolveYouTubeLink(_ context.Context, _ string) (*links.VideoMeta, string, int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resolveCalls++
	if f.resolveErr != nil {
		return nil, "", 0, f.resolveErr
	}
	return f.resolveMeta, f.resolveThumb, f.resolveStart, nil
}

func (f *fakeLinkHelper) CaptureFrameThumbnail(_ context.Context, _ uuid.UUID, _ int64) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureCalls++
	if f.captureErr != nil {
		return "", f.captureErr
	}
	return f.captureKey, nil
}

func readSSEEvent(t *testing.T, reader *bufio.Reader) (eventName string, data string) {
	t.Helper()
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("readSSEEvent failed: %v", err)
		}
		line = strings.TrimRight(line, "\r\n")
		if strings.HasPrefix(line, ":") {
			continue
		}
		if line == "" {
			if eventName != "" || data != "" {
				return eventName, data
			}
			continue
		}
		if strings.HasPrefix(line, "event: ") {
			eventName = strings.TrimPrefix(line, "event: ")
		} else if strings.HasPrefix(line, "data: ") {
			data = strings.TrimPrefix(line, "data: ")
		}
	}
}

func TestSSEAuthScopeAndStreaming(t *testing.T) {
	_, _, fdb := sampleFixtures()
	mustGrantRole(t, fdb, "shirogopher", db.RoleAdmin)
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{state: LiveState{State: "idle"}}, &fakeTranscode{})
	mustGrantRole(t, fdb, "moduser", db.RoleMod)
	mustGrantRole(t, fdb, "shirogopher", db.RoleAdmin)
	userCookie := mustSessionCookie(t, srv, "viewer1")
	modCookie := mustSessionCookie(t, srv, "moduser")
	adminCookie := mustSessionCookie(t, srv, "shirogopher")

	// 1. Unauthenticated GET /sse?topic=jobs -> 401 (admin topic); public topic=live with nil bus -> 503 (no 401)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/sse?topic=jobs", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /sse?topic=jobs = %d, want 401", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/sse?topic=permissions", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /sse?topic=permissions = %d, want 401", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/sse?topic=live", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unauthenticated GET /sse?topic=live (nil bus) = %d, want 503", rec.Code)
	}

	// 2. Missing or unknown topic -> 400
	req := httptest.NewRequest(http.MethodGet, "/sse?topic=unknown", nil)
	req.AddCookie(userCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid topic GET /sse = %d, want 400", rec.Code)
	}

	// 3. Viewer on topic=jobs and topic=permissions -> 403; mod on topic=permissions -> 403, mod on topic=jobs -> allowed (503 with nil bus)
	for _, topic := range []string{"jobs", "permissions"} {
		req = httptest.NewRequest(http.MethodGet, "/sse?topic="+topic, nil)
		req.AddCookie(userCookie)
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("viewer GET /sse?topic=%s = %d, want 403", topic, rec.Code)
		}
	}
	req = httptest.NewRequest(http.MethodGet, "/sse?topic=permissions", nil)
	req.AddCookie(modCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("mod GET /sse?topic=permissions = %d, want 403", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "/sse?topic=jobs", nil)
	req.AddCookie(modCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("mod GET /sse?topic=jobs (nil bus) = %d, want 503", rec.Code)
	}

	// 4. Nil eventBus -> 503
	req = httptest.NewRequest(http.MethodGet, "/sse?topic=jobs", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("nil eventBus GET /sse = %d, want 503", rec.Code)
	}

	// Construct server with event bus and test live HTTP streaming via httptest.Server
	bus := events.NewBus()
	defer bus.Close()
	srv = newTestServerWithDeps(t, Deps{
		Config:    cfg,
		DB:        fdb,
		Store:     &fakeStore{},
		Quota:     &fakeQuota{freeGiB: 60, minGiB: 15},
		Cutter:    &fakeCutter{},
		Ingest:    &fakeIngest{state: LiveState{State: "idle"}},
		Transcode: &fakeTranscode{},
		EventBus:  bus,
	})
	userCookie = mustSessionCookie(t, srv, "viewer1")
	adminCookie = mustSessionCookie(t, srv, "shirogopher")

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 5. Admin streaming topic=jobs with batch_id scope filtering
	ctxAdmin, cancelAdmin := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelAdmin()
	adminReq, _ := http.NewRequestWithContext(ctxAdmin, http.MethodGet, ts.URL+"/sse?topic=jobs&batch_id=batch-1", nil)
	adminReq.AddCookie(adminCookie)
	adminResp, err := ts.Client().Do(adminReq)
	if err != nil {
		t.Fatalf("admin SSE connect failed: %v", err)
	}
	defer adminResp.Body.Close()

	if adminResp.StatusCode != http.StatusOK {
		t.Fatalf("admin SSE status = %d, want 200", adminResp.StatusCode)
	}
	if ct := adminResp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("Content-Type = %q, want text/event-stream", ct)
	}
	if buf := adminResp.Header.Get("X-Accel-Buffering"); buf != "no" {
		t.Errorf("X-Accel-Buffering = %q, want no", buf)
	}

	adminReader := bufio.NewReader(adminResp.Body)
	firstLine, err := adminReader.ReadString('\n')
	if err != nil || strings.TrimSpace(firstLine) != ": connected" {
		t.Fatalf("expected ': connected' banner, got %q (err=%v)", firstLine, err)
	}

	// Publish mismatched batch (should be filtered out) followed by matching batch
	bus.Publish(events.TopicJobs, events.Event{
		Type:  events.JobProgress,
		Scope: map[string]string{"batch_id": "batch-other"},
		Data:  map[string]any{"job_id": "ignored"},
	})
	bus.Publish(events.TopicJobs, events.Event{
		Type:  events.JobProgress,
		Scope: map[string]string{"batch_id": "batch-1", "job_id": "job-42"},
		Data:  map[string]any{"job_id": "job-42", "progress": map[string]any{"pct": 65}},
	})

	evtName, evtData := readSSEEvent(t, adminReader)
	if evtName != events.JobProgress {
		t.Errorf("admin SSE event = %q, want %q", evtName, events.JobProgress)
	}
	if !strings.Contains(evtData, `"job-42"`) || strings.Contains(evtData, `"ignored"`) {
		t.Errorf("admin SSE unexpected data: %s", evtData)
	}
	cancelAdmin()

	// 6. Regular user streaming topic=clips with clip_id scope & UserID filtering
	ctxUser, cancelUser := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelUser()
	userReq, _ := http.NewRequestWithContext(ctxUser, http.MethodGet, ts.URL+"/sse?topic=clips&clip_id=clip-99", nil)
	userReq.AddCookie(userCookie)
	userResp, err := ts.Client().Do(userReq)
	if err != nil {
		t.Fatalf("user SSE connect failed: %v", err)
	}
	defer userResp.Body.Close()

	if userResp.StatusCode != http.StatusOK {
		t.Fatalf("user SSE status = %d, want 200", userResp.StatusCode)
	}
	userReader := bufio.NewReader(userResp.Body)
	firstLine, err = userReader.ReadString('\n')
	if err != nil || strings.TrimSpace(firstLine) != ": connected" {
		t.Fatalf("expected ': connected' banner for user, got %q (err=%v)", firstLine, err)
	}

	// Event for a different user must be skipped; event for viewer1 must arrive.
	bus.Publish(events.TopicClips, events.Event{
		Type:   events.ClipStatusChanged,
		Scope:  map[string]string{"clip_id": "clip-99"},
		UserID: "someone_else",
		Data:   map[string]any{"status": "secret"},
	})
	bus.Publish(events.TopicClips, events.Event{
		Type:   events.ClipStatusChanged,
		Scope:  map[string]string{"clip_id": "clip-99"},
		UserID: "viewer1",
		Data:   map[string]any{"clip_id": "clip-99", "status": "ready"},
	})

	evtName, evtData = readSSEEvent(t, userReader)
	if evtName != events.ClipStatusChanged || !strings.Contains(evtData, `"ready"`) || strings.Contains(evtData, `"secret"`) {
		t.Errorf("user SSE unexpected event=%q data=%s", evtName, evtData)
	}
}

func TestAdminDAGBatchesAndPipelineActions(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	batchID := uuid.MustParse("11111111-1111-4111-8111-111111111111")
	jobRootID := uuid.MustParse("22222222-2222-4222-8222-222222222222")
	jobChildID := uuid.MustParse("33333333-3333-4333-8333-333333333333")
	jobFailedID := uuid.MustParse("44444444-4444-4444-8444-444444444444")

	now := time.Date(2026, 12, 15, 20, 0, 0, 0, time.UTC)
	errMsg := "ffmpeg exited with code 1"
	errClass := jobs.ErrClassTransient
	workerID := "worker:transcode:1"

	fjc := &fakeJobController{
		batches: map[uuid.UUID]*jobs.JobBatch{
			batchID: {
				ID:        batchID,
				Name:      "Post-Live Pipeline",
				ArchiveID: &archID,
				CreatedBy: "shirogopher",
				CreatedAt: now,
			},
		},
		jobs: map[uuid.UUID]*jobs.Job{
			// Insert child before root to verify topological sort puts root first.
			jobChildID: {
				ID:         jobChildID,
				BatchID:    &batchID,
				ArchiveID:  &archID,
				JobType:    jobs.TypeTranscodeAV1,
				Label:      "AV1 Transcode",
				Status:     jobs.StatusRunning,
				Progress:   &jobs.JobProgress{Current: 45, Total: 100, Pct: 45, Message: "Encoding chunk 45/100"},
				WorkerID:   &workerID,
				Attempts:   1,
				MaxRetries: 3,
				DependsOn:  []uuid.UUID{jobRootID},
				ClaimedAt:  &now,
				CreatedAt:  now.Add(time.Second),
			},
			jobRootID: {
				ID:          jobRootID,
				BatchID:     &batchID,
				ArchiveID:   &archID,
				JobType:     jobs.TypeReconcileVOD,
				Label:       "Reconcile VOD",
				Status:      jobs.StatusCompleted,
				Progress:    &jobs.JobProgress{Current: 1, Total: 1, Pct: 100, Message: "Reconciled"},
				Attempts:    1,
				MaxRetries:  3,
				CompletedAt: &now,
				CreatedAt:   now,
			},
			jobFailedID: {
				ID:         jobFailedID,
				BatchID:    &batchID,
				ArchiveID:  &archID,
				JobType:    jobs.TypeGenerateSprites,
				Label:      "Generate Sprites",
				Status:     jobs.StatusFailed,
				Error:      &errMsg,
				ErrorClass: &errClass,
				Attempts:   3,
				MaxRetries: 3,
				DependsOn:  []uuid.UUID{jobRootID},
				CreatedAt:  now.Add(2 * time.Second),
			},
		},
	}

	stitchBatch := &jobs.JobBatch{ID: uuid.New(), Name: "Stitch Gaps", ArchiveID: &archID, CreatedBy: "shirogopher", CreatedAt: now}
	backfillBatch := &jobs.JobBatch{ID: uuid.New(), Name: "Backfill VOD 999", CreatedBy: "shirogopher", CreatedAt: now}
	transcodeBatch := &jobs.JobBatch{ID: uuid.New(), Name: "Retry AV1", ArchiveID: &archID, CreatedBy: "shirogopher", CreatedAt: now}
	fpc := &fakePipelineController{
		stitchBatch:    stitchBatch,
		backfillBatch:  backfillBatch,
		transcodeBatch: transcodeBatch,
	}

	srv := newTestServerWithDeps(t, Deps{
		Config:    cfg,
		DB:        fdb,
		Store:     &fakeStore{},
		Quota:     &fakeQuota{freeGiB: 55, minGiB: 15},
		Cutter:    &fakeCutter{},
		Ingest:    &fakeIngest{state: LiveState{State: "idle"}},
		Transcode: &fakeTranscode{},
		Jobs:      fjc,
		Pipeline:  fpc,
	})
	mustGrantRole(t, fdb, "shirogopher", db.RoleAdmin)

	adminCookie := mustSessionCookie(t, srv, "shirogopher")
	adminReq := func(method, target string, body io.Reader) *http.Request {
		r := httptest.NewRequest(method, target, body)
		if method != http.MethodGet && method != http.MethodHead {
			r.Header.Set("Sec-Fetch-Site", "same-origin")
		}
		r.AddCookie(adminCookie)
		return r
	}

	// 1. GET /admin shows permissions panel, Jobs nav tab, SSE hooks, and Stitch Gaps form (batches moved to /jobs)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodGet, "/admin", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /admin status = %d, want 200", rec.Code)
	}
	adminBody := rec.Body.String()
	for _, want := range []string{
		`sse-connect="/sse?topic=jobs,archives,links,clips,live,permissions"`,
		`href="/jobs"`,
		"Stitch Archive Gaps",
		`id="admin-permissions-panel"`,
		`id="admin-permissions-lists"`,
		`id="admin-archive-manage-panel"`,
		`id="admin-failed-archives-panel"`,
	} {
		if !strings.Contains(adminBody, want) {
			t.Errorf("GET /admin missing %q", want)
		}
	}
	if strings.Count(adminBody, "sse-connect=") != 1 {
		t.Errorf("GET /admin should open exactly 1 SSE connection, got %d", strings.Count(adminBody, "sse-connect="))
	}
	for _, unwanted := range []string{`id="admin-metrics-panel"`, `id="admin-batches-panel"`} {
		if strings.Contains(adminBody, unwanted) {
			t.Errorf("GET /admin should not contain removed %s", unwanted)
		}
	}

	// 1b. GET /jobs renders clickable batch cards with 0-JS HTMX status filters (All / Active / Failed)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodGet, "/jobs", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /jobs status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	jobsBody := rec.Body.String()
	for _, want := range []string{
		`sse-connect="/sse?topic=live,jobs"`,
		`id="jobs-batches-panel"`,
		"Post-Live Pipeline",
		"/jobs/batch/" + batchID.String(),
		`href="/jobs?filter=active"`,
		`href="/jobs?filter=failed"`,
	} {
		if !strings.Contains(jobsBody, want) {
			t.Errorf("GET /jobs missing %q", want)
		}
	}
	if strings.Count(jobsBody, "sse-connect=") != 1 {
		t.Errorf("GET /jobs should open exactly 1 SSE connection, got %d", strings.Count(jobsBody, "sse-connect="))
	}

	// Filter query param works on /jobs/partials/batches
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodGet, "/jobs/partials/batches?filter=failed", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Post-Live Pipeline") {
		t.Fatalf("GET /jobs/partials/batches?filter=failed status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 2. GET /jobs/batch/{id} renders compact job rows in insertion order with progress bar only on running jobs
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodGet, "/jobs/batch/"+batchID.String(), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /jobs/batch/{id} status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	batchBody := rec.Body.String()
	if !strings.Contains(batchBody, `sse-connect="/sse?topic=live,jobs&amp;batch_id=`+batchID.String()+`"`) {
		t.Errorf("batch detail missing scoped SSE connect")
	}
	if strings.Count(batchBody, "sse-connect=") != 1 {
		t.Errorf("GET /jobs/batch/{id} should open exactly 1 SSE connection, got %d", strings.Count(batchBody, "sse-connect="))
	}
	if !strings.Contains(batchBody, `sse:job.progress throttle:1s`) {
		t.Errorf("batch detail missing HTMX sse:job.progress throttle trigger")
	}
	if !strings.Contains(batchBody, `hx-confirm="Cancel all remaining jobs in this batch?"`) {
		t.Errorf("batch detail missing hx-confirm on Cancel All")
	}
	if !strings.Contains(batchBody, errMsg) {
		t.Errorf("batch detail missing failed job error message")
	}
	if strings.Count(batchBody, `<progress class="job-row-progress"`) != 1 {
		t.Errorf("batch detail should render <progress> only for the 1 running job, got %d", strings.Count(batchBody, `<progress class="job-row-progress"`))
	}
	for _, unwanted := range []string{`data-sse-job-progress`, "DAG Execution Steps", "Topological order", "Batch JSON"} {
		if strings.Contains(batchBody, unwanted) {
			t.Errorf("batch detail should not render removed %q", unwanted)
		}
	}
	// Verify insertion order (CreatedAt ASC): root (t+0) before child (t+1s) before failed (t+2s)
	rootIdx := strings.Index(batchBody, `data-job-row="`+jobRootID.String()+`"`)
	childIdx := strings.Index(batchBody, `data-job-row="`+jobChildID.String()+`"`)
	failedIdx := strings.Index(batchBody, `data-job-row="`+jobFailedID.String()+`"`)
	if rootIdx < 0 || childIdx < 0 || failedIdx < 0 || !(rootIdx < childIdx && childIdx < failedIdx) {
		t.Errorf("jobs not in insertion order: rootIdx=%d childIdx=%d failedIdx=%d", rootIdx, childIdx, failedIdx)
	}

	// 3. Jobs & Admin HTMX partials (including HTMX-driven archive management controls)
	for _, path := range []string{
		"/jobs/partials/batches",
		"/jobs/batch/" + batchID.String() + "/partials/jobs",
		"/admin/partials/permissions",
		"/admin/partials/failed-archives",
		"/admin/partials/manage-archive",
		"/admin/partials/manage-archive?archive_id=" + archID.String(),
		"/admin/partials/archive-options?q=Games",
	} {
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, adminReq(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "<!DOCTYPE html>") {
			t.Errorf("GET %s failed: status=%d", path, rec.Code)
		}
	}
	for _, removed := range []string{"/admin/partials/metrics", "/admin/partials/batches", "/admin/batches/" + batchID.String()} {
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, adminReq(http.MethodGet, removed, nil))
		if rec.Code != http.StatusNotFound {
			t.Errorf("removed GET %s status = %d, want 404", removed, rec.Code)
		}
	}

	// 4. JSON API: GET /api/batches & GET /api/batches/{id}/jobs
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodGet, "/api/batches", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), batchID.String()) {
		t.Fatalf("GET /api/batches failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodGet, "/api/batches/"+batchID.String()+"/jobs", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), jobChildID.String()) {
		t.Fatalf("GET /api/batches/{id}/jobs failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 5. POST /admin/stitch (form field) returns clickable link to /jobs/batch/{id}
	stitchForm := url.Values{"archive_id": {archID.String()}}
	req := adminReq(http.MethodPost, "/admin/stitch", strings.NewReader(stitchForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "/jobs/batch/"+stitchBatch.ID.String()) {
		t.Fatalf("POST /admin/stitch failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if fpc.lastArchive != archID || fpc.lastBy != "shirogopher" {
		t.Errorf("TriggerStitchBatch called with archive=%s by=%q", fpc.lastArchive, fpc.lastBy)
	}

	// 6. POST /admin/backfill with pipeline returns clickable link to /jobs/batch/{id}
	bfForm := url.Values{"vod_id": {"999"}, "limit": {"2"}}
	req = adminReq(http.MethodPost, "/admin/backfill", strings.NewReader(bfForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "/jobs/batch/"+backfillBatch.ID.String()) {
		t.Fatalf("POST /admin/backfill with pipeline failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 7. POST /admin/transcode/{id}/retry with pipeline returns clickable link to /jobs/batch/{id}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodPost, "/admin/transcode/"+archID.String()+"/retry", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "/jobs/batch/"+transcodeBatch.ID.String()) {
		t.Fatalf("POST /admin/transcode/retry with pipeline failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 7b. POST /admin/unmute (bulk) and POST /admin/archives/{id}/unmute (single) + buttons on /admin
	unmuteBatch := &jobs.JobBatch{ID: uuid.New(), Name: "Unmute Muted VODs", CreatedBy: "shirogopher", CreatedAt: now}
	fpc.unmuteBatch = unmuteBatch

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodGet, "/admin", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `hx-post="/admin/unmute"`) {
		t.Fatalf("GET /admin missing Unmute Muted VODs button: status=%d", rec.Code)
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodGet, "/admin/partials/manage-archive?archive_id="+archID.String(), nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `hx-post="/admin/archives/`+archID.String()+`/unmute"`) {
		t.Fatalf("manage-archive partial missing Unmute Audio button: status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodPost, "/admin/unmute", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "/jobs/batch/"+unmuteBatch.ID.String()) {
		t.Fatalf("POST /admin/unmute failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if fpc.lastArchive != uuid.Nil || fpc.lastBy != "shirogopher" {
		t.Errorf("TriggerUnmuteBatch(bulk) called with archive=%s by=%q", fpc.lastArchive, fpc.lastBy)
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodPost, "/admin/archives/"+archID.String()+"/unmute", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "/jobs/batch/"+unmuteBatch.ID.String()) {
		t.Fatalf("POST /admin/archives/{id}/unmute failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if fpc.lastArchive != archID || fpc.lastBy != "shirogopher" {
		t.Errorf("TriggerUnmuteBatch(single) called with archive=%s by=%q", fpc.lastArchive, fpc.lastBy)
	}

	fpc.triggerErr = ErrNoUnmuteCandidates
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodPost, "/admin/unmute", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "No ready AV1 archives currently have muted audio.") {
		t.Fatalf("POST /admin/unmute empty error notice mismatch: status=%d body=%s", rec.Code, rec.Body.String())
	}
	fpc.triggerErr = nil

	// 8. POST /jobs/{id}/retry & cancel (HTMX targeting batch-jobs-panel)
	req = adminReq(http.MethodPost, "/jobs/"+jobFailedID.String()+"/retry", nil)
	req.Header.Set("HX-Request", "true")
	req.Header.Set("HX-Target", "batch-jobs-panel")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `id="batch-jobs-panel"`) || len(fjc.retriedJobs) != 1 {
		t.Fatalf("POST /jobs/{id}/retry failed: status=%d retried=%d", rec.Code, len(fjc.retriedJobs))
	}

	req = adminReq(http.MethodPost, "/jobs/"+jobChildID.String()+"/cancel", nil)
	req.Header.Set("HX-Request", "true")
	req.Header.Set("HX-Target", "batch-jobs-panel")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `id="batch-jobs-panel"`) || len(fjc.cancelledJobs) != 1 {
		t.Fatalf("POST /jobs/{id}/cancel failed: status=%d cancelled=%d", rec.Code, len(fjc.cancelledJobs))
	}

	// 9. POST /jobs/batch/{id}/cancel and /retry
	req = adminReq(http.MethodPost, "/jobs/batch/"+batchID.String()+"/cancel", nil)
	req.Header.Set("HX-Request", "true")
	req.Header.Set("HX-Target", "batch-jobs-panel")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || len(fjc.cancelledBatch) != 1 {
		t.Fatalf("POST /jobs/batch/{id}/cancel failed: status=%d cancelled=%d", rec.Code, len(fjc.cancelledBatch))
	}

	// Mark failed again so RetryBatch exercises JSON response too
	fjc.jobs[jobFailedID].Status = jobs.StatusFailed
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq(http.MethodPost, "/jobs/batch/"+batchID.String()+"/retry", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"retried":1`) {
		t.Fatalf("POST /jobs/batch/{id}/retry JSON failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 10. Mod read-only access to /jobs & /api/batches, no action controls in HTML, 403 on all mutations; viewer gets 403 on all.
	fjc.jobs[jobChildID].Status = jobs.StatusRunning
	fjc.jobs[jobFailedID].Status = jobs.StatusFailed
	mustGrantRole(t, fdb, "jobsmod", db.RoleMod)
	modCookie := mustSessionCookie(t, srv, "jobsmod")
	viewerCookie := mustSessionCookie(t, srv, "jobsviewer")
	asCookie := func(c *http.Cookie, method, target string) *http.Request {
		r := httptest.NewRequest(method, target, nil)
		if method != http.MethodGet && method != http.MethodHead {
			r.Header.Set("Sec-Fetch-Site", "same-origin")
		}
		r.AddCookie(c)
		return r
	}

	for _, path := range []string{
		"/jobs",
		"/jobs/partials/batches",
		"/jobs/batch/" + batchID.String(),
		"/jobs/batch/" + batchID.String() + "/partials/jobs",
		"/api/batches",
		"/api/batches/" + batchID.String() + "/jobs",
	} {
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, asCookie(modCookie, http.MethodGet, path))
		if rec.Code != http.StatusOK {
			t.Fatalf("mod GET %s = %d, want 200 (body: %s)", path, rec.Code, rec.Body.String())
		}
		if path == "/jobs" {
			body := rec.Body.String()
			if !strings.Contains(body, `href="/jobs"`) || strings.Contains(body, "Admin Page") {
				t.Errorf("mod GET /jobs sidebar mismatch (has /jobs=%v has Admin Page=%v)", strings.Contains(body, `href="/jobs"`), strings.Contains(body, "Admin Page"))
			}
		}
		if path == "/jobs/batch/"+batchID.String() || path == "/jobs/batch/"+batchID.String()+"/partials/jobs" {
			body := rec.Body.String()
			if !strings.Contains(body, `data-job-row="`+jobFailedID.String()+`"`) {
				t.Errorf("mod GET %s missing job rows", path)
			}
			for _, forbidden := range []string{`jobs-summary-actions`, "Retry Failed", "Cancel All", `/retry"`, `/cancel"`} {
				if strings.Contains(body, forbidden) {
					t.Errorf("mod GET %s must not render action control %q", path, forbidden)
				}
			}
		}

		// Viewer gets 403 on all read-only jobs routes too.
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, asCookie(viewerCookie, http.MethodGet, path))
		if rec.Code != http.StatusForbidden {
			t.Errorf("viewer GET %s = %d, want 403", path, rec.Code)
		}
	}

	prevRetriedJobs, prevCancelledJobs, prevCancelledBatch := len(fjc.retriedJobs), len(fjc.cancelledJobs), len(fjc.cancelledBatch)
	for _, actionPath := range []string{
		"/jobs/batch/" + batchID.String() + "/retry",
		"/jobs/batch/" + batchID.String() + "/cancel",
		"/jobs/" + jobFailedID.String() + "/retry",
		"/jobs/" + jobChildID.String() + "/cancel",
	} {
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, asCookie(modCookie, http.MethodPost, actionPath))
		if rec.Code != http.StatusForbidden {
			t.Errorf("mod POST %s = %d, want 403", actionPath, rec.Code)
		}
	}
	if len(fjc.retriedJobs) != prevRetriedJobs || len(fjc.cancelledJobs) != prevCancelledJobs || len(fjc.cancelledBatch) != prevCancelledBatch {
		t.Errorf("mod POST requests mutated job controller state")
	}
}

func TestLinksFeedAndVODSegmentFocusMode(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	ytLinkID := uuid.MustParse("aaaa1111-1111-4111-8111-111111111111")
	customLinkID := uuid.MustParse("bbbb2222-2222-4222-8222-222222222222")

	_, _ = fdb.CreateArchiveLink(context.Background(), db.ArchiveLink{
		ID:           ytLinkID,
		ArchiveID:    archID,
		Kind:         db.LinkKindYouTube,
		Source:       db.LinkSourceAuto,
		YouTubeID:    "dQw4w9WgXcQ",
		URL:          "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
		Title:        "Daily Dose of Internet",
		ChannelName:  "DailyDose",
		ThumbnailKey: "assets/yt/dQw4w9WgXcQ.jpg",
		StartMS:      120_000,
		EndMS:        269_000,
		WatchedMS:    149_000,
		YTDurationMS: 300_000,
	})
	_, _ = fdb.CreateArchiveLink(context.Background(), db.ArchiveLink{
		ID:        customLinkID,
		ArchiveID: archID,
		Kind:      db.LinkKindCustom,
		Source:    db.LinkSourceManual,
		Title:     "Summer Game Fest Showcase",
		Tag:       "Showcase",
		StartMS:   600_000,
		EndMS:     900_000,
		WatchedMS: 300_000,
	})

	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{state: LiveState{State: "idle"}}, &fakeTranscode{})
	mustGrantRole(t, fdb, "moduser", db.RoleMod)
	mustGrantRole(t, fdb, "shirogopher", db.RoleAdmin)
	userCookie := mustSessionCookie(t, srv, "viewer1")
	modCookie := mustSessionCookie(t, srv, "moduser")
	adminCookie := mustSessionCookie(t, srv, "shirogopher")

	// 1. Unauthenticated GET /links -> public 200 OK with links feed and Login button
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/links", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Daily Dose of Internet") {
		t.Fatalf("unauthenticated GET /links = %d, want 200 public links feed", rec.Code)
	}

	// 2. Full page GET /links for regular viewer
	req := httptest.NewRequest(http.MethodGet, "/links", nil)
	req.AddCookie(userCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /links status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`class="side-tab tab-active" href="/links"`,
		"Daily Dose of Internet",
		"Summer Game Fest Showcase",
		"DailyDose",
		"Showcase",
		"/vod/" + archID.String() + "?link=" + ytLinkID.String(),
		"Watch Reaction",
		"https://www.youtube.com/watch?v=dQw4w9WgXcQ",
		"02:29 / 05:00",
		"Watched 05:00",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("GET /links missing %q", want)
		}
	}
	if strings.Contains(body, "link-card-delete") {
		t.Errorf("non-admin GET /links should not render delete button")
	}

	// 3. HTMX partial GET /links?q=Daily&kind=youtube as Mod renders delete button targeting /mod/segments/
	req = httptest.NewRequest(http.MethodGet, "/links?q=Daily&kind=youtube", nil)
	req.Header.Set("HX-Request", "true")
	req.AddCookie(modCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("HTMX GET /links status = %d, want 200", rec.Code)
	}
	partialBody := rec.Body.String()
	if strings.Contains(partialBody, "<!DOCTYPE html>") {
		t.Errorf("HTMX GET /links returned full HTML document")
	}
	if !strings.Contains(partialBody, "Daily Dose of Internet") || strings.Contains(partialBody, "Summer Game Fest Showcase") {
		t.Errorf("HTMX GET /links filter mismatch: %s", partialBody)
	}
	if !strings.Contains(partialBody, "link-card-delete") || !strings.Contains(partialBody, "/mod/segments/") {
		t.Errorf("mod HTMX GET /links should render delete button targeting /mod/segments/")
	}

	// 4. GET /vod/{id}?link=<ytLinkID> renders Option C Segment Focus Bar & links JSON (and Mod sees + Add Custom Segment)
	req = httptest.NewRequest(http.MethodGet, "/vod/"+archID.String()+"?link="+ytLinkID.String(), nil)
	req.AddCookie(modCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vod/{id}?link= status = %d, want 200", rec.Code)
	}
	vodBody := rec.Body.String()
	for _, want := range []string{
		`id="segment-focus-bar" class="segment-focus-bar" role="region"`,
		`id="btn-exit-segment-focus"`,
		`Full VOD`,
		`"activeLinkId":"` + ytLinkID.String() + `"`,
		`"links":[`,
		`Links &amp; Segments (2)`,
		`+ Add Custom Segment`,
		`action="/mod/segments"`,
		`data-fill-current-time="seg-start-time"`,
	} {
		if !strings.Contains(vodBody, want) {
			t.Errorf("GET /vod/{id}?link= missing %q", want)
		}
	}
	// Admin also sees + Add Custom Segment on /vod/{id}
	req = httptest.NewRequest(http.MethodGet, "/vod/"+archID.String(), nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "+ Add Custom Segment") {
		t.Errorf("admin GET /vod/{id} should also render + Add Custom Segment")
	}

	// 5. GET /vod/{id} without ?link= keeps #segment-focus-bar hidden and hides admin form for viewer
	req = httptest.NewRequest(http.MethodGet, "/vod/"+archID.String(), nil)
	req.AddCookie(userCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vod/{id} status = %d, want 200", rec.Code)
	}
	vodPlain := rec.Body.String()
	if !strings.Contains(vodPlain, `id="segment-focus-bar" class="segment-focus-bar" hidden`) {
		t.Errorf("GET /vod/{id} without ?link= should render #segment-focus-bar hidden")
	}
	if strings.Contains(vodPlain, "+ Add Custom Segment") {
		t.Errorf("non-admin GET /vod/{id} should not render + Add Custom Segment")
	}
}

func TestModLinksWarningsAndCustomSegments(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	fdb.archives[archID].LinksScanStatus = db.LinksScanWarning
	fdb.archives[archID].LinksScanWarning = "0 YouTube links detected in 45m Just Chatting segment"

	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	rescanBatch := &jobs.JobBatch{ID: uuid.New(), Name: "Extract Links", ArchiveID: &archID, CreatedBy: "shirogopher", CreatedAt: time.Now().UTC()}
	fpc := &fakePipelineController{extractLinkBatch: rescanBatch}
	flh := &fakeLinkHelper{
		resolveMeta: &links.VideoMeta{
			ID:          "abc123XYZ90",
			Title:       "Resolved YouTube Video",
			ChannelName: "CoolChannel",
			ChannelURL:  "https://www.youtube.com/channel/UC123",
			DurationMS:  420_000,
			Verified:    true,
		},
		resolveThumb: "assets/yt/abc123XYZ90.jpg",
		resolveStart: 30,
		captureKey:   "archives/" + archID.String() + "/links/custom_frame.jpg",
	}

	srv := newTestServerWithDeps(t, Deps{
		Config:     cfg,
		DB:         fdb,
		Store:      &fakeStore{},
		Quota:      &fakeQuota{freeGiB: 60, minGiB: 15},
		Cutter:     &fakeCutter{},
		Ingest:     &fakeIngest{state: LiveState{State: "idle"}},
		Transcode:  &fakeTranscode{},
		Pipeline:   fpc,
		LinkHelper: flh,
	})
	mustGrantRole(t, fdb, "moduser", db.RoleMod)
	mustGrantRole(t, fdb, "shirogopher", db.RoleAdmin)

	viewerCookie := mustSessionCookie(t, srv, "viewer1")
	modCookie := mustSessionCookie(t, srv, "moduser")
	adminCookie := mustSessionCookie(t, srv, "shirogopher")

	modReq := func(method, target string, body io.Reader) *http.Request {
		r := httptest.NewRequest(method, target, body)
		if method != http.MethodGet && method != http.MethodHead {
			r.Header.Set("Sec-Fetch-Site", "same-origin")
		}
		r.AddCookie(modCookie)
		return r
	}
	adminReq := func(method, target string, body io.Reader) *http.Request {
		r := httptest.NewRequest(method, target, body)
		if method != http.MethodGet && method != http.MethodHead {
			r.Header.Set("Sec-Fetch-Site", "same-origin")
		}
		r.AddCookie(adminCookie)
		return r
	}

	// 0. Regular viewer gets 403 on GET /mod and POST /mod/segments
	vReq := httptest.NewRequest(http.MethodGet, "/mod", nil)
	vReq.AddCookie(viewerCookie)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, vReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer GET /mod status = %d, want 403", rec.Code)
	}

	// 1. GET /mod renders Link Extraction Warnings & Add Custom Segment panels for Mod (and Admin)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, modReq(http.MethodGet, "/mod", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("mod GET /mod status = %d, want 200", rec.Code)
	}
	modBody := rec.Body.String()
	for _, want := range []string{
		"Mod Page",
		"Link Extraction Warnings (1)",
		"0 YouTube links detected in 45m Just Chatting segment",
		"/mod/links/" + archID.String() + "/dismiss",
		"/mod/links/" + archID.String() + "/rescan",
		"Full VOD Scan",
		"Add Custom Segment",
		`action="/mod/segments"`,
		`sse-connect="/sse?topic=live,archives,links"`,
	} {
		if !strings.Contains(modBody, want) {
			t.Errorf("GET /mod missing %q", want)
		}
	}
	if strings.Contains(modBody, `href="/admin"`) {
		t.Errorf("non-admin Mod sidebar should not link to /admin")
	}

	// 2. POST /mod/links/{id}/dismiss sets dismissed status & clears warning (as Mod)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, modReq(http.MethodPost, "/mod/links/"+archID.String()+"/dismiss", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Marked OK") {
		t.Fatalf("POST /mod/links/{id}/dismiss failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if fdb.archives[archID].LinksScanStatus != db.LinksScanDismissed || fdb.archives[archID].LinksScanWarning != "" {
		t.Errorf("archive links scan status = %q warning = %q, want dismissed & empty",
			fdb.archives[archID].LinksScanStatus, fdb.archives[archID].LinksScanWarning)
	}

	// 3. POST /mod/links/{id}/rescan — Mod gets plain notice without admin-only batch link; Admin gets batch link
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, modReq(http.MethodPost, "/mod/links/"+archID.String()+"/rescan", nil))
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "/jobs/batch/") {
		t.Fatalf("mod POST /mod/links/{id}/rescan unexpected: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if fpc.lastArchive != archID || fpc.lastFullVOD || fpc.lastBy != "moduser" {
		t.Errorf("TriggerExtractLinksBatch got archive=%s fullVOD=%v by=%q", fpc.lastArchive, fpc.lastFullVOD, fpc.lastBy)
	}

	fullForm := url.Values{"full_vod": {"1"}}
	req := adminReq(http.MethodPost, "/mod/links/"+archID.String()+"/rescan", strings.NewReader(fullForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !fpc.lastFullVOD || !strings.Contains(rec.Body.String(), "/jobs/batch/"+rescanBatch.ID.String()) {
		t.Fatalf("admin POST /mod/links/{id}/rescan full_vod=1 failed: status=%d fullVOD=%v body=%s", rec.Code, fpc.lastFullVOD, rec.Body.String())
	}

	// 4. POST /mod/segments — custom segment with frame thumbnail capture (as Mod)
	customForm := url.Values{
		"archive_id": {archID.String()},
		"title":      {"GTA RP Heist"},
		"tag":        {"Highlight"},
		"start_time": {"01:00"},
		"end_time":   {"00:05:30"},
	}
	req = modReq(http.MethodPost, "/mod/segments", strings.NewReader(customForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "/vod/"+archID.String()+"?link=") {
		t.Fatalf("POST /mod/segments custom failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if flh.captureCalls != 1 {
		t.Errorf("expected 1 CaptureFrameThumbnail call, got %d", flh.captureCalls)
	}

	// 5. POST /mod/segments — YouTube URL with empty title resolves metadata automatically (as Admin)
	ytForm := url.Values{
		"archive_id": {archID.String()},
		"url":        {"https://youtu.be/abc123XYZ90?t=30"},
		"start_time": {"600"},
		"end_time":   {"900"},
	}
	req = adminReq(http.MethodPost, "/mod/segments", strings.NewReader(ytForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Resolved YouTube Video") {
		t.Fatalf("POST /mod/segments youtube failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if flh.resolveCalls != 1 {
		t.Errorf("expected 1 ResolveYouTubeLink call, got %d", flh.resolveCalls)
	}

	allLinks, _ := fdb.ListArchiveLinks(context.Background(), archID)
	if len(allLinks) != 2 {
		t.Fatalf("expected 2 created segments, got %d", len(allLinks))
	}
	if allLinks[0].Kind != db.LinkKindCustom || allLinks[0].Source != db.LinkSourceManual || allLinks[0].ThumbnailKey != flh.captureKey {
		t.Errorf("unexpected custom segment: %+v", allLinks[0])
	}
	if allLinks[1].Kind != db.LinkKindYouTube || allLinks[1].Source != db.LinkSourceManual || allLinks[1].YouTubeID != "abc123XYZ90" || allLinks[1].ChannelName != "CoolChannel" || allLinks[1].YTDurationMS != 420_000 || allLinks[1].YTStartSec != 30 {
		t.Errorf("unexpected resolved YouTube segment: %+v", allLinks[1])
	}

	// 6. Validation errors: end <= start & end > duration
	badRange := url.Values{
		"archive_id": {archID.String()},
		"title":      {"Bad"},
		"start_time": {"00:05:00"},
		"end_time":   {"00:02:00"},
	}
	req = modReq(http.MethodPost, "/mod/segments", strings.NewReader(badRange.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("POST /mod/segments end<=start status = %d, want 400", rec.Code)
	}

	exceedRange := url.Values{
		"archive_id": {archID.String()},
		"title":      {"Too Long"},
		"start_time": {"00:01:00"},
		"end_time":   {"10:00:00"},
	}
	req = modReq(http.MethodPost, "/mod/segments", strings.NewReader(exceedRange.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("POST /mod/segments end>duration status = %d, want 400", rec.Code)
	}

	// 7. POST /mod/segments/{id}/delete (HTMX empty body removal + 404 on second delete)
	delID := allLinks[0].ID
	req = modReq(http.MethodPost, "/mod/segments/"+delID.String()+"/delete", nil)
	req.Header.Set("HX-Request", "true")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("HTMX POST /mod/segments/{id}/delete failed: status=%d body=%q", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, modReq(http.MethodPost, "/mod/segments/"+delID.String()+"/delete", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("second delete status = %d, want 404", rec.Code)
	}
}

func TestPublicMetricsPage(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	ingest := &fakeIngest{
		state: LiveState{
			State:       "recording",
			ArchiveID:   archID.String(),
			Title:       "Forsen Live",
			GameName:    "Just Chatting",
			ViewerCount: 11420,
			DurationMS:  5_400_000,
		},
	}

	// 1. Unauthenticated GET /metrics without GrafanaDashboardURL -> 200 OK, sidebar nav, clean empty state, ZERO duplicate telemetry strip.
	cfgNoGrafana := config.Defaults()
	cfgNoGrafana.SessionSecret = "test-session-secret-0123456789abcdef"
	srvNoGrafana := newTestServer(t, cfgNoGrafana, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, ingest, &fakeTranscode{})

	rec := httptest.NewRecorder()
	srvNoGrafana.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("unauthenticated GET /metrics status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`id="tabs"`,
		"Grafana dashboard is not configured yet",
		`href="/login"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("unauthenticated GET /metrics (no grafana) missing %q", want)
		}
	}
	for _, forbidden := range []string{
		`id="grafana-metrics-frame"`,
		`id="metrics-telemetry-strip"`,
		"/partials/metrics-strip",
		"/sse?topic=metrics",
		"VODs Archived",
	} {
		if strings.Contains(body, forbidden) {
			t.Errorf("GET /metrics (no grafana) must not contain %q", forbidden)
		}
	}

	// 2. Unauthenticated GET /metrics WITH GrafanaDashboardURL -> 200 OK + Grafana iframe ONLY.
	cfgWithGrafana := config.Defaults()
	cfgWithGrafana.SessionSecret = "test-session-secret-0123456789abcdef"
	cfgWithGrafana.GrafanaDashboardURL = "https://forsen.fun/grafana/public-dashboards/baj-vods-uid"
	srvWithGrafana := newTestServer(t, cfgWithGrafana, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, ingest, &fakeTranscode{})

	rec = httptest.NewRecorder()
	srvWithGrafana.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("unauthenticated GET /metrics (with grafana) status = %d, want 200", rec.Code)
	}
	body = rec.Body.String()
	if !strings.Contains(body, `id="grafana-metrics-frame"`) ||
		!strings.Contains(body, `src="https://forsen.fun/grafana/public-dashboards/baj-vods-uid"`) ||
		!strings.Contains(body, "Open in Grafana") {
		t.Fatalf("GET /metrics with GrafanaDashboardURL should render Grafana iframe & link, got snippet: %s", body[max(0, len(body)-600):])
	}
	if strings.Contains(body, `id="metrics-telemetry-strip"`) || strings.Contains(body, "VODs Archived") {
		t.Error("GET /metrics must not render duplicated UI telemetry strip")
	}

	lightReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	lightReq.AddCookie(&http.Cookie{Name: "theme", Value: "light"})
	rec = httptest.NewRecorder()
	srvWithGrafana.ServeHTTP(rec, lightReq)
	if !strings.Contains(rec.Body.String(), `src="https://forsen.fun/grafana/public-dashboards/baj-vods-uid?theme=light"`) {
		t.Errorf("GET /metrics with theme=light cookie should pass theme=light to Grafana iframe")
	}

	darkReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	darkReq.AddCookie(&http.Cookie{Name: "theme", Value: "dark"})
	rec = httptest.NewRecorder()
	srvWithGrafana.ServeHTTP(rec, darkReq)
	if !strings.Contains(rec.Body.String(), `src="https://forsen.fun/grafana/public-dashboards/baj-vods-uid?theme=dark"`) {
		t.Errorf("GET /metrics with theme=dark cookie should pass theme=dark to Grafana iframe")
	}

	// 3. Authenticated GET /metrics -> 200 OK with normal sidebar layout; Metrics nav link appears for Mod/Admin (hidden for regular viewers).
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.AddCookie(mustSessionCookie(t, srvWithGrafana, "viewer1"))
	rec = httptest.NewRecorder()
	srvWithGrafana.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("authenticated GET /metrics status = %d, want 200", rec.Code)
	}
	authedBody := rec.Body.String()
	for _, want := range []string{
		`data-layout="sidebar"`,
		`id="tabs"`,
		`id="grafana-metrics-frame"`,
	} {
		if !strings.Contains(authedBody, want) {
			t.Errorf("authenticated GET /metrics missing %q", want)
		}
	}
	if strings.Contains(authedBody, `href="/metrics"`) {
		t.Error("regular viewer sidebar should not include /metrics tab")
	}
	if strings.Contains(authedBody, `class="public-wide-shell"`) {
		t.Error("authenticated GET /metrics should use sidebar layout, not public-wide-shell")
	}

	mustGrantRole(t, fdb, "modmetrics", db.RoleMod)
	modReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	modReq.AddCookie(mustSessionCookie(t, srvWithGrafana, "modmetrics"))
	rec = httptest.NewRecorder()
	srvWithGrafana.ServeHTTP(rec, modReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("mod GET /metrics status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `class="side-tab tab-active" href="/metrics"`) || !strings.Contains(rec.Body.String(), `aria-current="page">Metrics</a>`) {
		t.Error("mod GET /metrics should show active Metrics tab in Mod/Admin nav section")
	}

	// 4. GET /login header must NOT show Metrics link or Login link.
	rec = httptest.NewRecorder()
	srvWithGrafana.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/login", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /login status = %d, want 200", rec.Code)
	}
	loginBody := rec.Body.String()
	if strings.Contains(loginBody, `href="/metrics"`) {
		t.Error("GET /login must NOT contain /metrics link")
	}
	if strings.Contains(loginBody, `href="/login"`) {
		t.Error("GET /login header should not show Login link on /login itself")
	}

	// 5. Removed /partials/metrics-strip -> 404; public /sse?topic=metrics -> 503 when bus is nil (no login required).
	rec = httptest.NewRecorder()
	srvWithGrafana.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/partials/metrics-strip", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("removed GET /partials/metrics-strip status = %d, want 404", rec.Code)
	}
	rec = httptest.NewRecorder()
	srvWithGrafana.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/sse?topic=metrics", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("unauth GET /sse?topic=metrics (nil bus) status = %d, want 503", rec.Code)
	}
}

func TestFullSiteSSECoverageAndMultiplexing(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	bus := events.NewBus()
	defer bus.Close()

	srv := newTestServerWithDeps(t, Deps{
		Config:    cfg,
		DB:        fdb,
		Store:     &fakeStore{},
		Quota:     &fakeQuota{freeGiB: 60, minGiB: 15},
		Cutter:    &fakeCutter{},
		Ingest:    &fakeIngest{state: LiveState{State: "idle"}},
		Transcode: &fakeTranscode{},
		EventBus:  bus,
	})
	mustGrantRole(t, fdb, "shirogopher", db.RoleAdmin)

	viewerCookie := mustSessionCookie(t, srv, "viewer1")
	adminCookie := mustSessionCookie(t, srv, "shirogopher")

	// 1. Verify every dynamic page wires SSE connect + refresh triggers.
	checks := []struct {
		path   string
		cookie *http.Cookie
		wants  []string
	}{
		{
			path:   "/vods",
			cookie: viewerCookie,
			wants:  []string{`sse-connect="/sse?topic=live,archives"`, `hx-trigger="sse:archive.updated delay:300ms"`, `id="vods-current-page"`},
		},
		{
			path:   "/links",
			cookie: viewerCookie,
			wants:  []string{`sse-connect="/sse?topic=live,links"`, `hx-trigger="sse:links.updated delay:250ms"`, `id="links-current-page"`},
		},
		{
			path:   "/vod/" + archID.String(),
			cookie: viewerCookie,
			wants: []string{
				`sse-connect="/sse?topic=archives,links,clips&amp;archive_id=` + archID.String() + `"`,
				`hx-get="/vod/` + archID.String() + `/partials/header"`,
				`hx-get="/vod/` + archID.String() + `/partials/chapters"`,
				`hx-get="/vod/` + archID.String() + `/partials/links"`,
				`hx-get="/vod/` + archID.String() + `/partials/clips"`,
			},
		},
		{
			path:   "/mod",
			cookie: adminCookie,
			wants:  []string{`sse-connect="/sse?topic=live,archives,links"`, `hx-get="/mod/partials/link-warnings"`},
		},
	}

	for _, tc := range checks {
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		if tc.cookie != nil {
			req.AddCookie(tc.cookie)
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", tc.path, rec.Code)
		}
		body := rec.Body.String()
		if strings.Count(body, "sse-connect=") != 1 {
			t.Errorf("GET %s should have exactly 1 sse-connect, got %d", tc.path, strings.Count(body, "sse-connect="))
		}
		for _, w := range tc.wants {
			if !strings.Contains(body, w) {
				t.Errorf("GET %s missing %q", tc.path, w)
			}
		}
	}

	// 2. Verify all partial endpoints render 200 OK.
	partialChecks := []struct {
		path   string
		cookie *http.Cookie
		wantID string
	}{
		{"/vod/" + archID.String() + "/partials/header", viewerCookie, `id="vod-header-panel"`},
		{"/vod/" + archID.String() + "/partials/links", viewerCookie, `id="vod-links-dynamic"`},
		{"/vod/" + archID.String() + "/partials/clips", viewerCookie, `id="vod-clips-dynamic"`},
		{"/mod/partials/link-warnings", adminCookie, `id="mod-link-warnings-panel"`},
		{"/admin/partials/failed-archives", adminCookie, `id="admin-failed-archives-panel"`},
		{"/admin/partials/permissions", adminCookie, `id="admin-permissions-panel"`},
	}
	for _, pc := range partialChecks {
		req := httptest.NewRequest(http.MethodGet, pc.path, nil)
		if pc.cookie != nil {
			req.AddCookie(pc.cookie)
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), pc.wantID) {
			t.Errorf("GET %s status=%d missing %s", pc.path, rec.Code, pc.wantID)
		}
	}

	// 3. Non-admin requesting multiplexed topic containing jobs -> 403 Forbidden.
	req := httptest.NewRequest(http.MethodGet, "/sse?topic=links,jobs", nil)
	req.AddCookie(viewerCookie)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("GET /sse?topic=links,jobs as viewer status = %d, want 403", rec.Code)
	}

	// 4. Unauthenticated GET /sse?topic=jobs -> 401 Unauthorized (while public topic=links is allowed).
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/sse?topic=jobs", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /sse?topic=jobs unauthenticated status = %d, want 401", rec.Code)
	}

	// 5. Multiplexed scoped stream (?topic=archives,links&archive_id=archID) receives both topics and drops other archives.
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	muxReq, _ := http.NewRequestWithContext(ctx2, http.MethodGet, ts.URL+"/sse?topic=archives,links&archive_id="+archID.String(), nil)
	muxReq.AddCookie(viewerCookie)
	resp2, err := ts.Client().Do(muxReq)
	if err != nil {
		t.Fatalf("connect multiplexed SSE: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("GET multiplexed /sse status = %d, want 200", resp2.StatusCode)
	}

	muxDone := make(chan string, 1)
	go func() {
		buf := make([]byte, 4096)
		var acc strings.Builder
		for {
			n, rErr := resp2.Body.Read(buf)
			if n > 0 {
				acc.Write(buf[:n])
				s := acc.String()
				if strings.Contains(s, "event: links.updated") && strings.Contains(s, "event: archive.updated") {
					muxDone <- s
					return
				}
			}
			if rErr != nil {
				muxDone <- acc.String()
				return
			}
		}
	}()

	time.Sleep(40 * time.Millisecond)
	// Different archive should be filtered out by scope.
	bus.Publish(events.TopicLinks, events.Event{
		Type:  events.LinksUpdated,
		Scope: map[string]string{"archive_id": uuid.New().String()},
		Data:  map[string]any{"marker": "wrong-archive"},
	})
	// Mod create segment + dismiss warning should emit links.updated & archive.updated for archID.
	createForm := url.Values{
		"archive_id": {archID.String()},
		"title":      {"Live Event Test"},
		"start_time": {"00:00:10"},
		"end_time":   {"00:00:30"},
	}
	createReq := httptest.NewRequest(http.MethodPost, "/mod/segments", strings.NewReader(createForm.Encode()))
	createReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	createReq.Header.Set("Sec-Fetch-Site", "same-origin")
	createReq.AddCookie(adminCookie)
	createRec := httptest.NewRecorder()
	srv.ServeHTTP(createRec, createReq)
	if createRec.Code != http.StatusOK {
		t.Fatalf("POST /mod/segments status = %d, body=%s", createRec.Code, createRec.Body.String())
	}

	dismissReq := httptest.NewRequest(http.MethodPost, "/mod/links/"+archID.String()+"/dismiss", nil)
	dismissReq.Header.Set("Sec-Fetch-Site", "same-origin")
	dismissReq.AddCookie(adminCookie)
	dismissRec := httptest.NewRecorder()
	srv.ServeHTTP(dismissRec, dismissReq)
	if dismissRec.Code != http.StatusOK {
		t.Fatalf("POST /mod/links/dismiss status = %d", dismissRec.Code)
	}

	select {
	case got := <-muxDone:
		if strings.Contains(got, "wrong-archive") {
			t.Errorf("multiplexed SSE leaked event from different archive: %q", got)
		}
		if !strings.Contains(got, "event: links.updated") || !strings.Contains(got, "event: archive.updated") {
			t.Fatalf("multiplexed SSE missing expected events: %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for multiplexed SSE events")
	}
}

func TestDBPermissionsModAdminAndRevocation(t *testing.T) {
	_, _, fdb := sampleFixtures()
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	if err := fdb.GrantRole(context.Background(), "1001", "bossadmin", db.RoleAdmin, "cli"); err != nil {
		t.Fatalf("GrantRole admin: %v", err)
	}

	resolver := &fakeTwitchUserResolver{
		users: map[string]*twitch.User{
			"bossadmin": {ID: "1001", Login: "bossadmin", DisplayName: "BossAdmin"},
			"helpermod": {ID: "2002", Login: "helpermod", DisplayName: "HelperMod"},
			"coadmin":   {ID: "3003", Login: "coadmin", DisplayName: "CoAdmin"},
		},
	}

	srv := newTestServerWithDeps(t, Deps{
		Config:      cfg,
		DB:          fdb,
		Store:       &fakeStore{},
		Quota:       &fakeQuota{freeGiB: 60, minGiB: 15},
		Cutter:      &fakeCutter{},
		Ingest:      &fakeIngest{state: LiveState{State: "idle"}},
		Transcode:   &fakeTranscode{},
		TwitchUsers: resolver,
	})

	adminCookie := mustSessionCookieFor(t, srv, "1001", "bossadmin")
	helperCookie := mustSessionCookieFor(t, srv, "2002", "helpermod")

	// 1. Before grant: helpermod has existing session cookie and gets 403 on /mod and /admin.
	req := httptest.NewRequest(http.MethodGet, "/mod", nil)
	req.AddCookie(helperCookie)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("before grant GET /mod = %d, want 403", rec.Code)
	}

	// 2. Admin grants mod to helpermod via Helix login resolution (with leading @ to test normalization).
	grantForm := url.Values{"twitch_login": {"@HelperMod"}, "role": {"mod"}}
	req = httptest.NewRequest(http.MethodPost, "/admin/permissions/grant", strings.NewReader(grantForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("HX-Request", "true")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK ||
		!strings.Contains(rec.Body.String(), "Granted mod access to helpermod.") ||
		!strings.Contains(rec.Body.String(), "2002") {
		t.Fatalf("POST /admin/permissions/grant mod failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 3. Immediately without re-login / cookie refresh: helpermod can access /mod & /jobs (200) and /sse?topic=jobs (503 nil bus), and still gets 403 on /admin & /sse?topic=permissions.
	req = httptest.NewRequest(http.MethodGet, "/mod", nil)
	req.AddCookie(helperCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Mod Page") || !strings.Contains(rec.Body.String(), `href="/jobs"`) {
		t.Fatalf("after grant GET /mod with same cookie = %d, want 200 with Mod Page and Jobs sidebar links", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "Admin Page") {
		t.Errorf("mod user sidebar must not display Admin Page")
	}

	req = httptest.NewRequest(http.MethodGet, "/jobs", nil)
	req.AddCookie(helperCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("mod GET /jobs = %d, want 200", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "/sse?topic=jobs", nil)
	req.AddCookie(helperCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("mod GET /sse?topic=jobs (nil bus) = %d, want 503", rec.Code)
	}

	for _, forbiddenPath := range []string{"/admin", "/admin/partials/permissions", "/sse?topic=permissions"} {
		req = httptest.NewRequest(http.MethodGet, forbiddenPath, nil)
		req.AddCookie(helperCookie)
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Errorf("mod GET %s = %d, want 403", forbiddenPath, rec.Code)
		}
	}

	// 4. Admin sidebar displays BOTH Mod Page and Admin Page, and Admin can access /mod.
	req = httptest.NewRequest(http.MethodGet, "/admin", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK ||
		!strings.Contains(rec.Body.String(), "Mod Page") ||
		!strings.Contains(rec.Body.String(), "Admin Page") {
		t.Fatalf("admin GET /admin missing Mod Page or Admin Page sidebar tabs")
	}
	req = httptest.NewRequest(http.MethodGet, "/mod", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("admin GET /mod = %d, want 200", rec.Code)
	}

	// 5. Unknown Twitch user returns clear not-found error.
	unknownForm := url.Values{"twitch_login": {"nobody_exists"}, "role": {"mod"}}
	req = httptest.NewRequest(http.MethodPost, "/admin/permissions/grant", strings.NewReader(unknownForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "was not found") {
		t.Fatalf("grant unknown user = %d body=%s, want 404", rec.Code, rec.Body.String())
	}

	// 6. Self-revoke guard: admin cannot revoke own admin role.
	selfRevoke := url.Values{"twitch_user_id": {"1001"}, "role": {"admin"}}
	req = httptest.NewRequest(http.MethodPost, "/admin/permissions/revoke", strings.NewReader(selfRevoke.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "cannot revoke your own admin role") {
		t.Fatalf("self-revoke admin = %d body=%s, want 400", rec.Code, rec.Body.String())
	}

	// 7. Admin grants coadmin, then revokes coadmin cleanly.
	grantCo := url.Values{"twitch_login": {"coadmin"}, "role": {"admin"}}
	req = httptest.NewRequest(http.MethodPost, "/admin/permissions/grant", strings.NewReader(grantCo.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Granted admin access to coadmin.") {
		t.Fatalf("grant coadmin failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	revokeCo := url.Values{"twitch_login": {"coadmin"}, "role": {"admin"}}
	req = httptest.NewRequest(http.MethodPost, "/admin/permissions/revoke", strings.NewReader(revokeCo.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Revoked admin access from coadmin.") {
		t.Fatalf("revoke coadmin failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 8. Admin revokes helpermod -> same cookie IMMEDIATELY gets 403 on /mod!
	revokeMod := url.Values{"twitch_user_id": {"2002"}, "twitch_login": {"helpermod"}, "role": {"mod"}}
	req = httptest.NewRequest(http.MethodPost, "/admin/permissions/revoke", strings.NewReader(revokeMod.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Revoked mod access from helpermod.") {
		t.Fatalf("revoke helpermod failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/mod", nil)
	req.AddCookie(helperCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("after revoke GET /mod with same cookie = %d, want 403", rec.Code)
	}
}

func TestSSEChatTopicAuthScopeAndStreaming(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	otherArchID := uuid.New()
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	bus := events.NewBus()
	defer bus.Close()
	srv := newTestServerWithDeps(t, Deps{
		Config:    cfg,
		DB:        fdb,
		Store:     &fakeStore{},
		Quota:     &fakeQuota{freeGiB: 60, minGiB: 15},
		Cutter:    &fakeCutter{},
		Ingest:    &fakeIngest{state: LiveState{State: "recording"}},
		Transcode: &fakeTranscode{},
		EventBus:  bus,
	})

	viewerCookie := mustSessionCookieFor(t, srv, "4242", "regularbaj")

	// 1. Missing archive_id on GET /sse?topic=chat -> 400 Bad Request (even unauthenticated).
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/sse?topic=chat", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("GET /sse?topic=chat missing archive_id status = %d, want 400", rec.Code)
	}

	// 2. Authenticated GET /sse?topic=chat without archive_id -> 400 Bad Request.
	req := httptest.NewRequest(http.MethodGet, "/sse?topic=chat", nil)
	req.AddCookie(viewerCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("GET /sse?topic=chat missing archive_id status = %d, want 400", rec.Code)
	}

	// 3. Authenticated viewer scoped to archID receives chat.messages ONLY for archID.
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	sseReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/sse?topic=chat&archive_id="+archID.String(), nil)
	sseReq.AddCookie(viewerCookie)
	resp, err := ts.Client().Do(sseReq)
	if err != nil {
		t.Fatalf("connect chat SSE: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /sse?topic=chat status = %d, want 200", resp.StatusCode)
	}

	gotCh := make(chan string, 1)
	go func() {
		buf := make([]byte, 4096)
		var acc strings.Builder
		for {
			n, rErr := resp.Body.Read(buf)
			if n > 0 {
				acc.Write(buf[:n])
				s := acc.String()
				if strings.Contains(s, "event: chat.messages") && strings.Contains(s, "rt-chat-1") {
					gotCh <- s
					return
				}
			}
			if rErr != nil {
				gotCh <- acc.String()
				return
			}
		}
	}()

	time.Sleep(40 * time.Millisecond)

	// Publish for a different archive -> must be filtered out.
	bus.Publish(events.TopicChat, events.Event{
		Type:  events.ChatMessages,
		Scope: map[string]string{"archive_id": otherArchID.String()},
		Data: chat.LiveChatBatch{
			ArchiveID: otherArchID.String(),
			Messages: []chat.Message{
				{ID: "wrong-archive-msg", OffsetMS: 1000, User: "Other", Text: "should-not-leak"},
			},
		},
	})

	// Publish for matching archive -> must stream immediately as event: chat.messages JSON.
	bus.Publish(events.TopicChat, events.Event{
		Type:  events.ChatMessages,
		Scope: map[string]string{"archive_id": archID.String()},
		Data: chat.LiveChatBatch{
			ArchiveID: archID.String(),
			Messages: []chat.Message{
				{ID: "rt-chat-1", OffsetMS: 12345, User: "ForsenBaj", Color: "#FF4500", Text: "forsenE LULE"},
			},
		},
	})

	select {
	case got := <-gotCh:
		if strings.Contains(got, "wrong-archive-msg") || strings.Contains(got, "should-not-leak") {
			t.Errorf("chat SSE leaked message from another archive: %q", got)
		}
		if !strings.Contains(got, "event: chat.messages\n") {
			t.Fatalf("missing event: chat.messages header: %q", got)
		}
		if !strings.Contains(got, `"id":"rt-chat-1"`) || !strings.Contains(got, `"t":12345`) || !strings.Contains(got, `"u":"ForsenBaj"`) {
			t.Fatalf("unexpected chat.messages JSON payload: %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for chat.messages SSE frame")
	}
}

func TestPaginationDisinheritAndScrollPolicy(t *testing.T) {
	_, _, fdb := sampleFixtures()
	if fdb.links == nil {
		fdb.links = make(map[uuid.UUID]*db.ArchiveLink)
	}
	now := time.Now().UTC()

	// Seed 26 archives (2 pages of 24) and 26 links (2 pages of 24) so page 2 renders Previous
	// and page 1 renders Next on both /vods and /links.
	for i := 0; i < 26; i++ {
		archID := uuid.New()
		fdb.archives[archID] = &db.Archive{
			ID:           archID,
			Title:        fmt.Sprintf("Stream %02d", i+1),
			Status:       db.StatusReady,
			ActiveCodec:  db.CodecAV1,
			StartedAt:    now.Add(-time.Duration(i) * time.Hour),
			DurationMS:   3600_000,
			HLSH264Key:  "archives/" + archID.String() + "/h264/playlist.m3u8",
			HLSAV1Key:   "archives/" + archID.String() + "/av1/playlist.m3u8",
		}
		linkID := uuid.New()
		fdb.links[linkID] = &db.ArchiveLink{
			ID:        linkID,
			ArchiveID: archID,
			Kind:      db.LinkKindYouTube,
			Source:    db.LinkSourceAuto,
			YouTubeID: fmt.Sprintf("ytvid0000%02d", i+1),
			URL:       fmt.Sprintf("https://www.youtube.com/watch?v=ytvid0000%02d", i+1),
			Title:     fmt.Sprintf("Video %02d", i+1),
			StartMS:   int64((i + 1) * 10000),
			EndMS:     int64((i + 2) * 10000),
			WatchedMS: 10000,
		}
		fdb.linkOrder = append(fdb.linkOrder, linkID)
	}

	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})
	handler := srv.Handler()
	userCookie := mustSessionCookieFor(t, srv, "4242", "viewer1")

	for _, tc := range []struct {
		name      string
		page1Path string
		page2Path string
		gridID    string
	}{
		{name: "links", page1Path: "/links", page2Path: "/links?page=2", gridID: "links-grid-partial"},
		{name: "vods", page1Path: "/vods", page2Path: "/vods?page=2", gridID: "vod-grid-partial"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Page 1: grid disinherits hx-include, renders top + bottom pagination, and never scrolls to top.
			req1 := httptest.NewRequest(http.MethodGet, tc.page1Path, nil)
			req1.AddCookie(userCookie)
			rec1 := httptest.NewRecorder()
			handler.ServeHTTP(rec1, req1)
			if rec1.Code != http.StatusOK {
				t.Fatalf("GET %s = %d, want 200", tc.page1Path, rec1.Code)
			}
			body1 := rec1.Body.String()
			if !strings.Contains(body1, `hx-disinherit="hx-include"`) {
				t.Errorf("%s page 1 missing hx-disinherit=\"hx-include\" on #%s", tc.name, tc.gridID)
			}
			if strings.Contains(body1, `show:window:top`) {
				t.Errorf("%s page 1 should NOT use show:window:top on pagination", tc.name)
			}
			if count := strings.Count(body1, `<nav class="pagination"`); count != 2 {
				t.Errorf("%s page 1 pagination count = %d, want 2 (top and bottom)", tc.name, count)
			}

			// Page 2: Previous targets page 1 without scrolling to top.
			req2 := httptest.NewRequest(http.MethodGet, tc.page2Path, nil)
			req2.AddCookie(userCookie)
			rec2 := httptest.NewRecorder()
			handler.ServeHTTP(rec2, req2)
			if rec2.Code != http.StatusOK {
				t.Fatalf("GET %s = %d, want 200", tc.page2Path, rec2.Code)
			}
			body2 := rec2.Body.String()
			if !strings.Contains(body2, `hx-disinherit="hx-include"`) {
				t.Errorf("%s page 2 missing hx-disinherit=\"hx-include\" on #%s", tc.name, tc.gridID)
			}
			wantPrev := fmt.Sprintf("hx-get=%q", tc.page1Path)
			if !strings.Contains(body2, wantPrev) {
				t.Errorf("%s page 2 Previous link missing %s", tc.name, wantPrev)
			}
			if strings.Contains(body2, `show:window:top`) {
				t.Errorf("%s page 2 should NOT use show:window:top on Previous link", tc.name)
			}
		})
	}
}

func TestVODWatchGridLayoutOrder(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	prevID := uuid.New()
	nextID := uuid.New()
	baseArch := fdb.archives[archID]
	fdb.archives[prevID] = &db.Archive{
		ID:        prevID,
		Status:    db.StatusReady,
		Title:     "Older Stream",
		StartedAt: baseArch.StartedAt.Add(-24 * time.Hour),
	}
	fdb.archives[nextID] = &db.Archive{
		ID:        nextID,
		Status:    db.StatusReady,
		Title:     "Newer Stream",
		StartedAt: baseArch.StartedAt.Add(24 * time.Hour),
	}

	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vod/"+archID.String(), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vod/{id} status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	navIdx := strings.Index(body, `<nav class="header-watch-nav"`)
	shellIdx := strings.Index(body, `id="vod-app"`)
	mainIdx := strings.Index(body, `<div class="watch-main">`)
	playerIdx := strings.Index(body, `<section class="player-stage"`)
	drawerIdx := strings.Index(body, `<section id="clip-studio-drawer"`)
	detailsIdx := strings.Index(body, `<div class="watch-details">`)
	chatIdx := strings.Index(body, `<aside id="chat-sidebar"`)
	if navIdx < 0 || shellIdx < 0 || mainIdx < 0 || playerIdx < 0 || drawerIdx < 0 || detailsIdx < 0 || chatIdx < 0 {
		t.Fatalf("missing expected watch layout containers: nav=%d shell=%d main=%d player=%d drawer=%d details=%d chat=%d", navIdx, shellIdx, mainIdx, playerIdx, drawerIdx, detailsIdx, chatIdx)
	}
	if !(navIdx < shellIdx && shellIdx < mainIdx && mainIdx < playerIdx && playerIdx < drawerIdx && drawerIdx < detailsIdx && detailsIdx < chatIdx) {
		t.Errorf("watch layout areas must appear in order (nav=%d shell=%d main=%d player=%d drawer=%d details=%d chat=%d)", navIdx, shellIdx, mainIdx, playerIdx, drawerIdx, detailsIdx, chatIdx)
	}
	if !strings.Contains(body, `/vod/`+prevID.String()) || !strings.Contains(body, `/vod/`+nextID.String()) {
		t.Errorf("vod page missing adjacent prev/next VOD navigation links")
	}
}

func TestAdminVODCatalogAndModularBackfill(t *testing.T) {
	_, _, fdb := sampleFixtures()
	if err := fdb.GrantRole(context.Background(), "777", "shirogopher", db.RoleAdmin, "cli"); err != nil {
		t.Fatalf("GrantRole failed: %v", err)
	}

	syncTime := time.Date(2026, 12, 20, 0, 15, 0, 0, time.UTC)
	supArchID := uuid.New()
	fdb.vodCatalogRes = &db.VODCatalogListResult{
		Items: []db.VODCatalogRow{
			{
				VODCatalogEntry: db.VODCatalogEntry{
					ID:           uuid.New(),
					SourceName:   "archive_org_hls",
					ExternalID:   "forsen-20261031-150024",
					TwitchVODID:  "2915802505",
					Title:        "Games and shit!",
					SourceURL:    "https://archive.org/details/forsen-20261031-150024",
					StartedAt:    time.Date(2026, 10, 31, 15, 0, 24, 0, time.UTC),
					SizeBytes:    14 * 1024 * 1024 * 1024,
					ChapterCount: 5,
					Disposition:  db.VODCatalogDispositionActive,
				},
			},
			{
				VODCatalogEntry: db.VODCatalogEntry{
					ID:          uuid.New(),
					SourceName:  "archive_org_ts",
					ExternalID:  "Oct31_2026_15_00_30",
					TwitchVODID: "2915802505",
					Title:       "Games and shit!",
					StartedAt:   time.Date(2026, 10, 31, 15, 0, 30, 0, time.UTC),
					ArchiveID:   &supArchID,
					Disposition: db.VODCatalogDispositionSuperseded,
				},
				ArchiveStatus: db.StatusReady,
			},
			{
				VODCatalogEntry: db.VODCatalogEntry{
					ID:          uuid.New(),
					SourceName:  "archive_org_ts",
					ExternalID:  "Oct31_2026_20_55_10",
					Title:       "Tail stub",
					StartedAt:   time.Date(2026, 10, 31, 20, 55, 10, 0, time.UTC),
					Disposition: db.VODCatalogDispositionFragment,
				},
			},
		},
		Total:             1,
		MissingCount:      287,
		ArchivedCount:     50,
		TotalCatalogCount: 337,
		Page:              1,
		PerPage:           25,
		TotalPages:        1,
		Sources:           []string{"archive_org_hls", "archive_org_ts"},
		Years:             []int{2026},
		LastSyncedAt:      &syncTime,
	}

	bfBatch := &jobs.JobBatch{ID: uuid.New(), Name: "Backfill 5 Archive.org VOD(s)"}
	syncBatch := &jobs.JobBatch{ID: uuid.New(), Name: "Sync VOD catalog (archive_org)"}
	fpc := &fakePipelineController{
		backfillBatch:    bfBatch,
		syncCatalogBatch: syncBatch,
	}

	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	srv, err := NewServer(Deps{
		Config:    cfg,
		DB:        fdb,
		Store:     &fakeStore{},
		Quota:     &fakeQuota{freeGiB: 60, minGiB: 15},
		Cutter:    &fakeCutter{},
		Ingest:    &fakeIngest{},
		Transcode: &fakeTranscode{},
		Pipeline:  fpc,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	// Unauthenticated requests are rejected.
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/admin/partials/vod-catalog"},
		{http.MethodPost, "/admin/backfill/sync"},
	} {
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != http.StatusUnauthorized && rec.Code != http.StatusFound {
			t.Fatalf("%s %s without auth = %d, want 401/302", tc.method, tc.path, rec.Code)
		}
	}

	token, err := srv.signSession(SessionUser{
		TwitchID:    "777",
		Login:       "shirogopher",
		DisplayName: "ShiroGopher",
		ExpiresAt:   time.Now().UTC().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatalf("signSession failed: %v", err)
	}
	adminCookie := &http.Cookie{Name: sessionCookieName, Value: token}

	// GET /admin renders VOD Source Map panel & Backfill 5 Missing button.
	req := httptest.NewRequest(http.MethodGet, "/admin", nil)
	req.AddCookie(adminCookie)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /admin status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{"VOD Source Map", "vc-backfill-limit", "Backfill Missing", "Sync Catalog", `<option value="2025">2025</option>`, "forsen-20261031-150024", "https://archive.org/details/forsen-20261031-150024"} {
		if !strings.Contains(body, want) {
			t.Errorf("GET /admin missing %q", want)
		}
	}

	// GET /admin/partials/vod-catalog passes expanded Sources slice cleanly.
	req = httptest.NewRequest(http.MethodGet, "/admin/partials/vod-catalog?state=missing&source=archive_org&year=2026&sort=asc&q=Games", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /admin/partials/vod-catalog status = %d, want 200", rec.Code)
	}
	wantSources := []string{"archive_org_hls", "archive_org_ts"}
	if len(fdb.lastCatalogFilter.Sources) != 2 || fdb.lastCatalogFilter.Sources[0] != wantSources[0] || fdb.lastCatalogFilter.Sources[1] != wantSources[1] || fdb.lastCatalogFilter.Source != "" || fdb.lastCatalogFilter.State != "missing" || fdb.lastCatalogFilter.Year != 2026 || !fdb.lastCatalogFilter.SortAsc || fdb.lastCatalogFilter.Query != "Games" {
		t.Fatalf("unexpected catalog filter: %+v", fdb.lastCatalogFilter)
	}
	partialBody := rec.Body.String()
	for _, want := range []string{"Superseded", "Fragment"} {
		if !strings.Contains(partialBody, want) {
			t.Errorf("GET /admin/partials/vod-catalog missing disposition badge %q", want)
		}
	}

	// POST /admin/backfill with modular Archive.org params.
	bfForm := url.Values{
		"source":           {"archive_org"},
		"limit":            {"5"},
		"sort":             {"asc"},
		"year":             {"2026"},
		"max_pending_h264": {"6"},
	}
	req = httptest.NewRequest(http.MethodPost, "/admin/backfill", strings.NewReader(bfForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), bfBatch.ID.String()) {
		t.Fatalf("POST /admin/backfill status=%d body=%s", rec.Code, rec.Body.String())
	}
	if fpc.lastBackfillReq.Source != "archive_org" || fpc.lastBackfillReq.Limit != 5 || !fpc.lastBackfillReq.SortAsc || fpc.lastBackfillReq.MaxPendingH264 != 6 || fpc.lastBackfillReq.From == nil || fpc.lastBackfillReq.From.Year() != 2026 {
		t.Fatalf("unexpected BackfillRequest: %+v", fpc.lastBackfillReq)
	}

	// POST /admin/backfill/sync queues catalog sync batch for 2025 as well.
	syncForm := url.Values{"source": {"archive_org"}, "year": {"2025"}}
	req = httptest.NewRequest(http.MethodPost, "/admin/backfill/sync", strings.NewReader(syncForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), syncBatch.ID.String()) {
		t.Fatalf("POST /admin/backfill/sync status=%d body=%s", rec.Code, rec.Body.String())
	}
	if fpc.lastSyncReq.Source != "archive_org" || fpc.lastSyncReq.From == nil || fpc.lastSyncReq.From.Year() != 2025 || fpc.lastSyncReq.To == nil || fpc.lastSyncReq.To.Year() != 2026 {
		t.Fatalf("unexpected SyncVODCatalogRequest: %+v", fpc.lastSyncReq)
	}
}

func TestVODsListHidesFailedAndImportingArchives(t *testing.T) {
	_, _, fdb := sampleFixtures()
	importingID := uuid.MustParse("660e8400-e29b-41d4-a716-446655440099")
	fdb.archives[importingID] = &db.Archive{
		ID:          importingID,
		Source:      db.SourceExternalImport,
		Status:      db.StatusImporting,
		ActiveCodec: db.CodecH264,
		Title:       "Importing Backfill Stream",
		StartedAt:   time.Now().UTC(),
	}

	srv := newTestServerWithDeps(t, Deps{
		Config: config.Config{AppEnv: "development"},
		DB:     fdb,
		Ingest: &fakeIngest{},
	})

	req := httptest.NewRequest(http.MethodGet, "/vods", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vods status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "Games and Shit") {
		t.Errorf("GET /vods should include ready archive")
	}
	if strings.Contains(body, "Failed Backfill Stream") {
		t.Errorf("GET /vods must not show failed archives")
	}
	if strings.Contains(body, "Importing Backfill Stream") {
		t.Errorf("GET /vods must not show importing archives")
	}
}
