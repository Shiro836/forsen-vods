package chat

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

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
