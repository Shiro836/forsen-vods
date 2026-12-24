package twitchtracker

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

var (
	metaTagPattern  = regexp.MustCompile(`(?is)<meta\b[^>]*>`)
	metaAttrPattern = regexp.MustCompile(`([a-zA-Z_:][-a-zA-Z0-9_:.]*)\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>` + "`" + `]+))`)
)

// StreamRef identifies one broadcast in a TwitchTracker streams list.
type StreamRef struct {
	ID        string
	StartedAt time.Time
}

// GameEvent is a single game/category transition on a TwitchTracker stream page.
type GameEvent struct {
	At   time.Time
	ID   int64
	Name string
}

// TitleEvent is a stream title change recorded by TwitchTracker.
type TitleEvent struct {
	At    time.Time
	Title string
}

// StreamPage is the game and title timeline parsed from a stream page.
type StreamPage struct {
	ID         string
	StartedAt  time.Time
	FinishedAt time.Time
	Games      []GameEvent
	Titles     []TitleEvent
}

// ParseStreamsList decodes the stream list embedded in a TwitchTracker /streams page.
func ParseStreamsList(rawHTML string) ([]StreamRef, error) {
	values, err := decodeECS(rawHTML)
	if err != nil {
		return nil, err
	}
	raw, ok := values["complicator"]
	if !ok {
		return nil, errors.New("twitchtracker: streams page missing complicator data")
	}
	var entries map[string]struct {
		ID json.RawMessage `json:"id"`
	}
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, fmt.Errorf("twitchtracker: decode complicator data: %w", err)
	}
	refs := make([]StreamRef, 0, len(entries))
	for key, entry := range entries {
		startedAt, err := parseTrackerTime(key)
		if err != nil {
			continue
		}
		id, err := parseFlexibleID(entry.ID)
		if err != nil || id == "" {
			continue
		}
		refs = append(refs, StreamRef{ID: id, StartedAt: startedAt})
	}
	if len(refs) == 0 {
		return nil, errors.New("twitchtracker: streams list contained no usable broadcasts")
	}
	sort.SliceStable(refs, func(i, j int) bool {
		if refs[i].StartedAt.Equal(refs[j].StartedAt) {
			return refs[i].ID < refs[j].ID
		}
		return refs[i].StartedAt.Before(refs[j].StartedAt)
	})
	return refs, nil
}

// ParseStreamPage decodes the game/title timeline from a TwitchTracker stream page.
func ParseStreamPage(rawHTML string) (*StreamPage, error) {
	values, err := decodeECS(rawHTML)
	if err != nil {
		return nil, err
	}
	page := &StreamPage{}
	if raw, ok := values["id"]; ok {
		if id, idErr := parseFlexibleID(raw); idErr == nil {
			page.ID = id
		}
	}

	createdRaw, ok := values["created_at"]
	if !ok {
		return nil, errors.New("twitchtracker: stream page missing created_at")
	}
	var createdStr string
	if err := json.Unmarshal(createdRaw, &createdStr); err != nil {
		return nil, fmt.Errorf("twitchtracker: decode created_at: %w", err)
	}
	startedAt, err := parseTrackerTime(createdStr)
	if err != nil {
		return nil, fmt.Errorf("twitchtracker: parse created_at: %w", err)
	}
	page.StartedAt = startedAt

	if raw, ok := values["finished_at"]; ok && !isJSONNull(raw) {
		var finishedStr string
		if err := json.Unmarshal(raw, &finishedStr); err != nil {
			return nil, fmt.Errorf("twitchtracker: decode finished_at: %w", err)
		}
		finishedAt, err := parseTrackerTime(finishedStr)
		if err != nil {
			return nil, fmt.Errorf("twitchtracker: parse finished_at: %w", err)
		}
		page.FinishedAt = finishedAt
	}

	if raw, ok := values["games"]; ok && !isJSONNull(raw) {
		var games []struct {
			Date string          `json:"date"`
			ID   json.RawMessage `json:"id"`
			Name string          `json:"name"`
		}
		if err := json.Unmarshal(raw, &games); err != nil {
			return nil, fmt.Errorf("twitchtracker: decode games: %w", err)
		}
		page.Games = make([]GameEvent, 0, len(games))
		for _, g := range games {
			at, err := parseTrackerTime(g.Date)
			if err != nil {
				return nil, fmt.Errorf("twitchtracker: parse game date %q: %w", g.Date, err)
			}
			id, err := parseFlexibleInt64(g.ID)
			if err != nil {
				return nil, fmt.Errorf("twitchtracker: parse game id for %q: %w", g.Name, err)
			}
			page.Games = append(page.Games, GameEvent{At: at, ID: id, Name: strings.TrimSpace(g.Name)})
		}
		sort.SliceStable(page.Games, func(i, j int) bool {
			return page.Games[i].At.Before(page.Games[j].At)
		})
	}

	if raw, ok := values["titles"]; ok && !isJSONNull(raw) {
		var titles []struct {
			CreatedAt string `json:"created_at"`
			Title     string `json:"title"`
		}
		if err := json.Unmarshal(raw, &titles); err != nil {
			return nil, fmt.Errorf("twitchtracker: decode titles: %w", err)
		}
		page.Titles = make([]TitleEvent, 0, len(titles))
		for _, t := range titles {
			at, err := parseTrackerTime(t.CreatedAt)
			if err != nil {
				return nil, fmt.Errorf("twitchtracker: parse title date %q: %w", t.CreatedAt, err)
			}
			page.Titles = append(page.Titles, TitleEvent{At: at, Title: strings.TrimSpace(t.Title)})
		}
		sort.SliceStable(page.Titles, func(i, j int) bool {
			return page.Titles[i].At.Before(page.Titles[j].At)
		})
	}

	return page, nil
}

func decodeECS(rawHTML string) (map[string]json.RawMessage, error) {
	content, err := findECSMeta(rawHTML)
	if err != nil {
		return nil, err
	}
	tokens := strings.Split(content, "!")
	if len(tokens) < 2 {
		return nil, errors.New("twitchtracker: malformed ecs payload")
	}
	keysJSON, err := decodeECSToken(tokens[len(tokens)-1])
	if err != nil {
		return nil, err
	}
	var keys []string
	if err := json.Unmarshal(keysJSON, &keys); err != nil {
		return nil, fmt.Errorf("twitchtracker: decode ecs keys: %w", err)
	}
	if len(keys) > len(tokens)-1 {
		return nil, fmt.Errorf("twitchtracker: ecs payload has %d tokens for %d keys", len(tokens)-1, len(keys))
	}
	values := make(map[string]json.RawMessage, len(keys))
	for i, key := range keys {
		decoded, err := decodeECSToken(tokens[i])
		if err != nil {
			return nil, fmt.Errorf("twitchtracker: decode ecs key %q: %w", key, err)
		}
		if !json.Valid(decoded) {
			return nil, fmt.Errorf("twitchtracker: ecs key %q is not valid JSON", key)
		}
		values[key] = json.RawMessage(decoded)
	}
	return values, nil
}

func findECSMeta(rawHTML string) (string, error) {
	for _, tag := range metaTagPattern.FindAllString(rawHTML, -1) {
		attrs := parseMetaAttrs(tag)
		if attrs["id"] != "ecs" {
			continue
		}
		content := attrs["content"]
		if strings.TrimSpace(content) == "" {
			return "", errors.New("twitchtracker: ecs meta tag has empty content")
		}
		return html.UnescapeString(content), nil
	}
	return "", errors.New("twitchtracker: ecs meta tag not found")
}

func parseMetaAttrs(tag string) map[string]string {
	out := make(map[string]string)
	for _, m := range metaAttrPattern.FindAllStringSubmatch(tag, -1) {
		name := strings.ToLower(m[1])
		val := m[2]
		if val == "" {
			val = m[3]
		}
		if val == "" {
			val = m[4]
		}
		out[name] = html.UnescapeString(val)
	}
	return out
}

// decodeECSToken reverses TwitchTracker's base64 obfuscation, which substitutes
// '#' for 'W' inside the encoded token before shipping it in the meta tag.
func decodeECSToken(token string) ([]byte, error) {
	token = strings.ReplaceAll(strings.TrimSpace(token), "#", "W")
	if rem := len(token) % 4; rem != 0 {
		token += strings.Repeat("=", 4-rem)
	}
	decoded, err := base64.StdEncoding.DecodeString(token)
	if err != nil {
		return nil, fmt.Errorf("twitchtracker: decode base64 token: %w", err)
	}
	return decoded, nil
}

func parseTrackerTime(raw string) (time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, errors.New("empty timestamp")
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC(), nil
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04",
	} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported timestamp %q", raw)
}

func parseFlexibleID(raw json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", errors.New("empty id")
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return "", err
		}
		return strings.TrimSpace(s), nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var n json.Number
	if err := dec.Decode(&n); err != nil {
		return "", err
	}
	return n.String(), nil
}

func parseFlexibleInt64(raw json.RawMessage) (int64, error) {
	id, err := parseFlexibleID(raw)
	if err != nil {
		return 0, err
	}
	if id == "" {
		return 0, nil
	}
	return strconv.ParseInt(id, 10, 64)
}

func isJSONNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}
