package chat

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	// ManifestVersion is the wire schema version for chat/manifest.json.
	ManifestVersion = 1

	// DefaultBucketMS is the fixed 5-minute chat chunk duration in milliseconds.
	DefaultBucketMS int64 = 300_000
)

// Manifest freezes the emote and badge lookup tables active during a broadcast
// so historic VODs render emotes exactly as they appeared at recording time.
type Manifest struct {
	Version    int                      `json:"version"`
	BucketMS   int64                    `json:"bucket_ms"`
	ChunkCount int                      `json:"chunk_count"`
	Badges     map[string]string        `json:"badges"`
	Emotes     map[string]ManifestEmote `json:"emotes"`
}

// ManifestEmote describes a single mirrored emote entry in manifest.json.
type ManifestEmote struct {
	Provider  string `json:"provider"`
	URL       string `json:"url"`
	Width     int    `json:"width"`
	Height    int    `json:"height"`
	ZeroWidth bool   `json:"zero_width"`
}

// NewManifest returns an initialized Manifest with non-nil maps.
func NewManifest(bucketMS int64) *Manifest {
	if bucketMS <= 0 {
		bucketMS = DefaultBucketMS
	}
	return &Manifest{
		Version:  ManifestVersion,
		BucketMS: bucketMS,
		Badges:   make(map[string]string),
		Emotes:   make(map[string]ManifestEmote),
	}
}

// Clone returns a deep copy of the manifest safe for concurrent serialization.
func (m *Manifest) Clone() *Manifest {
	if m == nil {
		return NewManifest(DefaultBucketMS)
	}
	cp := &Manifest{
		Version:    m.Version,
		BucketMS:   m.BucketMS,
		ChunkCount: m.ChunkCount,
		Badges:     make(map[string]string, len(m.Badges)),
		Emotes:     make(map[string]ManifestEmote, len(m.Emotes)),
	}
	if cp.Version == 0 {
		cp.Version = ManifestVersion
	}
	if cp.BucketMS <= 0 {
		cp.BucketMS = DefaultBucketMS
	}
	for k, v := range m.Badges {
		cp.Badges[k] = v
	}
	for k, v := range m.Emotes {
		cp.Emotes[k] = v
	}
	return cp
}

// Merge overlays badges and emotes from other into m, keeping existing entries
// that are not present in other so mid-stream emote removals do not break earlier chat.
func (m *Manifest) Merge(other *Manifest) (changed bool) {
	if m == nil || other == nil {
		return false
	}
	if m.Badges == nil {
		m.Badges = make(map[string]string, len(other.Badges))
	}
	if m.Emotes == nil {
		m.Emotes = make(map[string]ManifestEmote, len(other.Emotes))
	}
	for k, v := range other.Badges {
		if prev, ok := m.Badges[k]; !ok || prev != v {
			m.Badges[k] = v
			changed = true
		}
	}
	for k, v := range other.Emotes {
		if prev, ok := m.Emotes[k]; !ok || prev != v {
			m.Emotes[k] = v
			changed = true
		}
	}
	return changed
}

// Chunk represents a single 5-minute bucket of chat messages stored as
// archives/{id}/chat/chunk_{idx:04d}.json.gz.
type Chunk struct {
	ChunkIndex int       `json:"chunk_index"`
	StartMS    int64     `json:"start_ms"`
	EndMS      int64     `json:"end_ms"`
	Messages   []Message `json:"messages"`
}

// TwitchEmotePos represents a native Twitch emote range in a chat message,
// marshaling compactly as [start, end, "emote_id"] (inclusive rune indices).
type TwitchEmotePos struct {
	Start int
	End   int
	ID    string
}

// MarshalJSON encodes TwitchEmotePos as a 3-element JSON array: [start, end, "id"].
func (p TwitchEmotePos) MarshalJSON() ([]byte, error) {
	return json.Marshal([3]any{p.Start, p.End, p.ID})
}

// UnmarshalJSON decodes a 3-element JSON array [start, end, "id"] into TwitchEmotePos.
func (p *TwitchEmotePos) UnmarshalJSON(data []byte) error {
	var raw [3]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("chat: unmarshal twitch emote pos: %w", err)
	}
	if len(raw[0]) == 0 || len(raw[1]) == 0 || len(raw[2]) == 0 {
		return fmt.Errorf("chat: twitch emote pos requires 3 elements")
	}
	var start, end int
	var id string
	if err := json.Unmarshal(raw[0], &start); err != nil {
		return fmt.Errorf("chat: unmarshal twitch emote pos start: %w", err)
	}
	if err := json.Unmarshal(raw[1], &end); err != nil {
		return fmt.Errorf("chat: unmarshal twitch emote pos end: %w", err)
	}
	if err := json.Unmarshal(raw[2], &id); err != nil {
		return fmt.Errorf("chat: unmarshal twitch emote pos id: %w", err)
	}
	p.Start = start
	p.End = end
	p.ID = id
	return nil
}

// Message is the compact wire representation of a single chat message.
type Message struct {
	ID           string           `json:"id"`
	OffsetMS     int64            `json:"t"`
	UserID       string           `json:"uid,omitempty"`
	User         string           `json:"u"`
	Color        string           `json:"c,omitempty"`
	Badges       []string         `json:"b,omitempty"`
	Text         string           `json:"m"`
	TwitchEmotes []TwitchEmotePos `json:"te,omitempty"`
	Type         string           `json:"type,omitempty"`
	SystemMsg    string           `json:"sys,omitempty"`
}

// EncodeChunkGzip serializes a Chunk to gzip-compressed JSON bytes.
func EncodeChunkGzip(c Chunk) ([]byte, error) {
	if c.Messages == nil {
		c.Messages = []Message{}
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("chat: marshal chunk %d: %w", c.ChunkIndex, err)
	}

	var buf bytes.Buffer
	gz, err := gzip.NewWriterLevel(&buf, gzip.DefaultCompression)
	if err != nil {
		return nil, fmt.Errorf("chat: create gzip writer for chunk %d: %w", c.ChunkIndex, err)
	}
	if _, err := gz.Write(raw); err != nil {
		_ = gz.Close()
		return nil, fmt.Errorf("chat: gzip write chunk %d: %w", c.ChunkIndex, err)
	}
	if err := gz.Close(); err != nil {
		return nil, fmt.Errorf("chat: gzip close chunk %d: %w", c.ChunkIndex, err)
	}
	return buf.Bytes(), nil
}

// DecodeChunkGzip decompresses and unmarshals a gzipped Chunk JSON payload.
func DecodeChunkGzip(data []byte) (Chunk, error) {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return Chunk{}, fmt.Errorf("chat: open gzip reader: %w", err)
	}
	defer gz.Close()

	raw, err := io.ReadAll(gz)
	if err != nil {
		return Chunk{}, fmt.Errorf("chat: read gzipped chunk: %w", err)
	}

	var c Chunk
	if err := json.Unmarshal(raw, &c); err != nil {
		return Chunk{}, fmt.Errorf("chat: unmarshal chunk: %w", err)
	}
	if c.Messages == nil {
		c.Messages = []Message{}
	}
	return c, nil
}

// ChunkIndexForOffset computes the 0-based bucket index for an offset in milliseconds.
func ChunkIndexForOffset(offsetMS, bucketMS int64) int {
	if bucketMS <= 0 {
		bucketMS = DefaultBucketMS
	}
	if offsetMS <= 0 {
		return 0
	}
	return int(offsetMS / bucketMS)
}

// ManifestKey returns the MinIO key for an archive's chat manifest.
func ManifestKey(archiveID uuid.UUID) string {
	return fmt.Sprintf("archives/%s/chat/manifest.json", archiveID.String())
}

// ChunkKey returns the MinIO key for an archive's gzipped chat chunk.
func ChunkKey(archiveID uuid.UUID, chunkIndex int) string {
	return fmt.Sprintf("archives/%s/chat/chunk_%04d.json.gz", archiveID.String(), chunkIndex)
}

// EmoteStorageKey returns the deduplicated MinIO key for a mirrored emote asset.
func EmoteStorageKey(provider, externalID, scale, ext string) string {
	return fmt.Sprintf(
		"assets/emotes/%s/%s/%s.%s",
		sanitizeKeySegment(provider),
		sanitizeKeySegment(externalID),
		sanitizeKeySegment(scale),
		sanitizeKeySegment(ext),
	)
}

// BadgeStorageKey returns the deduplicated MinIO key for a mirrored Twitch chat badge.
func BadgeStorageKey(setID, versionID, scale, ext string) string {
	return fmt.Sprintf(
		"assets/badges/%s/%s/%s.%s",
		sanitizeKeySegment(setID),
		sanitizeKeySegment(versionID),
		sanitizeKeySegment(scale),
		sanitizeKeySegment(ext),
	)
}

// MediaURL converts a MinIO storage key into a public /media/... URL path.
func MediaURL(storageKey string) string {
	return "/media/" + strings.TrimLeft(storageKey, "/")
}

// sanitizeKeySegment ensures storage path segments strictly comply with the
// /media/ allowlist regex (^assets/(emotes|badges)/[a-zA-Z0-9_./-]+$) and cannot
// contain path traversal sequences.
func sanitizeKeySegment(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" {
		return "unknown"
	}
	return out
}

// ExtractEmoteCode returns the substring of text spanning inclusive rune indices [start, end].
// Returns "" if the bounds are out of range.
func ExtractEmoteCode(text string, start, end int) string {
	if start < 0 || end < start {
		return ""
	}
	if !utf8.ValidString(text) {
		return ""
	}
	byteStart := -1
	byteEnd := -1
	runeIdx := 0
	for i, r := range text {
		if runeIdx == start {
			byteStart = i
		}
		if runeIdx == end {
			byteEnd = i + utf8.RuneLen(r)
			break
		}
		runeIdx++
	}
	if byteStart < 0 || byteEnd < 0 || byteEnd > len(text) {
		return ""
	}
	return text[byteStart:byteEnd]
}
