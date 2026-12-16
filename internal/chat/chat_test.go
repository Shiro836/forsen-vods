package chat

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/png"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

// --- Test Helpers & Fakes ---

type fakeObject struct {
	data            []byte
	contentType     string
	contentEncoding string
}

type fakeObjectStore struct {
	mu      sync.Mutex
	objects map[string]fakeObject
}

func newFakeObjectStore() *fakeObjectStore {
	return &fakeObjectStore{objects: make(map[string]fakeObject)}
}

func (s *fakeObjectStore) PutBytes(_ context.Context, key string, data []byte, contentType, contentEncoding string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	s.objects[key] = fakeObject{
		data:            cp,
		contentType:     contentType,
		contentEncoding: contentEncoding,
	}
	return nil
}

func (s *fakeObjectStore) GetBytes(_ context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, ok := s.objects[key]
	if !ok {
		return nil, errors.New("not found")
	}
	cp := make([]byte, len(obj.data))
	copy(cp, obj.data)
	return cp, nil
}

func (s *fakeObjectStore) Exists(_ context.Context, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.objects[key]
	return ok, nil
}

func (s *fakeObjectStore) get(key string) (fakeObject, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, ok := s.objects[key]
	return obj, ok
}

type fakeEmoteDB struct {
	mu      sync.Mutex
	assets  map[assetCacheKey]db.EmoteAsset
	upserts int

	manifestKey    string
	chatChunkCount int
	manifestCalls  int
}

func newFakeEmoteDB() *fakeEmoteDB {
	return &fakeEmoteDB{assets: make(map[assetCacheKey]db.EmoteAsset)}
}

func (d *fakeEmoteDB) GetEmoteAsset(_ context.Context, provider, externalID, scale string) (*db.EmoteAsset, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	a, ok := d.assets[assetCacheKey{provider: provider, externalID: externalID, scale: scale}]
	if !ok {
		return nil, db.ErrNotFound
	}
	cp := a
	return &cp, nil
}

func (d *fakeEmoteDB) UpsertEmoteAsset(_ context.Context, asset db.EmoteAsset) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := assetCacheKey{provider: asset.Provider, externalID: asset.ExternalID, scale: asset.Scale}
	if _, exists := d.assets[k]; !exists {
		d.assets[k] = asset
	}
	d.upserts++
	return nil
}

func (d *fakeEmoteDB) ListExistingEmoteKeys(_ context.Context, provider, scale string, externalIDs []string) (map[string]db.EmoteAsset, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make(map[string]db.EmoteAsset)
	for _, id := range externalIDs {
		if a, ok := d.assets[assetCacheKey{provider: provider, externalID: id, scale: scale}]; ok {
			out[id] = a
		}
	}
	return out, nil
}

func (d *fakeEmoteDB) UpdateArchiveEmoteManifest(_ context.Context, _ uuid.UUID, emoteManifestKey string, chatChunkCount int) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.manifestKey = emoteManifestKey
	if chatChunkCount > d.chatChunkCount {
		d.chatChunkCount = chatChunkCount
	}
	d.manifestCalls++
	return nil
}

type fakeHelixBadges struct {
	global  []twitch.BadgeSet
	channel []twitch.BadgeSet
	err     error
}

func (f *fakeHelixBadges) GetGlobalChatBadges(_ context.Context) ([]twitch.BadgeSet, error) {
	return f.global, f.err
}

func (f *fakeHelixBadges) GetChannelChatBadges(_ context.Context, _ string) ([]twitch.BadgeSet, error) {
	return f.channel, f.err
}

type atomicClock struct {
	ms atomic.Int64
}

func (c *atomicClock) CurrentOffsetMS() int64 { return c.ms.Load() }

func makeTestPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 255, G: 0, B: 0, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode test png: %v", err)
	}
	return buf.Bytes()
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// --- 1. IRCv3 Line Parsing Tests ---

func TestParseIRCLine_PRIVMSGAndTags(t *testing.T) {
	line := `@badge-info=subscriber/36;badges=subscriber/36,moderator/1;color=#FF4500;display-name=Forsen_Baj;emotes=25:0-4,12-16/1902:6-10;id=msg-1234;system-msg=hello\sworld\:foo\\bar\r\n\\s :forsen_baj!forsen_baj@forsen_baj.tmi.twitch.tv PRIVMSG #forsen :Kappa Keepo Kappa`

	irc := ParseIRCLine(line)
	if irc == nil {
		t.Fatal("expected parsed IRCMessage, got nil")
	}
	if irc.Command != "PRIVMSG" {
		t.Fatalf("command = %q, want PRIVMSG", irc.Command)
	}
	if irc.Nick() != "forsen_baj" {
		t.Fatalf("nick = %q, want forsen_baj", irc.Nick())
	}
	if len(irc.Params) != 1 || irc.Params[0] != "#forsen" {
		t.Fatalf("params = %v, want [#forsen]", irc.Params)
	}
	if irc.Trailing != "Kappa Keepo Kappa" {
		t.Fatalf("trailing = %q, want %q", irc.Trailing, "Kappa Keepo Kappa")
	}

	// Verify single-pass IRCv3 tag unescaping (including \\s -> \s, NOT \<space>).
	wantUnescaped := "hello world;foo\\bar\r\n\\s"
	if got := irc.Tags["system-msg"]; got != wantUnescaped {
		t.Fatalf("system-msg unescaped = %q, want %q", got, wantUnescaped)
	}

	msg, ok := IRCMessageToChatMessage(irc, 14250)
	if !ok {
		t.Fatal("expected IRCMessageToChatMessage ok=true")
	}
	if msg.ID != "msg-1234" || msg.OffsetMS != 14250 || msg.User != "Forsen_Baj" || msg.Color != "#FF4500" {
		t.Fatalf("unexpected message header: %+v", msg)
	}
	if msg.Type != "" || msg.SystemMsg != "" {
		t.Fatalf("normal PRIVMSG must omit Type and SystemMsg, got type=%q sys=%q", msg.Type, msg.SystemMsg)
	}
	if len(msg.Badges) != 2 || msg.Badges[0] != "subscriber/36" || msg.Badges[1] != "moderator/1" {
		t.Fatalf("badges = %v, want [subscriber/36 moderator/1]", msg.Badges)
	}

	wantEmotes := []TwitchEmotePos{
		{Start: 0, End: 4, ID: "25"},
		{Start: 6, End: 10, ID: "1902"},
		{Start: 12, End: 16, ID: "25"},
	}
	if len(msg.TwitchEmotes) != len(wantEmotes) {
		t.Fatalf("emotes = %+v, want %+v", msg.TwitchEmotes, wantEmotes)
	}
	for i := range wantEmotes {
		if msg.TwitchEmotes[i] != wantEmotes[i] {
			t.Fatalf("emotes[%d] = %+v, want %+v", i, msg.TwitchEmotes[i], wantEmotes[i])
		}
	}
	if code := ExtractEmoteCode(msg.Text, 0, 4); code != "Kappa" {
		t.Fatalf("ExtractEmoteCode(0,4) = %q, want Kappa", code)
	}
	if code := ExtractEmoteCode(msg.Text, 6, 10); code != "Keepo" {
		t.Fatalf("ExtractEmoteCode(6,10) = %q, want Keepo", code)
	}
}

func TestParseIRCLine_USERNOTICEAndActionAndPing(t *testing.T) {
	t.Run("USERNOTICE", func(t *testing.T) {
		line := `@badges=subscriber/24;color=#1E90FF;display-name=SubBaj;emotes=521050:0-6;id=sub-99;login=subbaj;msg-id=resub;system-msg=SubBaj\ssubscribed\sat\sTier\s1.\sThey've\ssubscribed\sfor\s24\smonths! :tmi.twitch.tv USERNOTICE #forsen :forsenE two years`
		irc := ParseIRCLine(line)
		if irc == nil || irc.Command != "USERNOTICE" {
			t.Fatalf("expected USERNOTICE, got %+v", irc)
		}
		msg, ok := IRCMessageToChatMessage(irc, 60000)
		if !ok {
			t.Fatal("expected ok=true for USERNOTICE")
		}
		if msg.Type != "resub" {
			t.Fatalf("Type = %q, want resub", msg.Type)
		}
		if msg.SystemMsg != "SubBaj subscribed at Tier 1. They've subscribed for 24 months!" {
			t.Fatalf("SystemMsg = %q", msg.SystemMsg)
		}
		if msg.Text != "forsenE two years" {
			t.Fatalf("Text = %q", msg.Text)
		}
		if len(msg.TwitchEmotes) != 1 || msg.TwitchEmotes[0] != (TwitchEmotePos{Start: 0, End: 6, ID: "521050"}) {
			t.Fatalf("TwitchEmotes = %+v", msg.TwitchEmotes)
		}
	})

	t.Run("ACTION", func(t *testing.T) {
		line := "@id=act-1 :alice!alice@alice.tmi.twitch.tv PRIVMSG #forsen :\x01ACTION dances happily\x01"
		irc := ParseIRCLine(line)
		msg, ok := IRCMessageToChatMessage(irc, 1000)
		if !ok {
			t.Fatal("expected ok=true")
		}
		if msg.User != "alice" || msg.Type != "action" || msg.Text != "dances happily" {
			t.Fatalf("unexpected ACTION msg: %+v", msg)
		}
	})

	t.Run("PING", func(t *testing.T) {
		irc := ParseIRCLine("PING :tmi.twitch.tv\r\n")
		if irc == nil || irc.Command != "PING" || irc.Trailing != "tmi.twitch.tv" {
			t.Fatalf("unexpected PING: %+v", irc)
		}
		if _, ok := IRCMessageToChatMessage(irc, 0); ok {
			t.Fatal("PING must not convert to chat message")
		}
	})
}

// --- 2. Wire Schema, Gzip Round-Trip & 5-Minute Bucketing Tests ---

func TestTwitchEmotePosAndChunkGzipRoundTrip(t *testing.T) {
	pos := TwitchEmotePos{Start: 0, End: 6, ID: "521050"}
	raw, err := json.Marshal(pos)
	if err != nil {
		t.Fatalf("marshal TwitchEmotePos: %v", err)
	}
	if string(raw) != `[0,6,"521050"]` {
		t.Fatalf("TwitchEmotePos JSON = %s, want [0,6,\"521050\"]", string(raw))
	}

	var decodedPos TwitchEmotePos
	if err := json.Unmarshal(raw, &decodedPos); err != nil {
		t.Fatalf("unmarshal TwitchEmotePos: %v", err)
	}
	if decodedPos != pos {
		t.Fatalf("decoded = %+v, want %+v", decodedPos, pos)
	}

	chunk := Chunk{
		ChunkIndex: 2,
		StartMS:    600_000,
		EndMS:      900_000,
		Messages: []Message{
			{
				ID:           "msg-uuid-1",
				OffsetMS:     614_250,
				User:         "viewer_name",
				Color:        "#FF4500",
				Badges:       []string{"subscriber/36"},
				Text:         "forsenE LULE",
				TwitchEmotes: []TwitchEmotePos{{Start: 0, End: 6, ID: "521050"}},
			},
			{
				ID:        "msg-uuid-2",
				OffsetMS:  620_000,
				User:      "sub_viewer",
				Text:      "pog",
				Type:      "resub",
				SystemMsg: "sub_viewer resubscribed!",
			},
		},
	}

	// Verify normal PRIVMSG JSON omits "type" and "sys".
	msgJSON, err := json.Marshal(chunk.Messages[0])
	if err != nil {
		t.Fatalf("marshal msg: %v", err)
	}
	if strings.Contains(string(msgJSON), `"type"`) || strings.Contains(string(msgJSON), `"sys"`) {
		t.Fatalf("normal PRIVMSG should omit type/sys, got: %s", string(msgJSON))
	}
	if !strings.Contains(string(msgJSON), `"te":[[0,6,"521050"]]`) {
		t.Fatalf("expected compact te encoding, got: %s", string(msgJSON))
	}

	gz, err := EncodeChunkGzip(chunk)
	if err != nil {
		t.Fatalf("EncodeChunkGzip: %v", err)
	}
	got, err := DecodeChunkGzip(gz)
	if err != nil {
		t.Fatalf("DecodeChunkGzip: %v", err)
	}
	if got.ChunkIndex != chunk.ChunkIndex || got.StartMS != chunk.StartMS || got.EndMS != chunk.EndMS {
		t.Fatalf("chunk header mismatch: got %+v, want %+v", got, chunk)
	}
	if len(got.Messages) != 2 || got.Messages[0].ID != "msg-uuid-1" || got.Messages[1].Type != "resub" {
		t.Fatalf("chunk messages mismatch: %+v", got.Messages)
	}
	if len(got.Messages[0].TwitchEmotes) != 1 || got.Messages[0].TwitchEmotes[0] != pos {
		t.Fatalf("chunk emotes mismatch: %+v", got.Messages[0].TwitchEmotes)
	}
}

func TestBucketingAndRollover(t *testing.T) {
	cases := []struct {
		offsetMS int64
		wantIdx  int
	}{
		{-100, 0},
		{0, 0},
		{299_999, 0},
		{300_000, 1},
		{599_999, 1},
		{600_000, 2},
		{905_000, 3},
	}
	for _, tc := range cases {
		if got := ChunkIndexForOffset(tc.offsetMS, DefaultBucketMS); got != tc.wantIdx {
			t.Errorf("ChunkIndexForOffset(%d) = %d, want %d", tc.offsetMS, got, tc.wantIdx)
		}
	}

	archiveID := uuid.New()
	store := newFakeObjectStore()
	fakeDB := newFakeEmoteDB()
	clock := &atomicClock{}

	rec, err := NewLiveRecorder(LiveRecorderConfig{
		ArchiveID:    archiveID,
		ChannelLogin: "forsen",
		Clock:        clock,
		BucketMS:     DefaultBucketMS,
		Logger:       discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewLiveRecorder: %v", err)
	}
	rec.store = store
	rec.db = fakeDB

	ctx := context.Background()
	// Record message in chunk 0, then jump straight to chunk 2 (leaving chunk 1 as an empty gap).
	rec.recordMessage(ctx, Message{ID: "m1", OffsetMS: 10_000, User: "u1", Text: "first"})
	rec.recordMessage(ctx, Message{ID: "m2", OffsetMS: 610_000, User: "u2", Text: "third bucket"})
	rec.rolloverWG.Wait()

	if err := rec.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	if rec.ChunkCount() != 3 {
		t.Fatalf("ChunkCount() = %d, want 3", rec.ChunkCount())
	}

	for idx, wantMsgs := range []int{1, 0, 1} {
		obj, ok := store.get(ChunkKey(archiveID, idx))
		if !ok {
			t.Fatalf("missing chunk %d in store", idx)
		}
		if obj.contentType != "application/json" || obj.contentEncoding != "gzip" {
			t.Fatalf("chunk %d headers = (%q, %q)", idx, obj.contentType, obj.contentEncoding)
		}
		decoded, err := DecodeChunkGzip(obj.data)
		if err != nil {
			t.Fatalf("decode chunk %d: %v", idx, err)
		}
		if decoded.ChunkIndex != idx || len(decoded.Messages) != wantMsgs {
			t.Fatalf("chunk %d decoded = (idx=%d, msgs=%d), want (idx=%d, msgs=%d)",
				idx, decoded.ChunkIndex, len(decoded.Messages), idx, wantMsgs)
		}
	}

	manifestObj, ok := store.get(ManifestKey(archiveID))
	if !ok {
		t.Fatal("missing manifest.json in store")
	}
	var m Manifest
	if err := json.Unmarshal(manifestObj.data, &m); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if m.ChunkCount != 3 || m.BucketMS != DefaultBucketMS || m.Version != ManifestVersion {
		t.Fatalf("unexpected manifest: %+v", m)
	}
	if fakeDB.manifestKey != ManifestKey(archiveID) || fakeDB.chatChunkCount != 3 {
		t.Fatalf("db manifest update = (%q, %d), want (%q, 3)", fakeDB.manifestKey, fakeDB.chatChunkCount, ManifestKey(archiveID))
	}
}

// --- 3. 7TV / BTTV / FFZ / Badges & MirrorTwitchEmote Tests ---

func TestEmoteMirror_SnapshotChannelAndDeduplication(t *testing.T) {
	pngBytes := makeTestPNG(t, 56, 56)
	var downloadCounts sync.Map // path -> *atomic.Int32
	incDownload := func(p string) {
		v, _ := downloadCounts.LoadOrStore(p, &atomic.Int32{})
		v.(*atomic.Int32).Add(1)
	}

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/7tv/v3/users/twitch/22484632":
			// Protocol-relative host URL (//host/...) + zero-width emote (flags & 1 == 1).
			hostNoScheme := strings.TrimPrefix(srv.URL, "http:")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"emote_set": {
					"id": "set1",
					"emotes": [
						{
							"id": "01F6MDFCSR0000W57B00000000",
							"name": "LULE",
							"flags": 0,
							"data": {
								"id": "01F6MDFCSR0000W57B00000000",
								"name": "LULE",
								"flags": 0,
								"animated": false,
								"host": {
									"url": "` + hostNoScheme + `/cdn/7tv/LULE",
									"files": [
										{"name": "1x.webp", "width": 28, "height": 28, "format": "WEBP"},
										{"name": "2x.webp", "width": 56, "height": 56, "format": "WEBP"}
									]
								}
							}
						},
						{
							"id": "01ZW0000000000000000000001",
							"name": "cvHazmat",
							"flags": 1,
							"data": {
								"id": "01ZW0000000000000000000001",
								"name": "cvHazmat",
								"flags": 0,
								"animated": false,
								"host": {
									"url": "` + srv.URL + `/cdn/7tv/cvHazmat",
									"files": [
										{"name": "2x.png", "width": 64, "height": 64, "format": "PNG"}
									]
								}
							}
						}
					]
				}
			}`))
		case "/7tv/v3/emote-sets/global":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"global","emotes":[]}`))

		case "/bttv/3/cached/users/twitch/22484632":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"channelEmotes": [
					{"id": "5e76d338d6581c3724c0f0b2", "code": "forsenCD", "imageType": "png", "animated": false}
				],
				"sharedEmotes": [
					{"id": "5f1b0186cf6d2144653d2970", "code": "modCheck", "imageType": "gif", "animated": true}
				]
			}`))
		case "/bttv/3/cached/emotes/global":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[
				{"id": "54fa8f1401e468494b85b537", "code": ":tf:", "imageType": "png", "animated": false}
			]`))

		case "/ffz/v1/room/id/22484632":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"room": {"set": 99},
				"sets": {
					"99": {
						"id": 99,
						"emoticons": [
							{
								"id": 25927,
								"name": "CatBag",
								"width": 28,
								"height": 28,
								"urls": {
									"1": "` + srv.URL + `/cdn/ffz/25927/1",
									"2": "` + srv.URL + `/cdn/ffz/25927/2"
								}
							}
						]
					}
				}
			}`))
		case "/ffz/v1/set/global":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"default_sets": [3],
				"sets": {
					"3": {
						"id": 3,
						"emoticons": [
							{
								"id": 3,
								"name": "ZreknarF",
								"width": 32,
								"height": 32,
								"urls": {"2": "` + srv.URL + `/cdn/ffz/3/2"}
							}
						]
					}
				}
			}`))

		case "/cdn/7tv/LULE/2x.webp":
			incDownload(r.URL.Path)
			w.Header().Set("Content-Type", "image/webp")
			_, _ = w.Write([]byte("RIFF\x18\x00\x00\x00WEBPVP8L\x0c\x00\x00\x00\x2f\x37\x00\x0e\x00\x00\x00\x00\x00"))
		case "/cdn/bttv/emote/5f1b0186cf6d2144653d2970/2x":
			incDownload(r.URL.Path)
			w.Header().Set("Content-Type", "image/gif")
			_, _ = w.Write([]byte("GIF89a\x01\x00\x01\x00\x00\x00\x00;"))
		default:
			if strings.HasPrefix(r.URL.Path, "/cdn/") {
				incDownload(r.URL.Path)
				w.Header().Set("Content-Type", "image/png")
				_, _ = w.Write(pngBytes)
				return
			}
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Note: normalizeURL turns //host into https://host, so for local httptest HTTP server
	// rewrite the 7TV protocol-relative test URL via custom transport that routes https -> http.
	httpClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Scheme == "https" && req.URL.Host == strings.TrimPrefix(srv.URL, "http://") {
				cp := req.Clone(req.Context())
				cp.URL.Scheme = "http"
				return http.DefaultTransport.RoundTrip(cp)
			}
			return http.DefaultTransport.RoundTrip(req)
		}),
	}

	store := newFakeObjectStore()
	fakeDB := newFakeEmoteDB()
	mirror := NewEmoteMirror(nil, nil, nil, httpClient, discardLogger())
	mirror.db = fakeDB
	mirror.store = store
	mirror.helix = &fakeHelixBadges{
		global: []twitch.BadgeSet{
			{
				SetID: "moderator",
				Versions: []twitch.BadgeVersion{
					{ID: "1", ImageURL2x: srv.URL + "/cdn/badges/moderator/1"},
				},
			},
			{
				SetID: "subscriber",
				Versions: []twitch.BadgeVersion{
					{ID: "0", ImageURL2x: srv.URL + "/cdn/badges/sub-global/0"},
				},
			},
		},
		channel: []twitch.BadgeSet{
			{
				SetID: "subscriber",
				Versions: []twitch.BadgeVersion{
					{ID: "0", ImageURL2x: srv.URL + "/cdn/badges/sub-channel/0"},
					{ID: "36", ImageURL2x: srv.URL + "/cdn/badges/sub-channel/36"},
				},
			},
		},
	}
	mirror.sevenTVBaseURL = srv.URL + "/7tv"
	mirror.bttvBaseURL = srv.URL + "/bttv"
	mirror.bttvCDNBaseURL = srv.URL + "/cdn/bttv"
	mirror.ffzBaseURL = srv.URL + "/ffz"

	manifest, err := mirror.SnapshotChannel(context.Background(), "22484632")
	if err != nil {
		t.Fatalf("SnapshotChannel: %v", err)
	}

	// Verify badges (including channel subscriber/0 override).
	if got := manifest.Badges["moderator/1"]; got != "/media/assets/badges/moderator/1/2x.png" {
		t.Fatalf("moderator/1 badge = %q", got)
	}
	if got := manifest.Badges["subscriber/36"]; got != "/media/assets/badges/subscriber/36/2x.png" {
		t.Fatalf("subscriber/36 badge = %q", got)
	}

	// Verify 7TV regular + zero-width emote.
	lule, ok := manifest.Emotes["LULE"]
	if !ok {
		t.Fatal("missing LULE emote in manifest")
	}
	if lule.Provider != db.Provider7TV || lule.URL != "/media/assets/emotes/7tv/01F6MDFCSR0000W57B00000000/2x.webp" || lule.ZeroWidth || lule.Width != 56 {
		t.Fatalf("unexpected LULE: %+v", lule)
	}
	zw, ok := manifest.Emotes["cvHazmat"]
	if !ok || !zw.ZeroWidth || zw.URL != "/media/assets/emotes/7tv/01ZW0000000000000000000001/2x.png" {
		t.Fatalf("unexpected zero-width emote: %+v (ok=%v)", zw, ok)
	}

	// Verify BTTV channel, shared, and global emotes.
	if e, ok := manifest.Emotes["forsenCD"]; !ok || e.Provider != db.ProviderBTTV || e.URL != "/media/assets/emotes/bttv/5e76d338d6581c3724c0f0b2/2x.png" {
		t.Fatalf("unexpected BTTV channel emote: %+v (ok=%v)", e, ok)
	}
	if e, ok := manifest.Emotes["modCheck"]; !ok || e.Provider != db.ProviderBTTV || e.URL != "/media/assets/emotes/bttv/5f1b0186cf6d2144653d2970/2x.gif" {
		t.Fatalf("unexpected BTTV shared emote: %+v (ok=%v)", e, ok)
	}
	if e, ok := manifest.Emotes[":tf:"]; !ok || e.Provider != db.ProviderBTTV {
		t.Fatalf("unexpected BTTV global emote: %+v (ok=%v)", e, ok)
	}

	// Verify FFZ channel & global emotes (2x dimensions).
	if e, ok := manifest.Emotes["CatBag"]; !ok || e.Provider != db.ProviderFFZ || e.Width != 56 || e.Height != 56 {
		t.Fatalf("unexpected FFZ channel emote: %+v (ok=%v)", e, ok)
	}
	if e, ok := manifest.Emotes["ZreknarF"]; !ok || e.Provider != db.ProviderFFZ || e.Width != 64 {
		t.Fatalf("unexpected FFZ global emote: %+v (ok=%v)", e, ok)
	}

	// Second snapshot on a fresh EmoteMirror sharing the same DB must perform ZERO CDN downloads!
	mirror2 := NewEmoteMirror(nil, nil, nil, httpClient, discardLogger())
	mirror2.db = fakeDB
	mirror2.store = store
	mirror2.helix = mirror.helix
	mirror2.sevenTVBaseURL = mirror.sevenTVBaseURL
	mirror2.bttvBaseURL = mirror.bttvBaseURL
	mirror2.bttvCDNBaseURL = mirror.bttvCDNBaseURL
	mirror2.ffzBaseURL = mirror.ffzBaseURL

	if _, err := mirror2.SnapshotChannel(context.Background(), "22484632"); err != nil {
		t.Fatalf("second SnapshotChannel: %v", err)
	}
	downloadCounts.Range(func(key, val any) bool {
		if n := val.(*atomic.Int32).Load(); n != 1 {
			t.Errorf("asset %s was downloaded %d times, want 1 (DB dedup failed)", key, n)
		}
		return true
	})
}

func TestEmoteMirror_PartialProviderResilience(t *testing.T) {
	pngBytes := makeTestPNG(t, 28, 28)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/ffz/"):
			// Simulate FFZ outage!
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		case r.URL.Path == "/bttv/3/cached/emotes/global":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"id":"abc","code":"KappaPride","imageType":"png"}]`))
		case strings.HasPrefix(r.URL.Path, "/cdn/"):
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mirror := NewEmoteMirror(nil, nil, nil, srv.Client(), discardLogger())
	mirror.store = newFakeObjectStore()
	mirror.db = newFakeEmoteDB()
	mirror.sevenTVBaseURL = srv.URL + "/7tv"
	mirror.bttvBaseURL = srv.URL + "/bttv"
	mirror.bttvCDNBaseURL = srv.URL + "/cdn"
	mirror.ffzBaseURL = srv.URL + "/ffz"

	manifest, err := mirror.SnapshotChannel(context.Background(), "22484632")
	if err != nil {
		t.Fatalf("expected graceful degradation when FFZ fails, got err: %v", err)
	}
	if _, ok := manifest.Emotes["KappaPride"]; !ok {
		t.Fatalf("expected BTTV emote to still succeed during FFZ outage, got: %+v", manifest.Emotes)
	}
}

func TestEmoteMirror_MirrorTwitchEmoteConcurrentDedup(t *testing.T) {
	pngBytes := makeTestPNG(t, 56, 56)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/emoticons/v2/521050/default/dark/2.0" {
			hits.Add(1)
			time.Sleep(15 * time.Millisecond)
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	store := newFakeObjectStore()
	fakeDB := newFakeEmoteDB()
	mirror := NewEmoteMirror(nil, nil, nil, srv.Client(), discardLogger())
	mirror.store = store
	mirror.db = fakeDB
	mirror.twitchEmoteCDNBaseURL = srv.URL

	const workers = 32
	var wg sync.WaitGroup
	urls := make([]string, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			urls[idx], errs[idx] = mirror.MirrorTwitchEmote(context.Background(), "521050")
		}(i)
	}
	wg.Wait()

	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d err: %v", i, errs[i])
		}
		if urls[i] != "/media/assets/emotes/twitch/521050/2x.png" {
			t.Fatalf("worker %d url = %q", i, urls[i])
		}
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("CDN hits = %d, want exactly 1 under concurrent chat spam", got)
	}
}

// --- 4. LiveRecorder WebSocket End-to-End Test ---

func TestLiveRecorder_WebSocketFlow(t *testing.T) {
	pngBytes := makeTestPNG(t, 56, 56)
	var gotPong atomic.Bool
	var gotJoin atomic.Bool
	serverDone := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/irc" {
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() {
				_ = conn.Close(websocket.StatusNormalClosure, "done")
				close(serverDone)
			}()

			ctx := r.Context()
			// Read handshake (PASS, NICK, CAP REQ, JOIN).
			for i := 0; i < 4; i++ {
				_, data, err := conn.Read(ctx)
				if err != nil {
					return
				}
				line := strings.TrimSpace(string(data))
				if line == "JOIN #forsen" {
					gotJoin.Store(true)
				}
			}

			// Send PING and verify PONG.
			_ = conn.Write(ctx, websocket.MessageText, []byte("PING :tmi.twitch.tv\r\n"))
			_, data, err := conn.Read(ctx)
			if err == nil && strings.TrimSpace(string(data)) == "PONG :tmi.twitch.tv" {
				gotPong.Store(true)
			}

			// Send a batched frame with PRIVMSG (containing native Twitch emote) + USERNOTICE.
			batch := strings.Join([]string{
				"@badges=subscriber/36;color=#FF4500;display-name=Baj1;emotes=521050:0-6;id=live-1 :baj1!baj1@baj1.tmi.twitch.tv PRIVMSG #forsen :forsenE hello",
				"@badges=moderator/1;color=#00FF00;display-name=ModBaj;id=live-2;msg-id=resub;system-msg=ModBaj\\sresubscribed! :tmi.twitch.tv USERNOTICE #forsen :pog",
			}, "\r\n") + "\r\n"
			_ = conn.Write(ctx, websocket.MessageText, []byte(batch))

			// Wait until client disconnects.
			for {
				if _, _, err := conn.Read(ctx); err != nil {
					return
				}
			}
		}
		if r.URL.Path == "/emoticons/v2/521050/default/dark/2.0" {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	store := newFakeObjectStore()
	fakeDB := newFakeEmoteDB()
	mirror := NewEmoteMirror(nil, nil, nil, srv.Client(), discardLogger())
	mirror.store = store
	mirror.db = fakeDB
	mirror.sevenTVBaseURL = srv.URL + "/none"
	mirror.bttvBaseURL = srv.URL + "/none"
	mirror.ffzBaseURL = srv.URL + "/none"
	mirror.twitchEmoteCDNBaseURL = srv.URL

	clock := &atomicClock{}
	clock.ms.Store(42_500)
	archiveID := uuid.New()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/irc"
	rec, err := NewLiveRecorder(LiveRecorderConfig{
		ArchiveID:     archiveID,
		ChannelLogin:  "forsen",
		BroadcasterID: "22484632",
		Clock:         clock,
		IRCURL:        wsURL,
		BucketMS:      DefaultBucketMS,
		TailFlush:     50 * time.Millisecond,
		EmoteRefresh:  time.Hour,
		Mirror:        mirror,
		Logger:        discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewLiveRecorder: %v", err)
	}
	rec.store = store
	rec.db = fakeDB

	runCtx, cancel := context.WithCancel(context.Background())
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- rec.Run(runCtx)
	}()

	// Wait until tail flush commits chunk 0 and lazy emote mirror finishes.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if rec.ChunkCount() >= 1 && gotPong.Load() {
			if _, ok := store.get("assets/emotes/twitch/521050/2x.png"); ok {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}

	cancel()
	if err := <-runErrCh; err != nil {
		t.Fatalf("LiveRecorder.Run: %v", err)
	}
	<-serverDone

	if !gotJoin.Load() || !gotPong.Load() {
		t.Fatalf("expected JOIN and PONG (join=%v pong=%v)", gotJoin.Load(), gotPong.Load())
	}

	chunkObj, ok := store.get(ChunkKey(archiveID, 0))
	if !ok {
		t.Fatal("expected sealed chunk 0")
	}
	chunk, err := DecodeChunkGzip(chunkObj.data)
	if err != nil {
		t.Fatalf("DecodeChunkGzip: %v", err)
	}
	if len(chunk.Messages) != 2 {
		t.Fatalf("chunk messages = %d, want 2", len(chunk.Messages))
	}
	if chunk.Messages[0].OffsetMS != 42_500 || chunk.Messages[0].User != "Baj1" {
		t.Fatalf("msg[0] = %+v", chunk.Messages[0])
	}
	if chunk.Messages[1].Type != "resub" || chunk.Messages[1].SystemMsg != "ModBaj resubscribed!" {
		t.Fatalf("msg[1] = %+v", chunk.Messages[1])
	}

	manifestObj, ok := store.get(ManifestKey(archiveID))
	if !ok {
		t.Fatal("expected manifest.json")
	}
	var m Manifest
	if err := json.Unmarshal(manifestObj.data, &m); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if m.ChunkCount != 1 {
		t.Fatalf("manifest.ChunkCount = %d, want 1", m.ChunkCount)
	}
	if fe, ok := m.Emotes["forsenE"]; !ok || fe.Provider != db.ProviderTwitch || fe.URL != "/media/assets/emotes/twitch/521050/2x.png" {
		t.Fatalf("expected lazily mirrored forsenE in manifest, got %+v (ok=%v)", fe, ok)
	}
}

func TestLiveRecorder_RealTimeMicroBatchPublishing(t *testing.T) {
	pngBytes := makeTestPNG(t, 56, 56)
	sendBurstCh := make(chan struct{})
	serverDone := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/irc" {
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() {
				_ = conn.Close(websocket.StatusNormalClosure, "done")
				close(serverDone)
			}()

			ctx := r.Context()
			for i := 0; i < 4; i++ {
				if _, _, err := conn.Read(ctx); err != nil {
					return
				}
			}

			// 1. Send single message with native Twitch emote immediately.
			first := "@color=#FF4500;display-name=FirstBaj;emotes=521050:0-6;id=rt-0 :firstbaj!firstbaj@firstbaj.tmi.twitch.tv PRIVMSG #forsen :forsenE live\r\n"
			_ = conn.Write(ctx, websocket.MessageText, []byte(first))

			select {
			case <-sendBurstCh:
			case <-ctx.Done():
				return
			}

			// 2. Send a 12-message spam burst to verify micro-batching (max 5/frame).
			var lines []string
			for i := 1; i <= 12; i++ {
				lines = append(lines, "@display-name=Spammer;id=rt-"+string(rune('a'+i-1))+" :spammer!spammer@spammer.tmi.twitch.tv PRIVMSG #forsen :LULE")
			}
			_ = conn.Write(ctx, websocket.MessageText, []byte(strings.Join(lines, "\r\n")+"\r\n"))

			for {
				if _, _, err := conn.Read(ctx); err != nil {
					return
				}
			}
		}
		if r.URL.Path == "/emoticons/v2/521050/default/dark/2.0" {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	bus := events.NewBus()
	defer bus.Close()

	subCtx, cancelSub := context.WithCancel(context.Background())
	defer cancelSub()
	chatCh := bus.Subscribe(subCtx, events.TopicChat)

	store := newFakeObjectStore()
	fakeDB := newFakeEmoteDB()
	mirror := NewEmoteMirror(nil, nil, nil, srv.Client(), discardLogger())
	mirror.store = store
	mirror.db = fakeDB
	mirror.sevenTVBaseURL = srv.URL + "/none"
	mirror.bttvBaseURL = srv.URL + "/none"
	mirror.ffzBaseURL = srv.URL + "/none"
	mirror.twitchEmoteCDNBaseURL = srv.URL

	clock := &atomicClock{}
	clock.ms.Store(15_250)
	archiveID := uuid.New()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/irc"
	rec, err := NewLiveRecorder(LiveRecorderConfig{
		ArchiveID:     archiveID,
		ChannelLogin:  "forsen",
		BroadcasterID: "22484632",
		Clock:         clock,
		IRCURL:        wsURL,
		BucketMS:      DefaultBucketMS,
		TailFlush:     30 * time.Second, // Intentionally long to prove SSE does NOT wait for MinIO tail flush.
		LiveFlush:     50 * time.Millisecond,
		LiveBatchMax:  5,
		Events:        bus,
		EmoteRefresh:  time.Hour,
		Mirror:        mirror,
		Logger:        discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewLiveRecorder: %v", err)
	}
	rec.store = store
	rec.db = fakeDB

	runCtx, cancelRun := context.WithCancel(context.Background())
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- rec.Run(runCtx)
	}()

	// Expect first message promptly (well under 30s TailFlush).
	var gotIDs []string
	var sawMirroredEmote bool
	waitFirst := time.After(2 * time.Second)
	for len(gotIDs) == 0 {
		select {
		case evt := <-chatCh:
			if evt.Type != events.ChatMessages {
				t.Fatalf("event type = %q, want %q", evt.Type, events.ChatMessages)
			}
			if evt.Scope["archive_id"] != archiveID.String() {
				t.Fatalf("event scope archive_id = %q, want %q", evt.Scope["archive_id"], archiveID.String())
			}
			batch, ok := evt.Data.(LiveChatBatch)
			if !ok {
				t.Fatalf("event data type = %T, want LiveChatBatch", evt.Data)
			}
			if fe, ok := batch.Emotes["forsenE"]; ok && fe.URL == "/media/assets/emotes/twitch/521050/2x.png" {
				sawMirroredEmote = true
			}
			for _, m := range batch.Messages {
				gotIDs = append(gotIDs, m.ID)
			}
		case <-waitFirst:
			t.Fatal("timed out waiting for immediate real-time chat.messages event")
		}
	}
	if gotIDs[0] != "rt-0" {
		t.Fatalf("first message id = %q, want rt-0", gotIDs[0])
	}

	// Trigger 12-message burst and verify bounded micro-batches (<= 5 messages each).
	clock.ms.Store(16_500)
	close(sendBurstCh)

	burstDeadline := time.After(2 * time.Second)
	for len(gotIDs) < 13 || !sawMirroredEmote {
		select {
		case evt := <-chatCh:
			batch, ok := evt.Data.(LiveChatBatch)
			if !ok {
				t.Fatalf("event data type = %T, want LiveChatBatch", evt.Data)
			}
			if len(batch.Messages) > 5 {
				t.Fatalf("live micro-batch exceeded LiveBatchMax=5: got %d messages", len(batch.Messages))
			}
			if fe, ok := batch.Emotes["forsenE"]; ok && fe.URL == "/media/assets/emotes/twitch/521050/2x.png" {
				sawMirroredEmote = true
			}
			for _, m := range batch.Messages {
				gotIDs = append(gotIDs, m.ID)
			}
		case <-burstDeadline:
			t.Fatalf("timed out waiting for live burst/emote: gotIDs=%d sawMirroredEmote=%v", len(gotIDs), sawMirroredEmote)
		}
	}

	// Verify strict FIFO order across all 13 messages.
	if len(gotIDs) != 13 {
		t.Fatalf("got %d live messages, want 13", len(gotIDs))
	}
	for i := 1; i <= 12; i++ {
		want := "rt-" + string(rune('a'+i-1))
		if gotIDs[i] != want {
			t.Fatalf("gotIDs[%d] = %q, want %q (FIFO order broken)", i, gotIDs[i], want)
		}
	}

	// Stop recorder and verify the 5-minute gzipped chunk in MinIO still contains all 13 messages.
	cancelRun()
	if err := <-runErrCh; err != nil {
		t.Fatalf("LiveRecorder.Run: %v", err)
	}
	<-serverDone

	chunkObj, ok := store.get(ChunkKey(archiveID, 0))
	if !ok {
		t.Fatal("expected sealed chunk 0 in store")
	}
	chunk, err := DecodeChunkGzip(chunkObj.data)
	if err != nil {
		t.Fatalf("DecodeChunkGzip: %v", err)
	}
	if len(chunk.Messages) != 13 {
		t.Fatalf("sealed chunk messages = %d, want 13", len(chunk.Messages))
	}
}

func TestLiveRecorder_ResumePreservesPriorChunksAndActiveBucket(t *testing.T) {
	pngBytes := makeTestPNG(t, 56, 56)
	var twitchEmoteHits atomic.Int32
	var bttvPhase atomic.Int32 // 1 = Session 1, 2 = Session 2
	bttvPhase.Store(1)

	session2Connected := make(chan struct{})
	session2SendCh := make(chan string, 8)
	session2Done := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/irc2":
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() {
				_ = conn.Close(websocket.StatusNormalClosure, "done")
				close(session2Done)
			}()

			ctx := r.Context()
			for i := 0; i < 4; i++ {
				if _, _, err := conn.Read(ctx); err != nil {
					return
				}
			}
			close(session2Connected)

			for {
				select {
				case line, ok := <-session2SendCh:
					if !ok {
						return
					}
					if err := conn.Write(ctx, websocket.MessageText, []byte(line+"\r\n")); err != nil {
						return
					}
				case <-ctx.Done():
					return
				}
			}
		case "/bttv/3/cached/emotes/global":
			w.Header().Set("Content-Type", "application/json")
			if bttvPhase.Load() == 1 {
				_, _ = w.Write([]byte(`[{"id":"bttv-old","code":"KappaPride","imageType":"png"}]`))
			} else {
				_, _ = w.Write([]byte(`[{"id":"bttv-new","code":"PagMan","imageType":"png"}]`))
			}
		case "/emoticons/v2/521050/default/dark/2.0":
			twitchEmoteHits.Add(1)
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
		default:
			if strings.HasPrefix(r.URL.Path, "/cdn/") {
				w.Header().Set("Content-Type", "image/png")
				_, _ = w.Write(pngBytes)
				return
			}
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	store := newFakeObjectStore()
	fakeDB := newFakeEmoteDB()
	newMirror := func() *EmoteMirror {
		m := NewEmoteMirror(nil, nil, nil, srv.Client(), discardLogger())
		m.store = store
		m.db = fakeDB
		m.sevenTVBaseURL = srv.URL + "/none"
		m.bttvBaseURL = srv.URL + "/bttv"
		m.bttvCDNBaseURL = srv.URL + "/cdn"
		m.ffzBaseURL = srv.URL + "/none"
		m.twitchEmoteCDNBaseURL = srv.URL
		return m
	}

	archiveID := uuid.New()
	ctx := context.Background()

	// --- Session 1: record chunks 0, 1, and partial chunk 2 (up to 650_000ms) ---
	clock1 := &atomicClock{}
	rec1, err := NewLiveRecorder(LiveRecorderConfig{
		ArchiveID:     archiveID,
		ChannelLogin:  "forsen",
		BroadcasterID: "22484632",
		Clock:         clock1,
		BucketMS:      DefaultBucketMS,
		Mirror:        newMirror(),
		Logger:        discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewLiveRecorder session 1: %v", err)
	}
	rec1.store = store
	rec1.db = fakeDB

	rec1.refreshEmotes(ctx, true)
	// Mirror native Twitch emote 521050 ("forsenE") during Session 1.
	workerCtx, cancelWorker := context.WithCancel(ctx)
	var workerWG sync.WaitGroup
	workerWG.Add(1)
	go func() {
		defer workerWG.Done()
		rec1.emoteMirrorWorker(workerCtx)
	}()

	clock1.ms.Store(10_000)
	rec1.recordMessage(ctx, Message{
		ID:           "pre-c0-1",
		OffsetMS:     10_000,
		User:         "Baj0",
		Text:         "forsenE chunk zero",
		TwitchEmotes: []TwitchEmotePos{{Start: 0, End: 6, ID: "521050"}},
	})
	clock1.ms.Store(320_000)
	rec1.recordMessage(ctx, Message{ID: "pre-c1-1", OffsetMS: 320_000, User: "Baj1", Text: "chunk one a"})
	rec1.recordMessage(ctx, Message{ID: "pre-c1-2", OffsetMS: 350_000, User: "Baj1", Text: "chunk one b"})
	clock1.ms.Store(620_000)
	rec1.recordMessage(ctx, Message{ID: "pre-c2-1", OffsetMS: 620_000, User: "Baj2", Text: "chunk two pre-restart a"})
	clock1.ms.Store(640_000)
	rec1.recordMessage(ctx, Message{ID: "pre-c2-2", OffsetMS: 640_000, User: "Baj2", Text: "chunk two pre-restart b"})
	clock1.ms.Store(650_000)

	// Wait for lazy Twitch emote mirror of 521050 to land in manifest.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rec1.mu.Lock()
		_, mirrored := rec1.manifest.Emotes["forsenE"]
		rec1.mu.Unlock()
		if mirrored {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancelWorker()
	workerWG.Wait()
	rec1.rolloverWG.Wait()

	if err := rec1.Stop(ctx); err != nil {
		t.Fatalf("rec1.Stop: %v", err)
	}
	if rec1.ChunkCount() != 3 {
		t.Fatalf("session 1 ChunkCount = %d, want 3", rec1.ChunkCount())
	}
	if got := twitchEmoteHits.Load(); got != 1 {
		t.Fatalf("session 1 twitch emote CDN hits = %d, want 1", got)
	}

	// --- Session 2: brand new LiveRecorder simulating daemon restart at 650_000ms ---
	bttvPhase.Store(2)
	clock2 := &atomicClock{}
	clock2.ms.Store(650_000)

	wsURL2 := "ws" + strings.TrimPrefix(srv.URL, "http") + "/irc2"
	rec2, err := NewLiveRecorder(LiveRecorderConfig{
		ArchiveID:     archiveID,
		ChannelLogin:  "forsen",
		BroadcasterID: "22484632",
		Clock:         clock2,
		IRCURL:        wsURL2,
		BucketMS:      DefaultBucketMS,
		TailFlush:     50 * time.Millisecond,
		EmoteRefresh:  time.Hour,
		Mirror:        newMirror(),
		Logger:        discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewLiveRecorder session 2: %v", err)
	}
	rec2.store = store
	rec2.db = fakeDB

	runCtx2, cancelRun2 := context.WithCancel(ctx)
	runErrCh2 := make(chan error, 1)
	go func() {
		runErrCh2 <- rec2.Run(runCtx2)
	}()

	select {
	case <-session2Connected:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for session 2 IRC connection")
	}

	// Immediately after Session 2 startup (and initial refreshEmotes), manifest.json
	// must NEVER have been reset to chunk_count=0 and must still contain pre-restart emotes.
	midManifestObj, ok := store.get(ManifestKey(archiveID))
	if !ok {
		t.Fatal("missing manifest.json after session 2 startup")
	}
	var midManifest Manifest
	if err := json.Unmarshal(midManifestObj.data, &midManifest); err != nil {
		t.Fatalf("unmarshal mid manifest: %v", err)
	}
	if midManifest.ChunkCount != 3 {
		t.Fatalf("manifest.ChunkCount right after restart = %d, want 3 (must not reset to 0)", midManifest.ChunkCount)
	}
	if _, ok := midManifest.Emotes["forsenE"]; !ok {
		t.Fatalf("manifest lost previously mirrored Twitch emote forsenE on restart")
	}
	if _, ok := midManifest.Emotes["KappaPride"]; !ok {
		t.Fatalf("manifest lost previously mirrored BTTV emote KappaPride on restart")
	}
	if _, ok := midManifest.Emotes["PagMan"]; !ok {
		t.Fatalf("manifest missing refreshed BTTV emote PagMan after restart")
	}

	// Receive post-restart message in active chunk 2 (referencing already-mirrored forsenE),
	// then advance clock to chunk 3 (915_000ms) and receive rollover message.
	clock2.ms.Store(665_000)
	session2SendCh <- "@display-name=BajPost2;emotes=521050:0-6;id=post-c2-3 :bajpost2!bajpost2@bajpost2.tmi.twitch.tv PRIVMSG #forsen :forsenE post-restart in chunk 2"

	// Wait until chunk 2 tail flush includes the new message.
	deadline2 := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline2) {
		if obj, ok := store.get(ChunkKey(archiveID, 2)); ok {
			if ch, err := DecodeChunkGzip(obj.data); err == nil && len(ch.Messages) == 3 {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}

	clock2.ms.Store(915_000)
	session2SendCh <- "@display-name=BajPost3;id=post-c3-1 :bajpost3!bajpost3@bajpost3.tmi.twitch.tv PRIVMSG #forsen :chunk three post-rollover"

	deadline3 := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline3) {
		if rec2.ChunkCount() >= 4 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	cancelRun2()
	if err := <-runErrCh2; err != nil {
		t.Fatalf("rec2.Run: %v", err)
	}
	close(session2SendCh)
	<-session2Done

	// Verify chunk 0 & chunk 1 STILL hold all original pre-restart messages (NOT wiped to []).
	assertChunkIDs := func(idx int, wantIDs []string) {
		t.Helper()
		obj, ok := store.get(ChunkKey(archiveID, idx))
		if !ok {
			t.Fatalf("missing chunk %d in store", idx)
		}
		ch, err := DecodeChunkGzip(obj.data)
		if err != nil {
			t.Fatalf("decode chunk %d: %v", idx, err)
		}
		if len(ch.Messages) != len(wantIDs) {
			t.Fatalf("chunk %d messages = %d (%+v), want %d (%v)", idx, len(ch.Messages), ch.Messages, len(wantIDs), wantIDs)
		}
		for i, wantID := range wantIDs {
			if ch.Messages[i].ID != wantID {
				t.Errorf("chunk %d msg[%d].ID = %q, want %q", idx, i, ch.Messages[i].ID, wantID)
			}
		}
	}

	assertChunkIDs(0, []string{"pre-c0-1"})
	assertChunkIDs(1, []string{"pre-c1-1", "pre-c1-2"})
	assertChunkIDs(2, []string{"pre-c2-1", "pre-c2-2", "post-c2-3"})
	assertChunkIDs(3, []string{"post-c3-1"})

	// Verify final manifest preserves emotes, monotonic chunk_count=4, and did NOT re-download forsenE.
	finalManifestObj, ok := store.get(ManifestKey(archiveID))
	if !ok {
		t.Fatal("missing final manifest.json")
	}
	var finalManifest Manifest
	if err := json.Unmarshal(finalManifestObj.data, &finalManifest); err != nil {
		t.Fatalf("unmarshal final manifest: %v", err)
	}
	if finalManifest.ChunkCount != 4 {
		t.Fatalf("final manifest.ChunkCount = %d, want 4", finalManifest.ChunkCount)
	}
	if _, ok := finalManifest.Emotes["forsenE"]; !ok {
		t.Fatalf("final manifest missing forsenE")
	}
	if _, ok := finalManifest.Emotes["KappaPride"]; !ok {
		t.Fatalf("final manifest missing KappaPride")
	}
	if _, ok := finalManifest.Emotes["PagMan"]; !ok {
		t.Fatalf("final manifest missing PagMan")
	}
	if got := twitchEmoteHits.Load(); got != 1 {
		t.Fatalf("twitch emote 521050 CDN hits = %d, want 1 (must not re-mirror after resume)", got)
	}
}

func TestLiveRecorder_SyntheticGapNeverOverwritesExistingChunk(t *testing.T) {
	ctx := context.Background()
	archiveID := uuid.New()
	store := newFakeObjectStore()
	fakeDB := newFakeEmoteDB()

	// Pre-populate chunks 0 and 1 in storage.
	for idx, msgID := range []string{"orig-0", "orig-1"} {
		gz, err := EncodeChunkGzip(Chunk{
			ChunkIndex: idx,
			StartMS:    int64(idx) * DefaultBucketMS,
			EndMS:      int64(idx+1) * DefaultBucketMS,
			Messages:   []Message{{ID: msgID, OffsetMS: int64(idx)*DefaultBucketMS + 5_000, User: "OldBaj", Text: "preserved"}},
		})
		if err != nil {
			t.Fatalf("encode chunk %d: %v", idx, err)
		}
		if err := store.PutBytes(ctx, ChunkKey(archiveID, idx), gz, "application/json", "gzip"); err != nil {
			t.Fatalf("put chunk %d: %v", idx, err)
		}
	}

	// Simulate direct recordMessage with activeChunkIdx == -1 jumping straight to chunk 2.
	clock := &atomicClock{}
	clock.ms.Store(610_000)
	rec, err := NewLiveRecorder(LiveRecorderConfig{
		ArchiveID:    archiveID,
		ChannelLogin: "forsen",
		Clock:        clock,
		BucketMS:     DefaultBucketMS,
		Logger:       discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewLiveRecorder: %v", err)
	}
	rec.store = store
	rec.db = fakeDB

	rec.recordMessage(ctx, Message{ID: "new-2", OffsetMS: 610_000, User: "NewBaj", Text: "chunk two"})
	rec.rolloverWG.Wait()
	if err := rec.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	// Existing chunks 0 and 1 MUST NOT have been overwritten with empty [].
	for idx, wantID := range []string{"orig-0", "orig-1", "new-2"} {
		obj, ok := store.get(ChunkKey(archiveID, idx))
		if !ok {
			t.Fatalf("missing chunk %d", idx)
		}
		ch, err := DecodeChunkGzip(obj.data)
		if err != nil {
			t.Fatalf("decode chunk %d: %v", idx, err)
		}
		if len(ch.Messages) != 1 || ch.Messages[0].ID != wantID {
			t.Fatalf("chunk %d messages = %+v, want single message %q", idx, ch.Messages, wantID)
		}
	}
}

// --- 5. Historical VOD Chat Backfill Importer Test ---

func TestVODImporter_ImportVODChat(t *testing.T) {
	pngBytes := makeTestPNG(t, 56, 56)
	var gqlCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/gql":
			callNum := gqlCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if callNum == 1 {
				// Page 1: comment at 10s with multibyte emoji + Twitch emote forsenE.
				_, _ = w.Write([]byte(`{
					"data": {
						"video": {
							"id": "987654321",
							"comments": {
								"edges": [
									{
										"cursor": "cur-1",
										"node": {
											"id": "vod-msg-1",
											"commenter": {"id": "1", "login": "baj1", "displayName": "Baj1"},
											"contentOffsetSeconds": 10,
											"createdAt": "2026-12-15T18:00:10Z",
											"message": {
												"userColor": "#FF0000",
												"userBadges": [{"setID": "subscriber", "version": "36"}],
												"fragments": [
													{"text": "🔥 "},
													{"text": "forsenE", "emote": {"emoteID": "521050", "from": 0}},
													{"text": " LULE"}
												]
											}
										}
									}
								],
								"pageInfo": {"hasNextPage": true, "hasPreviousPage": false}
							}
						}
					}
				}`))
				return
			}
			// Page 2: comment at 615s (chunk 2, leaving chunk 1 empty).
			_, _ = w.Write([]byte(`{
				"data": {
					"video": {
						"id": "987654321",
						"comments": {
							"edges": [
								{
									"cursor": "cur-2",
									"node": {
										"id": "vod-msg-2",
										"commenter": {"id": "2", "login": "baj2", "displayName": "Baj2"},
										"contentOffsetSeconds": 615,
										"createdAt": "2026-12-15T18:10:15Z",
										"message": {
											"userColor": "#00FF00",
											"userBadges": [],
											"fragments": [{"text": "end of stream"}]
										}
									}
								}
							],
							"pageInfo": {"hasNextPage": false, "hasPreviousPage": true}
						}
					}
				}
			}`))
		case "/emoticons/v2/521050/default/dark/2.0":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	gqlClient, err := twitch.NewGQLClient(twitch.GQLConfig{
		Endpoint:   srv.URL + "/gql",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewGQLClient: %v", err)
	}

	store := newFakeObjectStore()
	fakeDB := newFakeEmoteDB()
	mirror := NewEmoteMirror(nil, nil, nil, srv.Client(), discardLogger())
	mirror.store = store
	mirror.db = fakeDB
	mirror.sevenTVBaseURL = srv.URL + "/none"
	mirror.bttvBaseURL = srv.URL + "/none"
	mirror.ffzBaseURL = srv.URL + "/none"
	mirror.twitchEmoteCDNBaseURL = srv.URL

	importer := &VODImporter{
		db:        fakeDB,
		store:     store,
		mirror:    mirror,
		bucketMS:  DefaultBucketMS,
		pageDelay: 1 * time.Millisecond,
		logger:    discardLogger(),
	}

	archiveID := uuid.New()
	manifestKey, chunkCount, err := importer.ImportVODChat(context.Background(), archiveID, "987654321", "22484632", gqlClient)
	if err != nil {
		t.Fatalf("ImportVODChat: %v", err)
	}
	if manifestKey != ManifestKey(archiveID) || chunkCount != 3 {
		t.Fatalf("ImportVODChat returned (%q, %d), want (%q, 3)", manifestKey, chunkCount, ManifestKey(archiveID))
	}
	if fakeDB.manifestKey != manifestKey || fakeDB.chatChunkCount != 3 {
		t.Fatalf("db manifest state = (%q, %d)", fakeDB.manifestKey, fakeDB.chatChunkCount)
	}

	// Verify chunk 0 message & rune-indexed TwitchEmotes after multibyte emoji "🔥 " (2 runes: '🔥', ' ').
	c0Obj, ok := store.get(ChunkKey(archiveID, 0))
	if !ok {
		t.Fatal("missing chunk 0")
	}
	c0, err := DecodeChunkGzip(c0Obj.data)
	if err != nil {
		t.Fatalf("decode chunk 0: %v", err)
	}
	if len(c0.Messages) != 1 {
		t.Fatalf("chunk 0 messages = %d, want 1", len(c0.Messages))
	}
	m0 := c0.Messages[0]
	if m0.OffsetMS != 10_000 || m0.Text != "🔥 forsenE LULE" {
		t.Fatalf("msg 0 = %+v", m0)
	}
	wantPos := TwitchEmotePos{Start: 2, End: 8, ID: "521050"}
	if len(m0.TwitchEmotes) != 1 || m0.TwitchEmotes[0] != wantPos {
		t.Fatalf("msg 0 TwitchEmotes = %+v, want [%+v]", m0.TwitchEmotes, wantPos)
	}
	if code := ExtractEmoteCode(m0.Text, wantPos.Start, wantPos.End); code != "forsenE" {
		t.Fatalf("ExtractEmoteCode = %q, want forsenE", code)
	}

	// Verify silent gap chunk 1 exists and is empty.
	c1Obj, ok := store.get(ChunkKey(archiveID, 1))
	if !ok {
		t.Fatal("missing gap chunk 1")
	}
	c1, err := DecodeChunkGzip(c1Obj.data)
	if err != nil {
		t.Fatalf("decode chunk 1: %v", err)
	}
	if len(c1.Messages) != 0 {
		t.Fatalf("chunk 1 expected 0 messages, got %d", len(c1.Messages))
	}

	// Verify chunk 2 has second message.
	c2Obj, ok := store.get(ChunkKey(archiveID, 2))
	if !ok {
		t.Fatal("missing chunk 2")
	}
	c2, err := DecodeChunkGzip(c2Obj.data)
	if err != nil {
		t.Fatalf("decode chunk 2: %v", err)
	}
	if len(c2.Messages) != 1 || c2.Messages[0].OffsetMS != 615_000 {
		t.Fatalf("chunk 2 = %+v", c2)
	}

	// Verify manifest.json includes mirrored native Twitch emote.
	mObj, ok := store.get(manifestKey)
	if !ok {
		t.Fatal("missing manifest.json")
	}
	var manifest Manifest
	if err := json.Unmarshal(mObj.data, &manifest); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if fe, ok := manifest.Emotes["forsenE"]; !ok || fe.URL != "/media/assets/emotes/twitch/521050/2x.png" {
		t.Fatalf("manifest forsenE = %+v (ok=%v)", fe, ok)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}
