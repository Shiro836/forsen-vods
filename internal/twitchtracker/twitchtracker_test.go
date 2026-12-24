package twitchtracker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"html"
	"strings"
	"testing"
	"time"
)

const exampleStreamID = "316761666535"

func encodeECSToken(raw string) string {
	enc := base64.StdEncoding.EncodeToString([]byte(raw))
	enc = strings.ReplaceAll(enc, "W", "#")
	return strings.TrimRight(enc, "=")
}

func buildECSHTML(keys []string, values map[string]string) string {
	tokens := make([]string, 0, len(keys)+1)
	for _, key := range keys {
		raw, ok := values[key]
		if !ok {
			raw = "null"
		}
		tokens = append(tokens, encodeECSToken(raw))
	}
	keysJSON, err := json.Marshal(keys)
	if err != nil {
		panic(err)
	}
	tokens = append(tokens, encodeECSToken(string(keysJSON)))
	content := strings.Join(tokens, "!")
	return `<!doctype html><html><head><meta id="ecs" content="` + html.EscapeString(content) + `"><title>forsen - Stream Apr 10, 2026</title></head><body></body></html>`
}

func exampleStreamHTML() string {
	keys := []string{
		"id", "live", "hasViews", "hasChatters", "chart", "created_at", "finished_at",
		"avg_viewers", "max_viewers", "titles", "games",
	}
	values := map[string]string{
		"id":          `316761666535`,
		"live":        `false`,
		"hasViews":    `false`,
		"hasChatters": `true`,
		"chart":       `[["2026-04-10 14:01:43",0,null,2042],["2026-04-10 14:10:00",3221,0,3124]]`,
		"created_at":  `"2026-04-10T14:01:43.000000Z"`,
		"finished_at": `"2026-04-10T19:55:00.000000Z"`,
		"avg_viewers": `6481`,
		"max_viewers": `8573`,
		"titles": `[
			{"created_at":"2026-04-10T14:01:43.000000Z","title":"Games and shit!","relative_at":0},
			{"created_at":"2026-04-10 17:50:00","title":"Soulmask launch day! gogo! !Soulmask #ad","relative_at":228}
		]`,
		"games": `[
			{"date":"2026-04-10 14:01:43","id":509658,"name":"Just Chatting"},
			{"date":"2026-04-10 15:10:00","id":947701396,"name":"LINK Penguins"},
			{"date":"2026-04-10 15:30:00","id":10110149,"name":"Toddler Tumble"},
			{"date":"2026-04-10 15:40:00","id":687432056,"name":"It Has My Face"},
			{"date":"2026-04-10 16:30:00","id":910456346,"name":"Deep Space Corridor"},
			{"date":"2026-04-10 17:00:00","id":1612005102,"name":"The Dame"},
			{"date":"2026-04-10 17:20:00","id":1867864484,"name":"Night Shippers"},
			{"date":"2026-04-10 17:50:00","id":1462834331,"name":"Soulmask"}
		]`,
	}
	return buildECSHTML(keys, values)
}

func TestParseStreamPageExample(t *testing.T) {
	page, err := ParseStreamPage(exampleStreamHTML())
	if err != nil {
		t.Fatalf("ParseStreamPage: %v", err)
	}
	if page.ID != exampleStreamID {
		t.Errorf("ID = %q, want %q", page.ID, exampleStreamID)
	}
	wantStart := time.Date(2026, 4, 10, 14, 1, 43, 0, time.UTC)
	if !page.StartedAt.Equal(wantStart) {
		t.Errorf("StartedAt = %s, want %s", page.StartedAt, wantStart)
	}
	wantEnd := time.Date(2026, 4, 10, 19, 55, 0, 0, time.UTC)
	if !page.FinishedAt.Equal(wantEnd) {
		t.Errorf("FinishedAt = %s, want %s", page.FinishedAt, wantEnd)
	}
	if len(page.Games) != 8 {
		t.Fatalf("len(Games) = %d, want 8", len(page.Games))
	}
	if page.Games[0].ID != 509658 || page.Games[0].Name != "Just Chatting" {
		t.Errorf("Games[0] = %+v", page.Games[0])
	}
	if page.Games[7].ID != 1462834331 || page.Games[7].Name != "Soulmask" {
		t.Errorf("Games[7] = %+v", page.Games[7])
	}
	if len(page.Titles) != 2 || page.Titles[1].Title != "Soulmask launch day! gogo! !Soulmask #ad" {
		t.Errorf("Titles = %+v", page.Titles)
	}
}

func TestBuildChaptersExample(t *testing.T) {
	page, err := ParseStreamPage(exampleStreamHTML())
	if err != nil {
		t.Fatalf("ParseStreamPage: %v", err)
	}
	archiveStart := time.Date(2026, 4, 10, 14, 1, 44, 968_000_000, time.UTC)
	const durationMS = int64(21471289)
	chapters := BuildChapters(page, archiveStart, durationMS, "Apr10_2026_14_12_30")
	if len(chapters) != 8 {
		t.Fatalf("len(chapters) = %d, want 8: %+v", len(chapters), chapters)
	}
	want := []struct {
		offset int64
		dur    int64
		gameID string
		game   string
		title  string
	}{
		{0, 4095032, "509658", "Just Chatting", "Games and shit!"},
		{4095032, 1200000, "947701396", "LINK Penguins", "Games and shit!"},
		{5295032, 600000, "10110149", "Toddler Tumble", "Games and shit!"},
		{5895032, 3000000, "687432056", "It Has My Face", "Games and shit!"},
		{8895032, 1800000, "910456346", "Deep Space Corridor", "Games and shit!"},
		{10695032, 1200000, "1612005102", "The Dame", "Games and shit!"},
		{11895032, 1800000, "1867864484", "Night Shippers", "Games and shit!"},
		{13695032, 7776257, "1462834331", "Soulmask", "Soulmask launch day! gogo! !Soulmask #ad"},
	}
	for i, w := range want {
		got := chapters[i]
		if got.OffsetMS != w.offset || got.DurationMS != w.dur ||
			got.GameID != w.gameID || got.GameName != w.game || got.Title != w.title {
			t.Errorf("chapter[%d] = %+v, want %+v", i, got, w)
		}
	}
}

func TestBuildChaptersMidStreamArchive(t *testing.T) {
	page, err := ParseStreamPage(exampleStreamHTML())
	if err != nil {
		t.Fatalf("ParseStreamPage: %v", err)
	}
	archiveStart := time.Date(2026, 4, 10, 15, 35, 0, 0, time.UTC)
	chapters := BuildChapters(page, archiveStart, int64(2*time.Hour/time.Millisecond), "Mid Stream")
	if len(chapters) != 5 {
		t.Fatalf("len(chapters) = %d, want 5: %+v", len(chapters), chapters)
	}
	if chapters[0].OffsetMS != 0 || chapters[0].GameName != "Toddler Tumble" || chapters[0].GameID != "10110149" {
		t.Errorf("first chapter = %+v", chapters[0])
	}
	if chapters[0].DurationMS != 300000 {
		t.Errorf("first duration = %d, want 300000", chapters[0].DurationMS)
	}
	if chapters[1].OffsetMS != 300000 || chapters[1].GameName != "It Has My Face" {
		t.Errorf("second chapter = %+v", chapters[1])
	}
}

func TestBuildChaptersStartsBeforeStream(t *testing.T) {
	page, err := ParseStreamPage(exampleStreamHTML())
	if err != nil {
		t.Fatalf("ParseStreamPage: %v", err)
	}
	archiveStart := time.Date(2026, 4, 10, 14, 1, 30, 0, time.UTC)
	chapters := BuildChapters(page, archiveStart, int64(time.Hour/time.Millisecond), "Fallback")
	if len(chapters) != 1 {
		t.Fatalf("len(chapters) = %d, want 1 within one hour: %+v", len(chapters), chapters)
	}
	if chapters[0].OffsetMS != 0 || chapters[0].GameName != "Just Chatting" || chapters[0].Title != "Games and shit!" {
		t.Errorf("chapter[0] = %+v", chapters[0])
	}
}

func TestParseStreamsListExample(t *testing.T) {
	complicator := `{
		"2026-04-11 14:01":{"id":"316800000001","games":[{"id":509658,"name":"Just Chatting"}]},
		"2026-04-10 14:01":{"id":"316761666535","games":[{"id":509658,"name":"Just Chatting"}]},
		"2016-11-17 16:23":{"id":"23684926032","games":[{"id":138585,"name":"Hearthstone"}]}
	}`
	rawHTML := buildECSHTML([]string{"heatmap", "complicator"}, map[string]string{
		"heatmap":     `[]`,
		"complicator": complicator,
	})
	refs, err := ParseStreamsList(rawHTML)
	if err != nil {
		t.Fatalf("ParseStreamsList: %v", err)
	}
	if len(refs) != 3 {
		t.Fatalf("len(refs) = %d, want 3", len(refs))
	}
	wantIDs := []string{"23684926032", "316761666535", "316800000001"}
	for i, wantID := range wantIDs {
		if refs[i].ID != wantID {
			t.Errorf("refs[%d].ID = %q, want %q", i, refs[i].ID, wantID)
		}
	}
	wantDate := time.Date(2026, 4, 10, 14, 1, 0, 0, time.UTC)
	if !refs[1].StartedAt.Equal(wantDate) {
		t.Errorf("refs[1].StartedAt = %s, want %s", refs[1].StartedAt, wantDate)
	}
}

func TestDecodeECSRejectsMissingMeta(t *testing.T) {
	if _, err := ParseStreamPage("<html><body>Just a moment...</body></html>"); err == nil {
		t.Fatal("expected error for page without ecs meta")
	}
}

func TestParseFlexibleIDs(t *testing.T) {
	if got, err := parseFlexibleID(json.RawMessage(`316761666535`)); err != nil || got != "316761666535" {
		t.Errorf("numeric id = (%q, %v)", got, err)
	}
	if got, err := parseFlexibleID(json.RawMessage(`"316761666535"`)); err != nil || got != "316761666535" {
		t.Errorf("string id = (%q, %v)", got, err)
	}
	if got, err := parseFlexibleInt64(json.RawMessage(`509658`)); err != nil || got != 509658 {
		t.Errorf("numeric int64 = (%d, %v)", got, err)
	}
	if got, err := parseFlexibleInt64(json.RawMessage(`"509658"`)); err != nil || got != 509658 {
		t.Errorf("string int64 = (%d, %v)", got, err)
	}
}

func TestEncodeDecodeECSTokenRoundTrip(t *testing.T) {
	for _, input := range []string{
		`{"date":"2026-04-10 14:01:43","id":509658,"name":"Just Chatting"}`,
		`["games","titles","created_at"]`,
		`316761666535`,
		`null`,
	} {
		token := encodeECSToken(input)
		decoded, err := decodeECSToken(token)
		if err != nil {
			t.Fatalf("decodeECSToken: %v", err)
		}
		if string(decoded) != input {
			t.Errorf("round trip = %q, want %q", string(decoded), input)
		}
	}
}

type fakePageSource struct {
	pages   map[string]string
	calls   []string
	bodies  []string
	failErr error
}

func (f *fakePageSource) Fetch(_ context.Context, rawURL string) (string, error) {
	f.calls = append(f.calls, rawURL)
	if f.failErr != nil {
		return "", f.failErr
	}
	body, ok := f.pages[rawURL]
	if !ok {
		return "", errors.New("unexpected url " + rawURL)
	}
	f.bodies = append(f.bodies, body)
	return body, nil
}

func TestFetcherResolvesAndCachesStreamsList(t *testing.T) {
	streamsHTML := buildECSHTML([]string{"heatmap", "complicator"}, map[string]string{
		"heatmap": `[]`,
		"complicator": `{
			"2026-04-10 14:01":{"id":"316761666535","games":[]},
			"2026-04-09 14:02":{"id":"316700000000","games":[]}
		}`,
	})
	src := &fakePageSource{pages: map[string]string{
		"https://tracker.test/forsen/streams":              streamsHTML,
		"https://tracker.test/forsen/streams/316761666535": exampleStreamHTML(),
		"https://tracker.test/forsen/streams/316700000000": buildECSHTML([]string{"created_at", "finished_at", "games", "titles"}, map[string]string{
			"created_at":  `"2026-04-09T14:02:00.000000Z"`,
			"finished_at": `"2026-04-09T18:00:00.000000Z"`,
			"games":       `[{"date":"2026-04-09 14:02:00","id":509658,"name":"Just Chatting"}]`,
			"titles":      `[{"created_at":"2026-04-09 14:02:00","title":"Games and shit!"}]`,
		}),
	}}
	fetcher := NewFetcher(src, WithBaseURL("https://tracker.test"), WithRequestDelay(0))
	start := time.Date(2026, 4, 10, 14, 1, 44, 968_000_000, time.UTC)

	for i := 0; i < 2; i++ {
		chapters, err := fetcher.FetchChaptersForArchive(context.Background(), "forsen", start, 21471289, "fallback")
		if err != nil {
			t.Fatalf("FetchChaptersForArchive #%d: %v", i, err)
		}
		if len(chapters) != 8 || chapters[0].GameName != "Just Chatting" {
			t.Fatalf("chapters #%d = %+v", i, chapters)
		}
	}
	streamsListCalls := 0
	streamPageCalls := 0
	for _, u := range src.calls {
		switch u {
		case "https://tracker.test/forsen/streams":
			streamsListCalls++
		case "https://tracker.test/forsen/streams/316761666535":
			streamPageCalls++
		}
	}
	if streamsListCalls != 1 {
		t.Errorf("streams list fetched %d times, want 1 (cached)", streamsListCalls)
	}
	if streamPageCalls != 2 {
		t.Errorf("stream page fetched %d times, want 2", streamPageCalls)
	}
}

func TestFetcherSkipsStreamThatEndedBeforeArchive(t *testing.T) {
	streamsHTML := buildECSHTML([]string{"heatmap", "complicator"}, map[string]string{
		"heatmap": `[]`,
		"complicator": `{
			"2026-04-10 14:01":{"id":"111","games":[]},
			"2026-04-09 14:02":{"id":"222","games":[]}
		}`,
	})
	src := &fakePageSource{pages: map[string]string{
		"https://tracker.test/forsen/streams":     streamsHTML,
		"https://tracker.test/forsen/streams/111": exampleStreamHTML(),
		"https://tracker.test/forsen/streams/222": buildECSHTML([]string{"created_at", "finished_at", "games", "titles"}, map[string]string{
			"created_at":  `"2026-04-09T14:02:00.000000Z"`,
			"finished_at": `"2026-04-09T18:00:00.000000Z"`,
			"games":       `[{"date":"2026-04-09 14:02:00","id":509658,"name":"Just Chatting"}]`,
			"titles":      `[{"created_at":"2026-04-09 14:02:00","title":"Games and shit!"}]`,
		}),
	}}
	fetcher := NewFetcher(src, WithBaseURL("https://tracker.test"), WithRequestDelay(0))
	// Archive from the day before: 111 is outside its window, so the older 222 must win.
	start := time.Date(2026, 4, 9, 14, 1, 50, 0, time.UTC)
	chapters, err := fetcher.FetchChaptersForArchive(context.Background(), "forsen", start, int64(2*time.Hour/time.Millisecond), "fallback")
	if err != nil {
		t.Fatalf("FetchChaptersForArchive: %v", err)
	}
	if len(chapters) != 1 || chapters[0].GameName != "Just Chatting" {
		t.Fatalf("unexpected chapters: %+v", chapters)
	}
}
