package twitchtracker

import (
	"sort"
	"strconv"
	"strings"
	"time"
)

// Chapter is a game/category chapter mapped onto an archive timeline.
type Chapter struct {
	OffsetMS   int64
	DurationMS int64
	GameID     string
	GameName   string
	Title      string
}

// BuildChapters maps a TwitchTracker stream timeline onto an archive that starts at
// archiveStartedAt. Games already active when the archive starts collapse into a single
// chapter at offset 0, games outside [0, durationMS) are dropped, and chapter titles are
// taken from the stream title timeline at each transition.
func BuildChapters(page *StreamPage, archiveStartedAt time.Time, durationMS int64, defaultTitle string) []Chapter {
	if page == nil || archiveStartedAt.IsZero() || len(page.Games) == 0 {
		return nil
	}
	archiveStart := archiveStartedAt.UTC()
	totalMS := durationMS
	if totalMS <= 0 && !page.FinishedAt.IsZero() {
		totalMS = page.FinishedAt.Sub(archiveStart).Milliseconds()
	}
	if totalMS <= 0 {
		return nil
	}

	games := append([]GameEvent(nil), page.Games...)
	sort.SliceStable(games, func(i, j int) bool {
		return games[i].At.Before(games[j].At)
	})
	titles := append([]TitleEvent(nil), page.Titles...)
	sort.SliceStable(titles, func(i, j int) bool {
		return titles[i].At.Before(titles[j].At)
	})

	type timelineEntry struct {
		at   time.Time
		game GameEvent
	}
	entries := make([]timelineEntry, 0, len(games))
	activeIdx := -1
	for i := range games {
		if games[i].At.After(archiveStart) {
			break
		}
		activeIdx = i
	}
	if activeIdx >= 0 {
		entries = append(entries, timelineEntry{at: archiveStart, game: games[activeIdx]})
		for i := activeIdx + 1; i < len(games); i++ {
			entries = append(entries, timelineEntry{at: games[i].At, game: games[i]})
		}
	} else {
		entries = append(entries, timelineEntry{at: archiveStart, game: games[0]})
		for i := 1; i < len(games); i++ {
			entries = append(entries, timelineEntry{at: games[i].At, game: games[i]})
		}
	}

	out := make([]Chapter, 0, len(entries))
	for _, entry := range entries {
		offsetMS := entry.at.Sub(archiveStart).Milliseconds()
		if offsetMS < 0 {
			offsetMS = 0
		}
		if offsetMS >= totalMS {
			continue
		}
		title := titleAt(titles, entry.at, defaultTitle)
		gameName := strings.TrimSpace(entry.game.Name)
		gameID := ""
		if entry.game.ID > 0 {
			gameID = strconv.FormatInt(entry.game.ID, 10)
		}
		if n := len(out); n > 0 && out[n-1].OffsetMS == offsetMS {
			out[n-1].GameID = gameID
			out[n-1].GameName = gameName
			out[n-1].Title = title
			continue
		}
		out = append(out, Chapter{
			OffsetMS: offsetMS,
			GameID:   gameID,
			GameName: gameName,
			Title:    title,
		})
	}
	if len(out) == 0 {
		return nil
	}
	for i := range out {
		endMS := totalMS
		if i+1 < len(out) {
			endMS = out[i+1].OffsetMS
		}
		if endMS > out[i].OffsetMS {
			out[i].DurationMS = endMS - out[i].OffsetMS
		}
	}
	return out
}

func titleAt(titles []TitleEvent, at time.Time, fallback string) string {
	title := ""
	for _, event := range titles {
		if event.At.After(at) {
			break
		}
		if event.Title != "" {
			title = event.Title
		}
	}
	if title == "" && len(titles) > 0 && !titles[0].At.After(at.Add(5*time.Minute)) {
		title = titles[0].Title
	}
	if title == "" {
		title = strings.TrimSpace(fallback)
	}
	return title
}
