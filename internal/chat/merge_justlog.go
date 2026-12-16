package chat

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

type epochWindow struct {
	startUTC time.Time
	endUTC   time.Time
	startMS  int64
	endMS    int64
}

func (w epochWindow) contains(tsMS int64) bool {
	return tsMS >= w.startMS && tsMS <= w.endMS
}

func uniqueUTCDays(windows []epochWindow) []time.Time {
	seen := make(map[string]time.Time)
	for _, w := range windows {
		day := time.Date(w.startUTC.Year(), w.startUTC.Month(), w.startUTC.Day(), 0, 0, 0, 0, time.UTC)
		last := time.Date(w.endUTC.Year(), w.endUTC.Month(), w.endUTC.Day(), 0, 0, 0, 0, time.UTC)
		for !day.After(last) {
			k := day.Format("2006-01-02")
			if _, ok := seen[k]; !ok {
				seen[k] = day
			}
			day = day.AddDate(0, 0, 1)
		}
	}
	days := make([]time.Time, 0, len(seen))
	for _, d := range seen {
		days = append(days, d)
	}
	sort.Slice(days, func(i, j int) bool {
		return days[i].Before(days[j])
	})
	return days
}

func fetchJustLogDayForWindows(
	ctx context.Context,
	httpClient *http.Client,
	dayURL string,
	newStartEpochMS int64,
	windows []epochWindow,
	seenTwitchEmotes map[string]string,
) ([]Message, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dayURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "forsen-vods/1.0")

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), justLogMaxLineBytes)

	var msgs []Message
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		ircMsg := ParseIRCLine(line)
		if ircMsg == nil {
			continue
		}
		if ircMsg.Command != "PRIVMSG" && ircMsg.Command != "USERNOTICE" {
			continue
		}
		tsRaw := strings.TrimSpace(ircMsg.Tags["tmi-sent-ts"])
		if tsRaw == "" {
			continue
		}
		tsMS, parseErr := strconv.ParseInt(tsRaw, 10, 64)
		if parseErr != nil {
			continue
		}

		matched := false
		for _, w := range windows {
			if w.contains(tsMS) {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}

		offsetMS := tsMS - newStartEpochMS
		if offsetMS < 0 {
			offsetMS = 0
		}
		msg, ok := IRCMessageToChatMessage(ircMsg, offsetMS)
		if !ok {
			continue
		}
		for _, te := range msg.TwitchEmotes {
			if _, exists := seenTwitchEmotes[te.ID]; !exists {
				if code := ExtractEmoteCode(msg.Text, te.Start, te.End); code != "" {
					seenTwitchEmotes[te.ID] = code
				}
			}
		}
		msgs = append(msgs, msg)
	}
	if err := scanner.Err(); err != nil {
		return msgs, fmt.Errorf("scan lines: %w", err)
	}
	return msgs, nil
}

// mergeAndDeduplicateMessages combines shifted live messages with JustLog gap messages,
// preferring live messages over JustLog on both exact non-empty ID matches and
// near-duplicate boundary matches (same author, same body, |offsetA - offsetB| <= 2000ms),
// and sorts deterministically by (OffsetMS ASC, ID ASC).
func mergeAndDeduplicateMessages(liveMsgs, gapMsgs []Message) (merged []Message, gapAdded int) {
	merged = make([]Message, 0, len(liveMsgs)+len(gapMsgs))
	seenIDs := make(map[string]struct{}, len(liveMsgs)+len(gapMsgs))
	liveByAuthor := make(map[string][]Message, len(liveMsgs)/2+1)
	gapNoIDByAuthor := make(map[string][]Message)

	// 1. Accept all live messages first so live always takes precedence over JustLog.
	for _, m := range liveMsgs {
		if m.ID != "" {
			if _, dup := seenIDs[m.ID]; dup {
				continue
			}
			seenIDs[m.ID] = struct{}{}
		}
		authorKey := normalizeAuthorKey(m.User)
		liveByAuthor[authorKey] = append(liveByAuthor[authorKey], m)
		merged = append(merged, m)
	}

	// 2. Accept non-duplicate gap messages.
	for _, g := range gapMsgs {
		if g.ID != "" {
			if _, dup := seenIDs[g.ID]; dup {
				continue
			}
		}

		authorKey := normalizeAuthorKey(g.User)
		if isNearDuplicate(g, liveByAuthor[authorKey]) {
			continue
		}
		if g.ID == "" && isNearDuplicate(g, gapNoIDByAuthor[authorKey]) {
			continue
		}

		if g.ID != "" {
			seenIDs[g.ID] = struct{}{}
		} else {
			gapNoIDByAuthor[authorKey] = append(gapNoIDByAuthor[authorKey], g)
		}
		merged = append(merged, g)
		gapAdded++
	}

	sort.SliceStable(merged, func(i, j int) bool {
		if merged[i].OffsetMS != merged[j].OffsetMS {
			return merged[i].OffsetMS < merged[j].OffsetMS
		}
		return merged[i].ID < merged[j].ID
	})
	return merged, gapAdded
}

func normalizeAuthorKey(user string) string {
	return strings.ToLower(strings.TrimSpace(user))
}

func isNearDuplicate(cand Message, existing []Message) bool {
	for _, ex := range existing {
		if ex.Text != cand.Text {
			continue
		}
		if cand.Text == "" && ex.SystemMsg != cand.SystemMsg {
			continue
		}
		if absInt64(ex.OffsetMS-cand.OffsetMS) <= boundaryDedupWindowMS {
			return true
		}
	}
	return false
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}
