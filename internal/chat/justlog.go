package chat

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	DefaultJustLogBaseURL = "https://logs.ivr.fi"
	justLogMaxLineBytes   = 1024 * 1024 // 1 MiB per IRC line
	justLogTailIgnoreMS   = 30_000      // ignore final chunk gap when <30s of trailing video
)

var errJustLogNotFound = errors.New("justlog day not found (404)")

// ParseJustLogBaseURLs splits a comma-separated JUSTLOG_BASE_URL string into
// deduplicated base URLs, defaulting to DefaultJustLogBaseURL when empty.
func ParseJustLogBaseURLs(raw string) []string {
	var out []string
	seen := make(map[string]struct{})
	for _, part := range strings.Split(raw, ",") {
		u := strings.TrimRight(strings.TrimSpace(part), "/")
		if u == "" {
			continue
		}
		if _, dup := seen[u]; dup {
			continue
		}
		seen[u] = struct{}{}
		out = append(out, u)
	}
	if len(out) == 0 {
		return []string{DefaultJustLogBaseURL}
	}
	return out
}

func justLogHostLabel(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || strings.TrimSpace(u.Host) == "" {
		return "unknown"
	}
	return strings.ToLower(u.Host)
}

// ImportFromJustLog downloads raw IRCv3 channel logs from one or more JustLog instances
// (comma-separated in baseURL, e.g. https://logs.ivr.fi,https://logs.susgee.dev)
// covering [startedAt, endedAt] across UTC day boundaries, slices messages strictly to the VOD window,
// fills any interior empty 5-minute chunks from secondary mirrors, snapshots 7TV/BTTV/FFZ/Twitch
// emotes & badges, writes 5-minute gzipped chunks + manifest.json to MinIO,
// and updates archives.emote_manifest_key and chat_chunk_count in PostgreSQL.
func (v *VODImporter) ImportFromJustLog(
	ctx context.Context,
	archiveID uuid.UUID,
	channel, broadcasterID string,
	startedAt, endedAt time.Time,
	baseURL string,
) (manifestKey string, chunkCount int, err error) {
	tl := NewLinearTimeline(startedAt, endedAt)
	if !tl.Valid() {
		return "", 0, fmt.Errorf("chat: invalid VOD window [%s, %s]", startedAt, endedAt)
	}
	return v.ImportFromJustLogTimeline(ctx, archiveID, channel, broadcasterID, tl, baseURL)
}

// ImportFromJustLogTimeline imports historical VOD chat from one or more JustLog mirrors
// using a piecewise UTC -> media-offset Timeline so mid-stream disconnect gaps and pre-roll
// ad slates stay accurately synchronized with playback. When multiple mirrors are configured,
// day-level errors/404s fail over cleanly and any interior empty 5-minute chunks are
// automatically backfilled from secondary mirrors without duplicating messages.
func (v *VODImporter) ImportFromJustLogTimeline(
	ctx context.Context,
	archiveID uuid.UUID,
	channel, broadcasterID string,
	timeline *Timeline,
	baseURL string,
) (manifestKey string, chunkCount int, err error) {
	if archiveID == uuid.Nil {
		return "", 0, errors.New("chat: archiveID is required")
	}
	channel = strings.ToLower(strings.TrimSpace(channel))
	if channel == "" {
		return "", 0, errors.New("chat: channel is required")
	}
	if !timeline.Valid() {
		return "", 0, errors.New("chat: valid chat timeline is required")
	}

	mirrors := ParseJustLogBaseURLs(baseURL)

	bucketMS := v.bucketMS
	if bucketMS <= 0 {
		bucketMS = DefaultBucketMS
	}

	// 1. Snapshot channel/global emotes & Twitch badges.
	manifest := NewManifest(bucketMS)
	if v.mirror != nil {
		snap, snapErr := v.mirror.SnapshotChannel(ctx, broadcasterID)
		if snapErr != nil {
			if ctx.Err() != nil {
				return "", 0, ctx.Err()
			}
			v.logger.Warn("chat: justlog emote snapshot failed, continuing with empty manifest",
				"archive_id", archiveID,
				"broadcaster_id", broadcasterID,
				"err", snapErr,
			)
		} else if snap != nil {
			manifest.Merge(snap)
		}
	}

	// 2. Iterate UTC calendar days covering [timeline.StartUTC(), timeline.EndUTC()].
	startUTC := timeline.StartUTC()
	endUTC := timeline.EndUTC()

	httpClient := &http.Client{Timeout: 60 * time.Second}

	chunks := make(map[int][]Message)
	seenTwitchEmotes := make(map[string]string) // emoteID -> emote code
	maxChunkIdx := -1
	totalMessages := 0

	var allDays []time.Time
	dayCursor := time.Date(startUTC.Year(), startUTC.Month(), startUTC.Day(), 0, 0, 0, 0, time.UTC)
	lastDay := time.Date(endUTC.Year(), endUTC.Month(), endUTC.Day(), 0, 0, 0, 0, time.UTC)
	for !dayCursor.After(lastDay) {
		allDays = append(allDays, dayCursor)
		dayCursor = dayCursor.AddDate(0, 0, 1)
	}

	dayTriedMirrors := make(map[string]map[string]bool, len(allDays))
	usedMirrors := make([]string, 0, len(mirrors))
	usedMirrorSet := make(map[string]bool)

	for _, day := range allDays {
		if err := ctx.Err(); err != nil {
			return "", 0, err
		}
		dayKey := day.Format("2006-01-02")
		dayTriedMirrors[dayKey] = make(map[string]bool)

		var (
			daySucceeded bool
			allNotFound  = true
			lastErr      error
			lastURL      string
		)
		for _, mirror := range mirrors {
			dayTriedMirrors[dayKey][mirror] = true
			dayURL := justLogDayURL(mirror, channel, day)
			lastURL = dayURL

			dayCount, fetchErr := v.consumeJustLogDayTimeline(
				ctx,
				httpClient,
				dayURL,
				timeline,
				bucketMS,
				nil,
				chunks,
				seenTwitchEmotes,
				&maxChunkIdx,
			)
			if fetchErr != nil {
				if errors.Is(fetchErr, errJustLogNotFound) {
					v.logger.Warn("chat: justlog mirror returned 404 for day",
						"archive_id", archiveID,
						"day", dayKey,
						"mirror", mirror,
					)
					continue
				}
				allNotFound = false
				lastErr = fetchErr
				v.logger.Warn("chat: justlog mirror failed, trying next mirror",
					"archive_id", archiveID,
					"day", dayKey,
					"mirror", mirror,
					"err", fetchErr,
				)
				continue
			}

			allNotFound = false
			if !usedMirrorSet[mirror] {
				usedMirrorSet[mirror] = true
				usedMirrors = append(usedMirrors, mirror)
			}
			totalMessages += dayCount
			if dayCount > 0 {
				daySucceeded = true
				break
			}
			// HTTP 200 with 0 matching messages: try next mirror if available in case primary
			// missed this stream window entirely.
			daySucceeded = true
			if len(mirrors) > 1 {
				v.logger.Warn("chat: justlog mirror returned 0 messages in VOD window, trying next mirror",
					"archive_id", archiveID,
					"day", dayKey,
					"mirror", mirror,
				)
			}
		}

		if !daySucceeded && !allNotFound && lastErr != nil {
			return "", 0, fmt.Errorf("chat: fetch justlog %s: %w", lastURL, lastErr)
		}
	}

	// 2b. Targeted multi-mirror gap-fill: if any expected interior 5-minute chunk is still empty,
	// query untried secondary mirrors strictly for those missing chunk indices.
	missingChunks := findEmptyTimelineChunks(chunks, timeline, bucketMS)
	if len(missingChunks) > 0 && len(mirrors) > 1 {
		initialMissing := len(missingChunks)
		recoveredMsgs := 0
		for _, mirror := range mirrors {
			if len(missingChunks) == 0 {
				break
			}
			if err := ctx.Err(); err != nil {
				return "", 0, err
			}
			for _, day := range allDays {
				if len(missingChunks) == 0 {
					break
				}
				dayKey := day.Format("2006-01-02")
				if dayTriedMirrors[dayKey][mirror] {
					continue
				}
				dayTriedMirrors[dayKey][mirror] = true
				dayURL := justLogDayURL(mirror, channel, day)
				added, fetchErr := v.consumeJustLogDayTimeline(
					ctx,
					httpClient,
					dayURL,
					timeline,
					bucketMS,
					missingChunks,
					chunks,
					seenTwitchEmotes,
					&maxChunkIdx,
				)
				if fetchErr != nil {
					if !errors.Is(fetchErr, errJustLogNotFound) {
						v.logger.Warn("chat: justlog gap-fill mirror failed",
							"archive_id", archiveID,
							"day", dayKey,
							"mirror", mirror,
							"err", fetchErr,
						)
					}
					continue
				}
				if added > 0 {
					recoveredMsgs += added
					totalMessages += added
					if !usedMirrorSet[mirror] {
						usedMirrorSet[mirror] = true
						usedMirrors = append(usedMirrors, mirror)
					}
					missingChunks = findEmptyTimelineChunks(chunks, timeline, bucketMS)
				}
			}
		}

		remaining := len(missingChunks)
		filled := initialMissing - remaining
		switch {
		case remaining == 0:
			metrics.JustLogGapFillsTotal.WithLabelValues("recovered").Inc()
			v.logger.Info("chat: recovered empty chat chunks from secondary justlog mirror",
				"archive_id", archiveID,
				"recovered_chunks", filled,
				"recovered_messages", recoveredMsgs,
				"mirrors_used", strings.Join(usedMirrors, ","),
			)
		case filled > 0:
			metrics.JustLogGapFillsTotal.WithLabelValues("partial").Inc()
			v.logger.Warn("chat: partially recovered empty chat chunks from secondary justlog mirrors",
				"archive_id", archiveID,
				"recovered_chunks", filled,
				"remaining_empty_chunks", remaining,
				"recovered_messages", recoveredMsgs,
			)
		default:
			metrics.JustLogGapFillsTotal.WithLabelValues("unfilled").Inc()
			v.logger.Warn("chat: empty chat chunks remained after checking all justlog mirrors",
				"archive_id", archiveID,
				"remaining_empty_chunks", remaining,
				"mirror_count", len(mirrors),
			)
		}
	}

	// 3. Mirror any native Twitch emotes observed in logs.
	mirrorTwitchEmotesMap(ctx, v.mirror, seenTwitchEmotes, manifest, v.logger)

	// 4. Write all 5-minute gzipped chunks to MinIO (including empty gap chunks for O(1) seek)
	// and collect per-user messages for O(1) user lookup.
	userMsgs := make(map[string][]Message)
	if maxChunkIdx >= 0 {
		chunkCount = maxChunkIdx + 1
		for idx := 0; idx < chunkCount; idx++ {
			msgs := chunks[idx]
			if len(msgs) > 1 {
				sort.SliceStable(msgs, func(i, j int) bool {
					return msgs[i].OffsetMS < msgs[j].OffsetMS
				})
			}
			if msgs == nil {
				msgs = []Message{}
			}
			for _, m := range msgs {
				if uid := NormalizeUserID(m.UserID); uid != "" {
					userMsgs[uid] = append(userMsgs[uid], m)
				}
			}
			chunk := Chunk{
				ChunkIndex: idx,
				StartMS:    int64(idx) * bucketMS,
				EndMS:      int64(idx+1) * bucketMS,
				Messages:   msgs,
			}
			gz, encErr := EncodeChunkGzip(chunk)
			if encErr != nil {
				return "", 0, fmt.Errorf("chat: encode justlog chunk %d: %w", idx, encErr)
			}
			if v.store != nil {
				key := ChunkKey(archiveID, idx)
				if putErr := v.store.PutBytes(ctx, key, gz, "application/json", "gzip"); putErr != nil {
					return "", 0, fmt.Errorf("chat: upload justlog chunk %s: %w", key, putErr)
				}
			}
		}
	}

	if v.store != nil {
		if _, _, idxErr := UploadUserIndexFromMap(ctx, v.store, archiveID, userMsgs); idxErr != nil {
			return "", 0, fmt.Errorf("chat: upload justlog user index: %w", idxErr)
		}
	}

	// 5. Upload manifest.json and update archive metadata.
	manifest.ChunkCount = chunkCount
	manifest.BucketMS = bucketMS
	manifestKey = ManifestKey(archiveID)
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return "", 0, fmt.Errorf("chat: marshal justlog manifest: %w", err)
	}
	if v.store != nil {
		if err := v.store.PutBytes(ctx, manifestKey, manifestBytes, "application/json", ""); err != nil {
			return "", 0, fmt.Errorf("chat: upload justlog manifest %s: %w", manifestKey, err)
		}
	}
	if v.db != nil {
		if err := v.db.UpdateArchiveEmoteManifest(ctx, archiveID, manifestKey, chunkCount); err != nil {
			return "", 0, fmt.Errorf("chat: update archive emote manifest: %w", err)
		}
	}

	v.logger.Info("chat: justlog VOD chat import completed",
		"archive_id", archiveID,
		"channel", channel,
		"base_url", strings.Join(usedMirrors, ","),
		"timeline_spans", len(timeline.Spans),
		"messages", totalMessages,
		"chunks", chunkCount,
		"emotes", len(manifest.Emotes),
		"badges", len(manifest.Badges),
	)
	return manifestKey, chunkCount, nil
}

// findEmptyTimelineChunks returns the set of chunk indices covered by timeline that currently
// contain 0 messages, excluding a trailing final chunk with <30s of video.
func findEmptyTimelineChunks(chunks map[int][]Message, timeline *Timeline, bucketMS int64) map[int]struct{} {
	if timeline == nil || len(timeline.Spans) == 0 || bucketMS <= 0 {
		return nil
	}
	totalMediaMS := timeline.Spans[len(timeline.Spans)-1].MediaEndMS
	if totalMediaMS <= 0 {
		return nil
	}
	expected := int((totalMediaMS + bucketMS - 1) / bucketMS)
	if expected <= 0 {
		return nil
	}
	tailMS := totalMediaMS - int64(expected-1)*bucketMS
	missing := make(map[int]struct{})
	for idx := 0; idx < expected; idx++ {
		if idx == expected-1 && tailMS < justLogTailIgnoreMS && expected > 1 {
			continue
		}
		if len(chunks[idx]) == 0 {
			missing[idx] = struct{}{}
		}
	}
	return missing
}

func justLogDayURL(baseURL, channel string, day time.Time) string {
	dayUTC := day.UTC()
	return fmt.Sprintf(
		"%s/channel/%s/%04d/%02d/%02d?raw=1",
		baseURL,
		url.PathEscape(channel),
		dayUTC.Year(),
		int(dayUTC.Month()),
		dayUTC.Day(),
	)
}

func scanJustLogDay(
	ctx context.Context,
	httpClient *http.Client,
	dayURL string,
	onMessage func(ircMsg *IRCMessage),
) error {
	host := justLogHostLabel(dayURL)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dayURL, nil)
	if err != nil {
		metrics.JustLogRequestsTotal.WithLabelValues(host, "error").Inc()
		return err
	}
	req.Header.Set("User-Agent", "forsen-vods/1.0")

	resp, err := httpClient.Do(req)
	if err != nil {
		metrics.JustLogRequestsTotal.WithLabelValues(host, "error").Inc()
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNotFound {
		metrics.JustLogRequestsTotal.WithLabelValues(host, "not_found").Inc()
		return errJustLogNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		metrics.JustLogRequestsTotal.WithLabelValues(host, "error").Inc()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), justLogMaxLineBytes)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		ircMsg := ParseIRCLine(line)
		if ircMsg == nil || (ircMsg.Command != "PRIVMSG" && ircMsg.Command != "USERNOTICE") {
			continue
		}
		onMessage(ircMsg)
	}
	if err := scanner.Err(); err != nil {
		metrics.JustLogRequestsTotal.WithLabelValues(host, "error").Inc()
		return fmt.Errorf("scan lines: %w", err)
	}
	metrics.JustLogRequestsTotal.WithLabelValues(host, "ok").Inc()
	return nil
}

func (v *VODImporter) consumeJustLogDayTimeline(
	ctx context.Context,
	httpClient *http.Client,
	dayURL string,
	timeline *Timeline,
	bucketMS int64,
	onlyChunks map[int]struct{},
	chunks map[int][]Message,
	seenTwitchEmotes map[string]string,
	maxChunkIdx *int,
) (int, error) {
	count := 0
	err := scanJustLogDay(ctx, httpClient, dayURL, func(ircMsg *IRCMessage) {
		tsRaw := strings.TrimSpace(ircMsg.Tags["tmi-sent-ts"])
		if tsRaw == "" {
			return
		}
		tsMS, parseErr := strconv.ParseInt(tsRaw, 10, 64)
		if parseErr != nil {
			return
		}
		offsetMS, ok := timeline.OffsetForUTC(tsMS)
		if !ok {
			return
		}
		idx := ChunkIndexForOffset(offsetMS, bucketMS)
		if onlyChunks != nil {
			if _, want := onlyChunks[idx]; !want {
				return
			}
		}
		msg, ok := IRCMessageToChatMessage(ircMsg, offsetMS)
		if !ok {
			return
		}

		chunks[idx] = append(chunks[idx], msg)
		if idx > *maxChunkIdx {
			*maxChunkIdx = idx
		}
		for _, te := range msg.TwitchEmotes {
			if _, exists := seenTwitchEmotes[te.ID]; !exists {
				if code := ExtractEmoteCode(msg.Text, te.Start, te.End); code != "" {
					seenTwitchEmotes[te.ID] = code
				}
			}
		}
		count++
	})
	return count, err
}
