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
)

const (
	DefaultJustLogBaseURL = "https://logs.ivr.fi"
	justLogMaxLineBytes   = 1024 * 1024 // 1 MiB per IRC line
)

// ImportFromJustLog downloads raw IRCv3 channel logs from a JustLog instance (e.g. https://logs.ivr.fi)
// covering [startedAt, endedAt] across UTC day boundaries, slices messages strictly to the VOD window,
// snapshots 7TV/BTTV/FFZ/Twitch emotes & badges, writes 5-minute gzipped chunks + manifest.json to MinIO,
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

// ImportFromJustLogTimeline imports historical VOD chat from JustLog using a piecewise
// UTC -> media-offset Timeline so mid-stream disconnect gaps and pre-roll ad slates stay
// accurately synchronized with playback.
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

	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		baseURL = DefaultJustLogBaseURL
	}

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

	dayCursor := time.Date(startUTC.Year(), startUTC.Month(), startUTC.Day(), 0, 0, 0, 0, time.UTC)
	lastDay := time.Date(endUTC.Year(), endUTC.Month(), endUTC.Day(), 0, 0, 0, 0, time.UTC)

	for !dayCursor.After(lastDay) {
		if err := ctx.Err(); err != nil {
			return "", 0, err
		}

		dayURL := justLogDayURL(baseURL, channel, dayCursor)

		dayCount, fetchErr := v.consumeJustLogDayTimeline(
			ctx,
			httpClient,
			dayURL,
			timeline,
			bucketMS,
			chunks,
			seenTwitchEmotes,
			&maxChunkIdx,
		)
		if fetchErr != nil {
			return "", 0, fmt.Errorf("chat: fetch justlog %s: %w", dayURL, fetchErr)
		}
		totalMessages += dayCount
		dayCursor = dayCursor.AddDate(0, 0, 1)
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
		"base_url", baseURL,
		"timeline_spans", len(timeline.Spans),
		"messages", totalMessages,
		"chunks", chunkCount,
		"emotes", len(manifest.Emotes),
		"badges", len(manifest.Badges),
	)
	return manifestKey, chunkCount, nil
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
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dayURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "forsen-vods/1.0")

	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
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
		return fmt.Errorf("scan lines: %w", err)
	}
	return nil
}

func (v *VODImporter) consumeJustLogDayTimeline(
	ctx context.Context,
	httpClient *http.Client,
	dayURL string,
	timeline *Timeline,
	bucketMS int64,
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
		msg, ok := IRCMessageToChatMessage(ircMsg, offsetMS)
		if !ok {
			return
		}

		idx := ChunkIndexForOffset(offsetMS, bucketMS)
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
