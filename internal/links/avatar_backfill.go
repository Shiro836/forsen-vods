package links

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

// ChannelAvatarBackfillDB is the narrow database contract for BackfillChannelAvatars.
type ChannelAvatarBackfillDB interface {
	ListChannelURLsMissingAvatars(ctx context.Context, includeExisting bool) ([]string, error)
	UpdateChannelAvatars(ctx context.Context, avatars map[string]string) (int64, error)
}

// ChannelAvatarResolver resolves YouTube channel IDs to avatar image URLs.
type ChannelAvatarResolver interface {
	FetchChannelAvatars(ctx context.Context, channelIDs []string) (map[string]string, error)
}

// ChannelAvatarBackfillResult summarizes a channel avatar mirroring backfill run.
type ChannelAvatarBackfillResult struct {
	TotalChannels int
	Resolved      int
	Mirrored      int
	Failed        int
	RowsUpdated   int64
}

// BackfillChannelAvatars resolves YouTube channel avatar URLs in batches via YouTube
// Data API v3, mirrors them concurrently into object storage, and updates archive_links.
func BackfillChannelAvatars(
	ctx context.Context,
	storeDB ChannelAvatarBackfillDB,
	objStore ImageMirrorStore,
	resolver ChannelAvatarResolver,
	httpClient *http.Client,
	includeExisting bool,
	logger *slog.Logger,
) (*ChannelAvatarBackfillResult, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}

	urls, err := storeDB.ListChannelURLsMissingAvatars(ctx, includeExisting)
	if err != nil {
		return nil, fmt.Errorf("links: list channel urls: %w", err)
	}
	urlByID := make(map[string]string, len(urls))
	channelIDs := make([]string, 0, len(urls))
	for _, u := range urls {
		if cid := ExtractYouTubeChannelID(u); cid != "" {
			if _, exists := urlByID[cid]; !exists {
				urlByID[cid] = u
				channelIDs = append(channelIDs, cid)
			}
		}
	}
	res := &ChannelAvatarBackfillResult{TotalChannels: len(channelIDs)}
	if len(channelIDs) == 0 {
		return res, nil
	}

	avatarURLs, err := resolver.FetchChannelAvatars(ctx, channelIDs)
	if err != nil {
		return nil, fmt.Errorf("links: fetch channel avatars: %w", err)
	}
	res.Resolved = len(avatarURLs)

	type mirrorJob struct {
		cid       string
		chURL     string
		avatarURL string
	}
	jobsCh := make(chan mirrorJob, len(avatarURLs))
	for cid, avURL := range avatarURLs {
		jobsCh <- mirrorJob{cid: cid, chURL: urlByID[cid], avatarURL: avURL}
	}
	close(jobsCh)

	var (
		mu       sync.Mutex
		mirrored = make(map[string]string, len(avatarURLs))
		wg       sync.WaitGroup
	)
	const workers = 12
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobsCh {
				key, mErr := MirrorImage(ctx, httpClient, objStore, ChannelAvatarKey(job.cid), job.avatarURL, includeExisting)
				mu.Lock()
				if mErr != nil {
					res.Failed++
					logger.Warn("mirror channel avatar failed", "channel_id", job.cid, "error", mErr)
				} else if key != "" {
					mirrored[job.chURL] = key
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	res.Mirrored = len(mirrored)

	updated, err := storeDB.UpdateChannelAvatars(ctx, mirrored)
	if err != nil {
		return res, fmt.Errorf("links: update channel avatars: %w", err)
	}
	res.RowsUpdated = updated
	return res, nil
}
