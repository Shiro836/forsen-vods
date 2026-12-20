package db

import (
	"context"
	"fmt"
	"sort"
	"strings"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/dbtx"
)

type matchedAutoLink struct {
	existingID uuid.UUID
	incoming   ArchiveLink
}

func normalizeAutoLink(l ArchiveLink) ArchiveLink {
	if l.Kind == "" {
		l.Kind = LinkKindYouTube
	}
	l.Source = LinkSourceAuto
	l.StartMS = max(int64(0), l.StartMS)
	l.EndMS = max(l.StartMS, l.EndMS)
	l.WatchedMS = max(int64(0), l.WatchedMS)
	l.YTDurationMS = max(int64(0), l.YTDurationMS)
	l.YTStartSec = max(0, l.YTStartSec)
	l.YTViewCount = clampViewCount(l.YTViewCount)
	return l
}

func autoLinkMatchKey(l ArchiveLink) string {
	if id := strings.TrimSpace(l.YouTubeID); id != "" {
		return "yt:" + id
	}
	if u := strings.TrimSpace(l.URL); u != "" {
		return "url:" + u
	}
	return ""
}

// matchAutoLinks diffs existing auto-extracted links against incoming scan results,
// greedily preserving existing UUIDs and created_at prioritized by overlap then nearest start_ms.
func matchAutoLinks(existing []ArchiveLink, incoming []ArchiveLink) (updates []matchedAutoLink, inserts []ArchiveLink, deleteIDs []uuid.UUID) {
	normIncoming := make([]ArchiveLink, len(incoming))
	for i, l := range incoming {
		normIncoming[i] = normalizeAutoLink(l)
	}

	type pair struct {
		exIdx     int
		inIdx     int
		overlaps  bool
		overlapMS int64
		startDiff int64
	}

	byKey := make(map[string][]int)
	for i, ex := range existing {
		if key := autoLinkMatchKey(ex); key != "" {
			byKey[key] = append(byKey[key], i)
		}
	}

	var pairs []pair
	for inIdx, in := range normIncoming {
		key := autoLinkMatchKey(in)
		if key == "" {
			continue
		}
		for _, exIdx := range byKey[key] {
			ex := existing[exIdx]
			ovStart := max(ex.StartMS, in.StartMS)
			ovEnd := min(ex.EndMS, in.EndMS)
			overlaps := ex.StartMS <= in.EndMS && in.StartMS <= ex.EndMS
			var overlapMS int64
			if overlaps && ovEnd > ovStart {
				overlapMS = ovEnd - ovStart
			}
			diff := ex.StartMS - in.StartMS
			if diff < 0 {
				diff = -diff
			}
			pairs = append(pairs, pair{
				exIdx:     exIdx,
				inIdx:     inIdx,
				overlaps:  overlaps,
				overlapMS: overlapMS,
				startDiff: diff,
			})
		}
	}

	sort.SliceStable(pairs, func(i, j int) bool {
		if pairs[i].overlaps != pairs[j].overlaps {
			return pairs[i].overlaps
		}
		if pairs[i].overlaps && pairs[i].overlapMS != pairs[j].overlapMS {
			return pairs[i].overlapMS > pairs[j].overlapMS
		}
		if pairs[i].startDiff != pairs[j].startDiff {
			return pairs[i].startDiff < pairs[j].startDiff
		}
		if pairs[i].exIdx != pairs[j].exIdx {
			return pairs[i].exIdx < pairs[j].exIdx
		}
		return pairs[i].inIdx < pairs[j].inIdx
	})

	usedEx := make([]bool, len(existing))
	usedIn := make([]bool, len(normIncoming))
	for _, p := range pairs {
		if usedEx[p.exIdx] || usedIn[p.inIdx] {
			continue
		}
		usedEx[p.exIdx] = true
		usedIn[p.inIdx] = true
		updates = append(updates, matchedAutoLink{
			existingID: existing[p.exIdx].ID,
			incoming:   normIncoming[p.inIdx],
		})
	}

	for i, in := range normIncoming {
		if !usedIn[i] {
			inserts = append(inserts, in)
		}
	}
	for i, ex := range existing {
		if !usedEx[i] {
			deleteIDs = append(deleteIDs, ex.ID)
		}
	}
	return updates, inserts, deleteIDs
}

// ReplaceAutoArchiveLinks reconciles auto-extracted links for an archive while
// preserving matched UUIDs and created_at and leaving manual segments untouched.
func (s *Store) ReplaceAutoArchiveLinks(ctx context.Context, archiveID uuid.UUID, links []ArchiveLink) error {
	return dbtx.Execute(ctx, s, dbtx.ReadCommitted, func(ctx context.Context) error {
		lockQ := Psql.Select(archiveLinkColumns...).
			From("archive_links").
			Where(sq.Eq{"archive_id": archiveID, "source": LinkSourceAuto}).
			OrderBy("start_ms ASC", "created_at ASC").
			Suffix("FOR UPDATE")
		existing, err := CollectRows(ctx, s, lockQ, scanArchiveLinkValue)
		if err != nil {
			return fmt.Errorf("db: lock existing auto links for archive %s: %w", archiveID, err)
		}

		updates, inserts, deleteIDs := matchAutoLinks(existing, links)

		if len(deleteIDs) > 0 {
			delQ := Psql.Delete("archive_links").Where(sq.Expr("id = ANY(?::uuid[])", deleteIDs))
			if _, err := s.Exec(ctx, delQ); err != nil {
				return fmt.Errorf("db: delete obsolete auto links for archive %s: %w", archiveID, err)
			}
		}

		if len(updates) > 0 {
			n := len(updates)
			ids := make([]uuid.UUID, n)
			kinds := make([]string, n)
			ytIDs := make([]string, n)
			urls := make([]string, n)
			titles := make([]string, n)
			chNames := make([]string, n)
			chURLs := make([]string, n)
			avatarKeys := make([]string, n)
			tags := make([]string, n)
			thumbKeys := make([]string, n)
			starts := make([]int64, n)
			ends := make([]int64, n)
			watched := make([]int64, n)
			ytDurs := make([]int64, n)
			ytStarts := make([]int32, n)
			ytViews := make([]*int64, n)
			createdBys := make([]string, n)
			for i, u := range updates {
				l := u.incoming
				ids[i] = u.existingID
				kinds[i] = l.Kind
				ytIDs[i] = l.YouTubeID
				urls[i] = l.URL
				titles[i] = l.Title
				chNames[i] = l.ChannelName
				chURLs[i] = l.ChannelURL
				avatarKeys[i] = strings.TrimSpace(l.ChannelAvatarKey)
				tags[i] = l.Tag
				thumbKeys[i] = l.ThumbnailKey
				starts[i] = l.StartMS
				ends[i] = l.EndMS
				watched[i] = l.WatchedMS
				ytDurs[i] = l.YTDurationMS
				ytStarts[i] = int32(l.YTStartSec)
				ytViews[i] = l.YTViewCount
				createdBys[i] = l.CreatedBy
			}
			updQ := Psql.Update("archive_links AS l").
				PrefixExpr(UnnestCTE("v",
					UnnestColumn{Name: "id", PGType: "uuid[]", Values: ids},
					UnnestColumn{Name: "kind", PGType: "text[]", Values: kinds},
					UnnestColumn{Name: "youtube_id", PGType: "text[]", Values: ytIDs},
					UnnestColumn{Name: "url", PGType: "text[]", Values: urls},
					UnnestColumn{Name: "title", PGType: "text[]", Values: titles},
					UnnestColumn{Name: "channel_name", PGType: "text[]", Values: chNames},
					UnnestColumn{Name: "channel_url", PGType: "text[]", Values: chURLs},
					UnnestColumn{Name: "channel_avatar_key", PGType: "text[]", Values: avatarKeys},
					UnnestColumn{Name: "tag", PGType: "text[]", Values: tags},
					UnnestColumn{Name: "thumbnail_key", PGType: "text[]", Values: thumbKeys},
					UnnestColumn{Name: "start_ms", PGType: "bigint[]", Values: starts},
					UnnestColumn{Name: "end_ms", PGType: "bigint[]", Values: ends},
					UnnestColumn{Name: "watched_ms", PGType: "bigint[]", Values: watched},
					UnnestColumn{Name: "yt_duration_ms", PGType: "bigint[]", Values: ytDurs},
					UnnestColumn{Name: "yt_start_sec", PGType: "int[]", Values: ytStarts},
					UnnestColumn{Name: "yt_view_count", PGType: "bigint[]", Values: ytViews},
					UnnestColumn{Name: "created_by", PGType: "text[]", Values: createdBys},
				)).
				Set("kind", sq.Expr("v.kind")).
				Set("youtube_id", sq.Expr("v.youtube_id")).
				Set("url", sq.Expr("v.url")).
				Set("title", sq.Expr("v.title")).
				Set("channel_name", sq.Expr("v.channel_name")).
				Set("channel_url", sq.Expr("v.channel_url")).
				Set("channel_avatar_key", sq.Expr("CASE WHEN v.channel_avatar_key <> '' THEN v.channel_avatar_key ELSE l.channel_avatar_key END")).
				Set("tag", sq.Expr("v.tag")).
				Set("thumbnail_key", sq.Expr("v.thumbnail_key")).
				Set("start_ms", sq.Expr("v.start_ms")).
				Set("end_ms", sq.Expr("v.end_ms")).
				Set("watched_ms", sq.Expr("v.watched_ms")).
				Set("yt_duration_ms", sq.Expr("v.yt_duration_ms")).
				Set("yt_start_sec", sq.Expr("v.yt_start_sec")).
				Set("yt_view_count", sq.Expr("COALESCE(v.yt_view_count, l.yt_view_count)")).
				Set("created_by", sq.Expr("v.created_by")).
				Set("updated_at", NowExpr).
				From("v").
				Where("l.id = v.id")
			if _, err := s.Exec(ctx, updQ); err != nil {
				return fmt.Errorf("db: bulk update %d matched auto links for archive %s: %w", n, archiveID, err)
			}
		}

		if len(inserts) > 0 {
			n := len(inserts)
			archIDs := make([]uuid.UUID, n)
			kinds := make([]string, n)
			sources := make([]string, n)
			ytIDs := make([]string, n)
			urls := make([]string, n)
			titles := make([]string, n)
			chNames := make([]string, n)
			chURLs := make([]string, n)
			avatarKeys := make([]string, n)
			tags := make([]string, n)
			thumbKeys := make([]string, n)
			starts := make([]int64, n)
			ends := make([]int64, n)
			watched := make([]int64, n)
			ytDurs := make([]int64, n)
			ytStarts := make([]int32, n)
			ytViews := make([]*int64, n)
			createdBys := make([]string, n)
			for i, l := range inserts {
				archIDs[i] = archiveID
				kinds[i] = l.Kind
				sources[i] = LinkSourceAuto
				ytIDs[i] = l.YouTubeID
				urls[i] = l.URL
				titles[i] = l.Title
				chNames[i] = l.ChannelName
				chURLs[i] = l.ChannelURL
				avatarKeys[i] = strings.TrimSpace(l.ChannelAvatarKey)
				tags[i] = l.Tag
				thumbKeys[i] = l.ThumbnailKey
				starts[i] = l.StartMS
				ends[i] = l.EndMS
				watched[i] = l.WatchedMS
				ytDurs[i] = l.YTDurationMS
				ytStarts[i] = int32(l.YTStartSec)
				ytViews[i] = l.YTViewCount
				createdBys[i] = l.CreatedBy
			}
			insQ := Psql.Insert("archive_links").
				PrefixExpr(UnnestCTE("v",
					UnnestColumn{Name: "archive_id", PGType: "uuid[]", Values: archIDs},
					UnnestColumn{Name: "kind", PGType: "text[]", Values: kinds},
					UnnestColumn{Name: "source", PGType: "text[]", Values: sources},
					UnnestColumn{Name: "youtube_id", PGType: "text[]", Values: ytIDs},
					UnnestColumn{Name: "url", PGType: "text[]", Values: urls},
					UnnestColumn{Name: "title", PGType: "text[]", Values: titles},
					UnnestColumn{Name: "channel_name", PGType: "text[]", Values: chNames},
					UnnestColumn{Name: "channel_url", PGType: "text[]", Values: chURLs},
					UnnestColumn{Name: "channel_avatar_key", PGType: "text[]", Values: avatarKeys},
					UnnestColumn{Name: "tag", PGType: "text[]", Values: tags},
					UnnestColumn{Name: "thumbnail_key", PGType: "text[]", Values: thumbKeys},
					UnnestColumn{Name: "start_ms", PGType: "bigint[]", Values: starts},
					UnnestColumn{Name: "end_ms", PGType: "bigint[]", Values: ends},
					UnnestColumn{Name: "watched_ms", PGType: "bigint[]", Values: watched},
					UnnestColumn{Name: "yt_duration_ms", PGType: "bigint[]", Values: ytDurs},
					UnnestColumn{Name: "yt_start_sec", PGType: "int[]", Values: ytStarts},
					UnnestColumn{Name: "yt_view_count", PGType: "bigint[]", Values: ytViews},
					UnnestColumn{Name: "created_by", PGType: "text[]", Values: createdBys},
				)).
				Columns(archiveLinkInsertColumns...).
				Select(sq.Select(archiveLinkInsertColumns...).From("v"))
			if _, err := s.Exec(ctx, insQ); err != nil {
				return fmt.Errorf("db: bulk insert %d auto links for archive %s: %w", n, archiveID, err)
			}
		}
		return nil
	})
}

func (s *Store) ListChannelURLsMissingAvatars(ctx context.Context, includeExisting bool) ([]string, error) {
	q := Psql.Select("DISTINCT channel_url").
		From("archive_links").
		Where(sq.NotEq{"channel_url": ""}).
		OrderBy("channel_url ASC")
	if !includeExisting {
		q = q.Where(sq.Eq{"channel_avatar_key": ""})
	}
	out, err := CollectRows(ctx, s, q, scanString)
	if err != nil {
		return nil, fmt.Errorf("db: list channel urls for avatar backfill: %w", err)
	}
	return out, nil
}

func (s *Store) UpdateChannelAvatars(ctx context.Context, avatars map[string]string) (int64, error) {
	if len(avatars) == 0 {
		return 0, nil
	}
	urls := make([]string, 0, len(avatars))
	keys := make([]string, 0, len(avatars))
	for u, k := range avatars {
		u = strings.TrimSpace(u)
		k = strings.TrimSpace(k)
		if u == "" || k == "" {
			continue
		}
		urls = append(urls, u)
		keys = append(keys, k)
	}
	if len(urls) == 0 {
		return 0, nil
	}

	q := Psql.Update("archive_links AS l").
		PrefixExpr(UnnestCTE("v",
			UnnestColumn{Name: "channel_url", PGType: "text[]", Values: urls},
			UnnestColumn{Name: "avatar_key", PGType: "text[]", Values: keys},
		)).
		Set("channel_avatar_key", sq.Expr("v.avatar_key")).
		Set("updated_at", NowExpr).
		From("v").
		Where("l.channel_url = v.channel_url").
		Where("l.channel_avatar_key IS DISTINCT FROM v.avatar_key")
	affected, err := s.Exec(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("db: update channel avatars: %w", err)
	}
	return affected, nil
}

func (s *Store) ListYouTubeIDsMissingViews(ctx context.Context, includeExisting bool) ([]string, error) {
	q := Psql.Select("DISTINCT youtube_id").
		From("archive_links").
		Where(sq.NotEq{"youtube_id": ""}).
		OrderBy("youtube_id ASC")
	if !includeExisting {
		q = q.Where(sq.Eq{"yt_view_count": nil})
	}
	out, err := CollectRows(ctx, s, q, scanString)
	if err != nil {
		return nil, fmt.Errorf("db: list youtube ids for views backfill: %w", err)
	}
	return out, nil
}

func (s *Store) UpdateLinkViewCounts(ctx context.Context, counts map[string]int64) (int64, error) {
	if len(counts) == 0 {
		return 0, nil
	}
	ids := make([]string, 0, len(counts))
	views := make([]int64, 0, len(counts))
	for id, v := range counts {
		id = strings.TrimSpace(id)
		if id == "" || v < 0 {
			continue
		}
		ids = append(ids, id)
		views = append(views, v)
	}
	if len(ids) == 0 {
		return 0, nil
	}

	q := Psql.Update("archive_links AS l").
		PrefixExpr(UnnestCTE("v",
			UnnestColumn{Name: "youtube_id", PGType: "text[]", Values: ids},
			UnnestColumn{Name: "view_count", PGType: "bigint[]", Values: views},
		)).
		Set("yt_view_count", sq.Expr("v.view_count")).
		Set("updated_at", NowExpr).
		From("v").
		Where("l.youtube_id = v.youtube_id").
		Where("l.yt_view_count IS DISTINCT FROM v.view_count")
	affected, err := s.Exec(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("db: update link view counts: %w", err)
	}
	return affected, nil
}

func scanString(row Row) (string, error) {
	var s string
	err := row.Scan(&s)
	return s, err
}
