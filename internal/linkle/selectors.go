package linkle

import (
	"crypto/sha256"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// SeededRNG builds a deterministic ChaCha8 RNG from any seed string.
func SeededRNG(seed string) *rand.Rand {
	sum := sha256.Sum256([]byte(seed))
	return rand.New(rand.NewChaCha8(sum))
}

// DedupeLinksByYT picks at most one link per distinct YouTubeID (unbiased via rng),
// preserving canonical input order.
func DedupeLinksByYT(items []db.LinkPoolItem, rng *rand.Rand) []db.LinkPoolItem {
	if len(items) <= 1 {
		return append([]db.LinkPoolItem(nil), items...)
	}
	groups := make(map[string][]int, len(items))
	order := make([]string, 0, len(items))
	for i, it := range items {
		key := strings.TrimSpace(it.YouTubeID)
		if key == "" {
			key = "id:" + it.ID.String()
		}
		if _, ok := groups[key]; !ok {
			order = append(order, key)
		}
		groups[key] = append(groups[key], i)
	}
	out := make([]db.LinkPoolItem, 0, len(order))
	for _, key := range order {
		idxs := groups[key]
		pick := idxs[0]
		if len(idxs) > 1 && rng != nil {
			pick = idxs[rng.IntN(len(idxs))]
		}
		out = append(out, items[pick])
	}
	return out
}

// DedupeLinksByArchive picks at most one link per archive_id.
func DedupeLinksByArchive(items []db.LinkPoolItem, rng *rand.Rand) []db.LinkPoolItem {
	if len(items) <= 1 {
		return append([]db.LinkPoolItem(nil), items...)
	}
	groups := make(map[uuid.UUID][]int, len(items))
	order := make([]uuid.UUID, 0, len(items))
	for i, it := range items {
		if _, ok := groups[it.ArchiveID]; !ok {
			order = append(order, it.ArchiveID)
		}
		groups[it.ArchiveID] = append(groups[it.ArchiveID], i)
	}
	out := make([]db.LinkPoolItem, 0, len(order))
	for _, aid := range order {
		idxs := groups[aid]
		pick := idxs[0]
		if len(idxs) > 1 && rng != nil {
			pick = idxs[rng.IntN(len(idxs))]
		}
		out = append(out, items[pick])
	}
	return out
}

// SelectSpreadByQuantile partitions an already-ordered slice into n equal-mass strata
// and picks one item from each stratum so ForsGuesser rounds span eras evenly.
func SelectSpreadByQuantile[T any](items []T, n int, rng *rand.Rand) []T {
	if n <= 0 || len(items) == 0 {
		return nil
	}
	if len(items) <= n {
		out := append([]T(nil), items...)
		if rng != nil {
			rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
		}
		return out
	}
	out := make([]T, 0, n)
	for i := 0; i < n; i++ {
		lo := (i * len(items)) / n
		hi := ((i + 1) * len(items)) / n
		if hi <= lo {
			hi = lo + 1
		}
		if hi > len(items) {
			hi = len(items)
		}
		idx := lo
		if hi-lo > 1 && rng != nil {
			idx = lo + rng.IntN(hi-lo)
		}
		out = append(out, items[idx])
	}
	if rng != nil {
		rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	}
	return out
}

// SelectStratifiedLog selects n distinct-channel, distinct-youtube_id links spaced by
// at least targetRatio on YTViewCount, gracefully relaxing toward minRatio on narrow pools.
func SelectStratifiedLog(items []db.LinkPoolItem, n int, targetRatio, minRatio float64, rng *rand.Rand) ([]db.LinkPoolItem, error) {
	if n <= 0 {
		return nil, fmt.Errorf("%w: invalid count %d", ErrPoolTooNarrow, n)
	}
	deduped := DedupeLinksByYT(items, rng)
	valid := make([]db.LinkPoolItem, 0, len(deduped))
	for _, it := range deduped {
		if it.YTViewCount != nil && *it.YTViewCount > 0 {
			valid = append(valid, it)
		}
	}
	if len(valid) < n {
		return nil, fmt.Errorf("%w: only %d links with views (need %d)", ErrPoolTooNarrow, len(valid), n)
	}
	sort.Slice(valid, func(i, j int) bool {
		vi, vj := *valid[i].YTViewCount, *valid[j].YTViewCount
		if vi != vj {
			return vi < vj
		}
		return valid[i].ID.String() < valid[j].ID.String()
	})

	ratios := []float64{targetRatio, (targetRatio + minRatio) / 2, minRatio}
	for _, ratio := range ratios {
		if ratio < 1.05 {
			ratio = 1.05
		}
		for attempt := 0; attempt < 40; attempt++ {
			picked, ok := tryPickLogSpaced(valid, n, ratio, rng)
			if ok {
				return picked, nil
			}
		}
	}
	return nil, fmt.Errorf("%w: cannot find %d links spaced >= %.1fx on views", ErrPoolTooNarrow, n, minRatio)
}

func tryPickLogSpaced(sorted []db.LinkPoolItem, n int, ratio float64, rng *rand.Rand) ([]db.LinkPoolItem, bool) {
	minV := math.Log(float64(*sorted[0].YTViewCount))
	maxV := math.Log(float64(*sorted[len(sorted)-1].YTViewCount))
	step := math.Log(ratio)
	if maxV-minV < float64(n-1)*step {
		return nil, false
	}

	out := make([]db.LinkPoolItem, 0, n)
	usedCh := make(map[string]struct{}, n)
	usedYT := make(map[string]struct{}, n)
	loIdx := 0

	for slot := 0; slot < n; slot++ {
		rem := n - 1 - slot
		maxAllowedLog := maxV - float64(rem)*step
		var cands []int
		for i := loIdx; i < len(sorted); i++ {
			v := math.Log(float64(*sorted[i].YTViewCount))
			if v > maxAllowedLog+1e-9 {
				break
			}
			if slot > 0 {
				prevV := math.Log(float64(*out[slot-1].YTViewCount))
				if v-prevV < step-1e-9 {
					continue
				}
			}
			ch := strings.ToLower(strings.TrimSpace(sorted[i].ChannelName))
			if ch != "" {
				if _, dup := usedCh[ch]; dup {
					continue
				}
			}
			if sorted[i].YouTubeID != "" {
				if _, dup := usedYT[sorted[i].YouTubeID]; dup {
					continue
				}
			}
			cands = append(cands, i)
		}
		if len(cands) == 0 {
			return nil, false
		}
		// Bias slightly toward the slot's quantile band so picks spread nicely across the full range.
		bandSize := max(1, len(cands)/(rem+1))
		pickIdx := cands[0]
		if bandSize > 1 && rng != nil {
			pickIdx = cands[rng.IntN(bandSize)]
		} else if len(cands) > 1 && rng != nil {
			pickIdx = cands[rng.IntN(len(cands))]
		}
		it := sorted[pickIdx]
		out = append(out, it)
		if ch := strings.ToLower(strings.TrimSpace(it.ChannelName)); ch != "" {
			usedCh[ch] = struct{}{}
		}
		if it.YouTubeID != "" {
			usedYT[it.YouTubeID] = struct{}{}
		}
		loIdx = pickIdx + 1
	}
	return out, true
}

// EmoteCosine computes L2-normalized cosine similarity over EmoteStat.Lift vectors.
func EmoteCosine(a, b []db.EmoteStat) float64 {
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	ma := make(map[string]float64, len(a))
	var normA float64
	for _, e := range a {
		w := e.Lift
		if w <= 0 {
			w = e.Share
		}
		if w <= 0 {
			continue
		}
		ma[e.Code] = w
		normA += w * w
	}
	if normA == 0 {
		return 0
	}
	var dot, normB float64
	for _, e := range b {
		w := e.Lift
		if w <= 0 {
			w = e.Share
		}
		if w <= 0 {
			continue
		}
		normB += w * w
		if wa, ok := ma[e.Code]; ok {
			dot += wa * w
		}
	}
	if normB == 0 {
		return 0
	}
	return dot / (math.Sqrt(normA) * math.Sqrt(normB))
}

// SelectEmoteDecoys picks warm (close emote neighbors), mid (adjacent), and wild (contrasting)
// decoys for Linkle Classic's 8-card deduction board, enforcing distinct youtube_id and channel.
func SelectEmoteDecoys(
	target db.LinkPoolItem,
	pool []db.LinkPoolItem,
	emotesByLink map[uuid.UUID][]db.EmoteStat,
	warm, mid, wild int,
	rng *rand.Rand,
) []db.LinkPoolItem {
	targetEmotes := emotesByLink[target.ID]
	usedCh := map[string]struct{}{}
	usedYT := map[string]struct{}{}
	if ch := strings.ToLower(strings.TrimSpace(target.ChannelName)); ch != "" {
		usedCh[ch] = struct{}{}
	}
	if target.YouTubeID != "" {
		usedYT[target.YouTubeID] = struct{}{}
	}

	type scored struct {
		item db.LinkPoolItem
		sim  float64
	}
	var warmC, midC, wildC, allC []scored
	for _, it := range pool {
		if it.ID == target.ID {
			continue
		}
		if it.YouTubeID != "" {
			if _, dup := usedYT[it.YouTubeID]; dup {
				continue
			}
		}
		sim := EmoteCosine(targetEmotes, emotesByLink[it.ID])
		sc := scored{item: it, sim: sim}
		allC = append(allC, sc)
		switch {
		case sim >= 0.38 && sim <= 0.88:
			warmC = append(warmC, sc)
		case sim >= 0.14 && sim < 0.38:
			midC = append(midC, sc)
		case sim < 0.14:
			wildC = append(wildC, sc)
		}
	}

	shuffleScored := func(s []scored) {
		if rng != nil && len(s) > 1 {
			rng.Shuffle(len(s), func(i, j int) { s[i], s[j] = s[j], s[i] })
		}
	}
	shuffleScored(warmC)
	shuffleScored(midC)
	shuffleScored(wildC)
	shuffleScored(allC)

	need := warm + mid + wild
	out := make([]db.LinkPoolItem, 0, need)
	usedID := map[uuid.UUID]struct{}{target.ID: {}}

	take := func(src []scored, count int, allowDupCh bool) {
		for _, sc := range src {
			if count <= 0 || len(out) >= need {
				return
			}
			if _, ok := usedID[sc.item.ID]; ok {
				continue
			}
			if sc.item.YouTubeID != "" {
				if _, ok := usedYT[sc.item.YouTubeID]; ok {
					continue
				}
			}
			ch := strings.ToLower(strings.TrimSpace(sc.item.ChannelName))
			if !allowDupCh && ch != "" {
				if _, ok := usedCh[ch]; ok {
					continue
				}
			}
			out = append(out, sc.item)
			usedID[sc.item.ID] = struct{}{}
			if sc.item.YouTubeID != "" {
				usedYT[sc.item.YouTubeID] = struct{}{}
			}
			if ch != "" {
				usedCh[ch] = struct{}{}
			}
			count--
		}
	}

	take(warmC, warm, false)
	take(midC, mid, false)
	take(wildC, wild, false)
	if len(out) < need {
		take(allC, need-len(out), false)
	}
	if len(out) < need {
		take(allC, need-len(out), true)
	}
	return out
}

// SelectMutuallyDistinctive greedily picks n links whose emote vectors stay below maxCosine
// and whose #1 top emotes and channels do not collide (for Link Grid & Hear the Chat).
func SelectMutuallyDistinctive(
	pool []db.LinkPoolItem,
	emotesByLink map[uuid.UUID][]db.EmoteStat,
	n int,
	maxCosine float64,
	rng *rand.Rand,
) []db.LinkPoolItem {
	deduped := DedupeLinksByYT(pool, rng)
	if rng != nil && len(deduped) > 1 {
		rng.Shuffle(len(deduped), func(i, j int) { deduped[i], deduped[j] = deduped[j], deduped[i] })
	}

	out := make([]db.LinkPoolItem, 0, n)
	usedCh := make(map[string]struct{}, n)
	usedTop1 := make(map[string]struct{}, n)

	passes := []struct {
		checkCos  bool
		checkTop1 bool
		checkCh   bool
	}{
		{true, true, true},
		{true, false, true},
		{false, false, true},
		{false, false, false},
	}
	usedID := make(map[uuid.UUID]struct{}, n)

	for _, pass := range passes {
		for _, it := range deduped {
			if len(out) >= n {
				return out
			}
			if _, ok := usedID[it.ID]; ok {
				continue
			}
			ch := strings.ToLower(strings.TrimSpace(it.ChannelName))
			if pass.checkCh && ch != "" {
				if _, dup := usedCh[ch]; dup {
					continue
				}
			}
			em := emotesByLink[it.ID]
			top1 := ""
			if len(em) > 0 {
				top1 = em[0].Code
			}
			if pass.checkTop1 && top1 != "" {
				if _, dup := usedTop1[top1]; dup {
					continue
				}
			}
			if pass.checkCos {
				tooClose := false
				for _, prev := range out {
					if EmoteCosine(em, emotesByLink[prev.ID]) > maxCosine {
						tooClose = true
						break
					}
				}
				if tooClose {
					continue
				}
			}
			out = append(out, it)
			usedID[it.ID] = struct{}{}
			if ch != "" {
				usedCh[ch] = struct{}{}
			}
			if top1 != "" {
				usedTop1[top1] = struct{}{}
			}
		}
	}
	return out
}

// LinkSafeOffsets returns up to 3 fallback timestamps strictly inside [start+3s, end-3s]
// (guarding EndMS's +2000ms post-visibility tail).
func LinkSafeOffsets(l db.LinkCandidate) []int64 {
	lo := l.StartMS + 3000
	hi := l.EndMS - 3000
	if hi <= lo {
		mid := l.StartMS + (l.EndMS-l.StartMS)/2
		if mid < 0 {
			mid = 0
		}
		return []int64{mid}
	}
	clamp := func(v int64) int64 {
		if v < lo {
			return lo
		}
		if v > hi {
			return hi
		}
		return v
	}
	span := hi - lo
	mid := lo + span/2
	third := lo + span/3
	twoThird := lo + (2*span)/3

	var out []int64
	add := func(v int64) {
		v = clamp(v)
		for _, prev := range out {
			if abs64(prev-v) < 4000 {
				return
			}
		}
		out = append(out, v)
	}
	if l.HasSignals && l.Peak5sOffsetMS >= lo && l.Peak5sOffsetMS <= hi {
		// Aim ~2s before chat peak so the on-screen video stimulus is visible.
		add(l.Peak5sOffsetMS - 2000)
	}
	add(mid)
	add(third)
	add(twoThird)
	if len(out) > 3 {
		out = out[:3]
	}
	return out
}

// ChapterSafeOffsets returns up to 3 fallback timestamps inside a gameplay chapter,
// avoiding the first 90s and last 60s on chapters >= 5 minutes (skipping queue/outro slates).
func ChapterSafeOffsets(c db.ChapterCandidate) []int64 {
	dur := c.DurationMS
	if dur <= 0 {
		return []int64{c.OffsetMS + 30000}
	}
	lo := c.OffsetMS
	hi := c.OffsetMS + dur
	if dur >= 300000 {
		lo += 90000
		hi -= 60000
	} else if dur >= 30000 {
		lo += 10000
		hi -= 10000
	}
	if hi <= lo {
		return []int64{c.OffsetMS + dur/2}
	}
	clamp := func(v int64) int64 {
		if v < lo {
			return lo
		}
		if v > hi {
			return hi
		}
		return v
	}
	span := hi - lo
	var out []int64
	add := func(v int64) {
		v = clamp(v)
		for _, prev := range out {
			if abs64(prev-v) < 15000 {
				return
			}
		}
		out = append(out, v)
	}
	if c.HasSignals && c.Peak5sOffsetMS >= lo && c.Peak5sOffsetMS <= hi {
		add(c.Peak5sOffsetMS - 2000)
	}
	add(lo + span/2)
	add(lo + span/3)
	add(lo + (2*span)/3)
	if len(out) > 3 {
		out = out[:3]
	}
	return out
}

func abs64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

// FormatEmoteAssetURL converts a stored MinIO emote asset key or URL to a public /media/ URL.
func FormatEmoteAssetURL(asset string) string {
	a := strings.TrimSpace(asset)
	if a == "" {
		return ""
	}
	if strings.HasPrefix(a, "/media/") || strings.HasPrefix(a, "http://") || strings.HasPrefix(a, "https://") {
		return a
	}
	return "/media/" + strings.TrimLeft(a, "/")
}

// EmoteStatsToBars projects up to max EmoteStat items into sanitized EmoteBarItems.
func EmoteStatsToBars(stats []db.EmoteStat, max int) []EmoteBarItem {
	if max <= 0 || len(stats) == 0 {
		return nil
	}
	n := len(stats)
	if n > max {
		n = max
	}
	out := make([]EmoteBarItem, 0, n)
	for i := 0; i < n; i++ {
		e := stats[i]
		out = append(out, EmoteBarItem{
			Code:        e.Code,
			AssetURL:    FormatEmoteAssetURL(e.Asset),
			UniqueUsers: e.UniqueUsers,
			Share:       e.Share,
			Lift:        e.Lift,
			Rank:        e.Rank,
		})
	}
	return out
}

// FormatDurationShort formats milliseconds as m:ss or h:mm:ss.
func FormatDurationShort(ms int64) string {
	if ms <= 0 {
		return "0:00"
	}
	sec := ms / 1000
	h := sec / 3600
	m := (sec % 3600) / 60
	s := sec % 60
	if h > 0 {
		return fmt.Sprintf("%d:%02d:%02d", h, m, s)
	}
	return fmt.Sprintf("%d:%02d", m, s)
}

// FormatViewsShort formats view counts like 1.4M, 420K, 8,920.
func FormatViewsShort(v int64) string {
	switch {
	case v >= 1_000_000_000:
		return fmt.Sprintf("%.1fB", float64(v)/1e9)
	case v >= 1_000_000:
		return fmt.Sprintf("%.1fM", float64(v)/1e6)
	case v >= 10_000:
		return fmt.Sprintf("%.0fK", float64(v)/1e3)
	case v >= 1_000:
		return fmt.Sprintf("%.1fK", float64(v)/1e3)
	default:
		return fmt.Sprintf("%d", v)
	}
}

// OutcomeLabel turns a db.LinkOutcome* constant into clean human copy.
func OutcomeLabel(outcome string) string {
	switch outcome {
	case db.LinkOutcomeEarlySkip:
		return "Early skip"
	case db.LinkOutcomeMidSkip:
		return "Mid skip"
	case db.LinkOutcomeDonoCap:
		return "Dono-cap watch"
	case db.LinkOutcomeFinished:
		return "Watched to end"
	case db.LinkOutcomeOvertime:
		return "Overtime hook"
	default:
		return "Watched"
	}
}

// WatchLinkURL returns the watch-page deep link that boots zoomed segment focus mode.
func WatchLinkURL(archiveID, linkID uuid.UUID) string {
	return fmt.Sprintf("/vod/%s?link=%s", archiveID.String(), linkID.String())
}

// WatchChapterURL returns the watch-page deep link jumping to a chapter offset.
func WatchChapterURL(archiveID uuid.UUID, offsetMS int64) string {
	sec := offsetMS / 1000
	if sec < 0 {
		sec = 0
	}
	return fmt.Sprintf("/vod/%s?t=%d", archiveID.String(), sec)
}
