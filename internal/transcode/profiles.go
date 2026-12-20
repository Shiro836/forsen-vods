package transcode

import (
	"sort"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

// Chapter-adaptive SVT-AV1 profile names.
const (
	ProfileNameReact  = "react"
	ProfileNameGame2D = "game_2d"
	ProfileNameGame3D = "game_3d"
)

// Profile defines the chapter-adaptive AV1 tuning for both SVT-AV1 (SCM/CRF) and Ada av1_nvenc (CQ).
type Profile struct {
	Name    string
	SCM     int
	CRF     int
	NVENCCQ int
}

// ChunkPlan describes one contiguous transcode work unit split strictly on segment boundaries.
type ChunkPlan struct {
	Index               int
	Segments            []mediautil.SegmentEntry
	StartMS             int64
	EndMS               int64
	Profile             Profile
	DiscontinuityBefore bool
}

// DurationMS returns the cumulative duration of the segments in the chunk.
func (c ChunkPlan) DurationMS() int64 {
	var total int64
	for _, seg := range c.Segments {
		total += seg.DurationMS
	}
	return total
}

var reactCategories = map[string]struct{}{
	"":                              {},
	"just chatting":                 {},
	"pools, hot tubs, and beaches":  {},
	"talk shows & podcasts":         {},
	"special events":                {},
	"art":                           {},
	"music":                         {},
	"watch parties":                 {},
	"software and game development": {},
	"science & technology":          {},
	"asmr":                          {},
	"politics":                      {},
	"makers & crafting":             {},
	"food & drink":                  {},
	"i'm only sleeping":             {},
	"always on":                     {},
}

var game2DCategories = map[string]struct{}{
	"hearthstone":                           {},
	"chess":                                 {},
	"slay the spire":                        {},
	"balatro":                               {},
	"teamfight tactics":                     {},
	"tft":                                   {},
	"auto chess":                            {},
	"dota underlords":                       {},
	"terraria":                              {},
	"the binding of isaac":                  {},
	"the binding of isaac: rebirth":         {},
	"the binding of isaac: repentance":      {},
	"binding of isaac":                      {},
	"poker":                                 {},
	"geoguessr":                             {},
	"super auto pets":                       {},
	"baba is you":                           {},
	"celeste":                               {},
	"hollow knight":                         {},
	"stardew valley":                        {},
	"ftl: faster than light":                {},
	"into the breach":                       {},
	"darkest dungeon":                       {},
	"darkest dungeon ii":                    {},
	"inscryption":                           {},
	"monster train":                         {},
	"vampire survivors":                     {},
	"brotato":                               {},
	"factorio":                              {},
	"rimworld":                              {},
	"oxygen not included":                   {},
	"gwent: the witcher card game":          {},
	"magic: the gathering":                  {},
	"yu-gi-oh! master duel":                 {},
	"tabletop simulator":                    {},
	"board games":                           {},
	"retro":                                 {},
	"jackbox party packs":                   {},
	"gartic phone":                          {},
	"among us":                              {},
	"bloons td 6":                           {},
	"plants vs. zombies":                    {},
	"papers, please":                        {},
	"undertale":                             {},
	"deltarune":                             {},
	"noita":                                 {},
	"spelunky":                              {},
	"spelunky 2":                            {},
	"jump king":                             {},
	"getting over it":                       {},
	"getting over it with bennett foddy":    {},
	"a difficult game about climbing":       {},
	"suika game":                            {},
	"buckshot roulette":                     {},
	"liar's bar":                            {},
}

// SelectProfileForChapter maps a Twitch chapter game/category name to its calibrated
// SVT-AV1 profile per docs/COMPRESSION_ANALYSIS.md.
func SelectProfileForChapter(gameName string, cfg config.Config) Profile {
	crfReact := cfg.SVTAV1CRFReact
	if crfReact <= 0 {
		crfReact = 29
	}
	crfGame2D := cfg.SVTAV1CRFGame2D
	if crfGame2D <= 0 {
		crfGame2D = 26
	}
	crfGame3D := cfg.SVTAV1CRFGame3D
	if crfGame3D <= 0 {
		crfGame3D = 25
	}

	cqReact := cfg.NVENCCQReact
	if cqReact <= 0 {
		cqReact = 40
	}
	cqGame2D := cfg.NVENCCQGame2D
	if cqGame2D <= 0 {
		cqGame2D = 40
	}
	cqGame3D := cfg.NVENCCQGame3D
	if cqGame3D <= 0 {
		cqGame3D = 40
	}

	norm := strings.ToLower(strings.TrimSpace(gameName))
	if _, ok := reactCategories[norm]; ok {
		return Profile{
			Name:    ProfileNameReact,
			SCM:     1,
			CRF:     crfReact,
			NVENCCQ: cqReact,
		}
	}
	if _, ok := game2DCategories[norm]; ok {
		return Profile{
			Name:    ProfileNameGame2D,
			SCM:     2,
			CRF:     crfGame2D,
			NVENCCQ: cqGame2D,
		}
	}
	return Profile{
		Name:    ProfileNameGame3D,
		SCM:     2,
		CRF:     crfGame3D,
		NVENCCQ: cqGame3D,
	}
}

// BuildChunkPlan partitions idx.Segments into ~targetSec work chunks split strictly on
// segment boundaries, splitting cleanly at chapter transitions and #EXT-X-DISCONTINUITY
// markers so no chunk ever straddles two different chapter profiles or a discontinuity.
func BuildChunkPlan(idx *mediautil.SegmentIndex, chapters []db.ArchiveChapter, targetSec int, cfg config.Config) []ChunkPlan {
	if idx == nil || len(idx.Segments) == 0 {
		return nil
	}

	if targetSec <= 0 {
		targetSec = cfg.TranscodeChunkTargetSec
	}
	if targetSec <= 0 {
		targetSec = 90
	}
	targetMS := int64(targetSec) * 1000

	sortedChapters := make([]db.ArchiveChapter, len(chapters))
	copy(sortedChapters, chapters)
	sort.Slice(sortedChapters, func(i, j int) bool {
		return sortedChapters[i].OffsetMS < sortedChapters[j].OffsetMS
	})

	var (
		plans      []ChunkPlan
		curSegs    []mediautil.SegmentEntry
		curDurMS   int64
		curChapIdx = -2
		curProfile Profile
		curDiscont bool
	)

	flush := func() {
		if len(curSegs) == 0 {
			return
		}
		segsCopy := make([]mediautil.SegmentEntry, len(curSegs))
		copy(segsCopy, curSegs)
		plans = append(plans, ChunkPlan{
			Index:               len(plans),
			Segments:            segsCopy,
			StartMS:             segsCopy[0].StartMS,
			EndMS:               segsCopy[len(segsCopy)-1].EndMS(),
			Profile:             curProfile,
			DiscontinuityBefore: curDiscont,
		})
		curSegs = curSegs[:0]
		curDurMS = 0
		curDiscont = false
	}

	for _, seg := range idx.Segments {
		chapIdx, gameName := chapterForOffset(sortedChapters, seg.StartMS)
		prof := SelectProfileForChapter(gameName, cfg)

		if len(curSegs) > 0 {
			mustSplit := seg.Discontinuity ||
				chapIdx != curChapIdx ||
				prof != curProfile ||
				curDurMS >= targetMS
			if mustSplit {
				flush()
			}
		}

		if len(curSegs) == 0 {
			curChapIdx = chapIdx
			curProfile = prof
			curDiscont = seg.Discontinuity
		}

		curSegs = append(curSegs, seg)
		curDurMS += seg.DurationMS
	}

	flush()
	return plans
}

// chapterForOffset returns the index and game_name of the chapter active at offsetMS.
// sortedChapters must be sorted by OffsetMS ascending.
func chapterForOffset(sortedChapters []db.ArchiveChapter, offsetMS int64) (int, string) {
	if len(sortedChapters) == 0 {
		return -1, ""
	}
	// Find first chapter with OffsetMS > offsetMS; the active chapter is the one immediately preceding it.
	pos := sort.Search(len(sortedChapters), func(i int) bool {
		return sortedChapters[i].OffsetMS > offsetMS
	})
	idx := pos - 1
	if idx < 0 {
		return -1, ""
	}
	return idx, sortedChapters[idx].GameName
}
