package transcode

// segmentRun represents a contiguous slice of segments that share an identical
// MPEG-TS stream layout and monotonic timestamps, safe for a single FFmpeg concat.
// NoVideo is true when every segment in the run had a valid parsed PMT but zero
// video PES PTS packets (e.g. Twitch audio-only trailing segment at live stream end).
type segmentRun struct {
	StartIdx int // inclusive index in the input slice
	EndIdx   int // exclusive index in the input slice
	Paths    []string
	NoVideo  bool
}

// filterVideoRuns drops runs marked NoVideo (valid PMT, zero video PES packets)
// and returns the remaining runs plus the count of skipped segments.
func filterVideoRuns(runs []segmentRun) ([]segmentRun, int) {
	if len(runs) == 0 {
		return nil, 0
	}
	valid := make([]segmentRun, 0, len(runs))
	skipped := 0
	for _, r := range runs {
		if r.NoVideo {
			skipped += len(r.Paths)
			continue
		}
		valid = append(valid, r)
	}
	return valid, skipped
}

func isPTSDiscontinuous(prevPTS, curPTS int64, prevDurMS int64) bool {
	delta := curPTS - prevPTS
	if delta < -ptsHalfMod {
		delta += ptsMod
	} else if delta >= ptsHalfMod {
		delta -= ptsMod
	}
	deltaSec := float64(delta) / float64(ptsClockHz)
	if deltaSec < -ptsMaxBackwardSec {
		return true
	}
	expectedSec := 0.0
	if prevDurMS > 0 {
		expectedSec = float64(prevDurMS) / 1000.0
	}
	return deltaSec > expectedSec+ptsMaxForwardPadSec
}

func segmentsPTSDiscontinuous(prev, cur mpegtsSegmentInfo, prevDurMS int64) bool {
	if prev.HasVideoPTS != cur.HasVideoPTS || prev.HasAudioPTS != cur.HasAudioPTS {
		return true
	}
	if prev.HasVideoPTS && isPTSDiscontinuous(prev.FirstVideoPTS, cur.FirstVideoPTS, prevDurMS) {
		return true
	}
	if prev.HasAudioPTS && isPTSDiscontinuous(prev.FirstAudioPTS, cur.FirstAudioPTS, prevDurMS) {
		return true
	}
	return false
}

// groupSegmentsForConcat splits local MPEG-TS paths into contiguous uniform runs
// safe for FFmpeg -f concat. It splits whenever:
//   - a segment has an empty/unparseable signature (isolated into its own 1-segment run)
//   - the PAT/PMT stream layout changes (order, PID, codec, or stream count including 0x15)
//   - video or audio PTS jumps backward > 1s or forward > (prevDur + 30s)
func groupSegmentsForConcat(
	paths []string,
	durationsMS []int64,
	inspectFn func(string) mpegtsSegmentInfo,
) []segmentRun {
	if len(paths) == 0 {
		return nil
	}
	if inspectFn == nil {
		inspectFn = inspectMPEGTSSegment
	}

	var runs []segmentRun
	var curRun *segmentRun
	var prevInfo mpegtsSegmentInfo
	var prevDurMS int64

	flush := func() {
		if curRun != nil {
			runs = append(runs, *curRun)
			curRun = nil
		}
	}

	for i, p := range paths {
		info := inspectFn(p)
		var segDurMS int64
		if i < len(durationsMS) && durationsMS[i] > 0 {
			segDurMS = durationsMS[i]
		}

		// Never silently merge an unparseable segment into a neighboring run.
		if info.Signature == "" {
			flush()
			runs = append(runs, segmentRun{
				StartIdx: i,
				EndIdx:   i + 1,
				Paths:    []string{p},
			})
			prevInfo = mpegtsSegmentInfo{}
			prevDurMS = 0
			continue
		}

		if curRun == nil {
			curRun = &segmentRun{
				StartIdx: i,
				EndIdx:   i + 1,
				Paths:    []string{p},
				NoVideo:  !info.HasVideoPTS,
			}
			prevInfo = info
			prevDurMS = segDurMS
			continue
		}

		if info.Signature != prevInfo.Signature || segmentsPTSDiscontinuous(prevInfo, info, prevDurMS) {
			flush()
			curRun = &segmentRun{
				StartIdx: i,
				EndIdx:   i + 1,
				Paths:    []string{p},
				NoVideo:  !info.HasVideoPTS,
			}
			prevInfo = info
			prevDurMS = segDurMS
			continue
		}

		curRun.EndIdx = i + 1
		curRun.Paths = append(curRun.Paths, p)
		prevInfo = info
		prevDurMS = segDurMS
	}

	flush()
	return runs
}

// groupSegmentsBySignature splits local MPEG-TS paths into contiguous uniform runs
// based on signature alone. Empty signatures are always isolated into single-segment runs.
func groupSegmentsBySignature(paths []string, sigFn func(string) string) [][]string {
	if len(paths) == 0 {
		return nil
	}
	if sigFn == nil {
		sigFn = detectMPEGTSStreamSignature
	}
	runs := groupSegmentsForConcat(paths, nil, func(p string) mpegtsSegmentInfo {
		return mpegtsSegmentInfo{Signature: sigFn(p)}
	})
	out := make([][]string, len(runs))
	for i, r := range runs {
		out[i] = r.Paths
	}
	return out
}
