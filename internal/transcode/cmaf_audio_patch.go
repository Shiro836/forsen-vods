package transcode

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

// AACFrame holds a single raw AAC-LC access unit extracted from an MP4/MPEG-TS source.
type AACFrame struct {
	OffsetSamples   int64
	DurationSamples uint32
	Data            []byte
}

// AudioTrackData holds the continuous AAC frame stream extracted from an MP4 file.
type AudioTrackData struct {
	Timescale       uint32
	TotalDuration   int64
	Frames          []AACFrame
}

// InitTrackMeta summarizes the video and audio track IDs and timescales parsed from init.mp4.
type InitTrackMeta struct {
	VideoTrackID   uint32
	VideoTimescale uint32
	AudioTrackID   uint32
	AudioTimescale uint32
	AudioCodec     string
}

type mp4Box struct {
	Type    [4]byte
	Offset  int
	Size    int
	HdrSize int
}

func boxType(s string) [4]byte {
	var b [4]byte
	copy(b[:], s)
	return b
}

func iterMP4Boxes(data []byte, start, end int) ([]mp4Box, error) {
	if start < 0 || end > len(data) || start > end {
		return nil, fmt.Errorf("cmaf: invalid box slice [%d:%d] of %d", start, end, len(data))
	}
	var out []mp4Box
	pos := start
	for pos < end {
		if pos+8 > end {
			return nil, fmt.Errorf("cmaf: truncated box header at offset %d", pos)
		}
		sz32 := binary.BigEndian.Uint32(data[pos : pos+4])
		var bt [4]byte
		copy(bt[:], data[pos+4:pos+8])
		hdr := 8
		var sz int
		switch sz32 {
		case 0:
			sz = end - pos
		case 1:
			if pos+16 > end {
				return nil, fmt.Errorf("cmaf: truncated 64-bit box header %q at %d", string(bt[:]), pos)
			}
			sz64 := binary.BigEndian.Uint64(data[pos+8 : pos+16])
			if sz64 < 16 || sz64 > uint64(end-pos) {
				return nil, fmt.Errorf("cmaf: invalid 64-bit box size %d for %q", sz64, string(bt[:]))
			}
			sz = int(sz64)
			hdr = 16
		default:
			if int(sz32) < 8 || pos+int(sz32) > end {
				return nil, fmt.Errorf("cmaf: invalid box size %d for %q at %d (end=%d)", sz32, string(bt[:]), pos, end)
			}
			sz = int(sz32)
		}
		out = append(out, mp4Box{
			Type:    bt,
			Offset:  pos,
			Size:    sz,
			HdrSize: hdr,
		})
		pos += sz
	}
	return out, nil
}

func findBox(boxes []mp4Box, name string) (mp4Box, bool) {
	want := boxType(name)
	for _, b := range boxes {
		if b.Type == want {
			return b, true
		}
	}
	return mp4Box{}, false
}

// ParseInitMP4 extracts video/audio track IDs, timescales, and audio sample entry codec from init.mp4.
func ParseInitMP4(raw []byte) (*InitTrackMeta, error) {
	top, err := iterMP4Boxes(raw, 0, len(raw))
	if err != nil {
		return nil, fmt.Errorf("parse init.mp4 top boxes: %w", err)
	}
	moov, ok := findBox(top, "moov")
	if !ok {
		return nil, errors.New("cmaf: init.mp4 missing moov box")
	}
	moovChildren, err := iterMP4Boxes(raw, moov.Offset+moov.HdrSize, moov.Offset+moov.Size)
	if err != nil {
		return nil, fmt.Errorf("parse init.mp4 moov children: %w", err)
	}

	var meta InitTrackMeta
	for _, child := range moovChildren {
		if child.Type != boxType("trak") {
			continue
		}
		trakKids, err := iterMP4Boxes(raw, child.Offset+child.HdrSize, child.Offset+child.Size)
		if err != nil {
			return nil, fmt.Errorf("parse init.mp4 trak: %w", err)
		}
		tkhd, ok := findBox(trakKids, "tkhd")
		if !ok {
			continue
		}
		tid, err := parseTKHDTrackID(raw[tkhd.Offset+tkhd.HdrSize : tkhd.Offset+tkhd.Size])
		if err != nil {
			return nil, err
		}
		mdia, ok := findBox(trakKids, "mdia")
		if !ok {
			continue
		}
		mdiaKids, err := iterMP4Boxes(raw, mdia.Offset+mdia.HdrSize, mdia.Offset+mdia.Size)
		if err != nil {
			return nil, err
		}
		mdhd, ok := findBox(mdiaKids, "mdhd")
		if !ok {
			continue
		}
		ts, err := parseMDHDTimescale(raw[mdhd.Offset+mdhd.HdrSize : mdhd.Offset+mdhd.Size])
		if err != nil {
			return nil, err
		}
		hdlr, ok := findBox(mdiaKids, "hdlr")
		if !ok {
			continue
		}
		hdlrBody := raw[hdlr.Offset+hdlr.HdrSize : hdlr.Offset+hdlr.Size]
		if len(hdlrBody) < 12 {
			continue
		}
		handler := string(hdlrBody[8:12])
		switch handler {
		case "vide":
			meta.VideoTrackID = tid
			meta.VideoTimescale = ts
		case "soun":
			meta.AudioTrackID = tid
			meta.AudioTimescale = ts
			if minf, ok := findBox(mdiaKids, "minf"); ok {
				if minfKids, err := iterMP4Boxes(raw, minf.Offset+minf.HdrSize, minf.Offset+minf.Size); err == nil {
					if stbl, ok := findBox(minfKids, "stbl"); ok {
						if stblKids, err := iterMP4Boxes(raw, stbl.Offset+stbl.HdrSize, stbl.Offset+stbl.Size); err == nil {
							if stsd, ok := findBox(stblKids, "stsd"); ok {
								stsdBody := raw[stsd.Offset+stsd.HdrSize : stsd.Offset+stsd.Size]
								if len(stsdBody) >= 16 {
									meta.AudioCodec = string(stsdBody[12:16])
								}
							}
						}
					}
				}
			}
		}
	}

	if meta.VideoTrackID == 0 || meta.AudioTrackID == 0 {
		return nil, fmt.Errorf("cmaf: init.mp4 missing video (%d) or audio (%d) track", meta.VideoTrackID, meta.AudioTrackID)
	}
	if meta.AudioTimescale == 0 {
		return nil, errors.New("cmaf: init.mp4 audio timescale is 0")
	}
	return &meta, nil
}

func parseTKHDTrackID(body []byte) (uint32, error) {
	if len(body) < 16 {
		return 0, errors.New("cmaf: truncated tkhd")
	}
	ver := body[0]
	if ver == 0 {
		return binary.BigEndian.Uint32(body[12:16]), nil
	}
	if len(body) < 24 {
		return 0, errors.New("cmaf: truncated tkhd v1")
	}
	return binary.BigEndian.Uint32(body[20:24]), nil
}

func parseMDHDTimescale(body []byte) (uint32, error) {
	if len(body) < 16 {
		return 0, errors.New("cmaf: truncated mdhd")
	}
	ver := body[0]
	if ver == 0 {
		return binary.BigEndian.Uint32(body[12:16]), nil
	}
	if len(body) < 24 {
		return 0, errors.New("cmaf: truncated mdhd v1")
	}
	return binary.BigEndian.Uint32(body[20:24]), nil
}

// ParseMP4AudioTrack parses all raw AAC frames and sample durations from a standard (non-fragmented)
// audio-only MP4 file produced by `ffmpeg -vn -c:a copy -bsf:a aac_adtstoasc`.
func ParseMP4AudioTrack(raw []byte) (*AudioTrackData, error) {
	top, err := iterMP4Boxes(raw, 0, len(raw))
	if err != nil {
		return nil, fmt.Errorf("parse audio mp4: %w", err)
	}
	moov, ok := findBox(top, "moov")
	if !ok {
		return nil, errors.New("cmaf: audio mp4 missing moov")
	}
	moovKids, err := iterMP4Boxes(raw, moov.Offset+moov.HdrSize, moov.Offset+moov.Size)
	if err != nil {
		return nil, err
	}

	for _, child := range moovKids {
		if child.Type != boxType("trak") {
			continue
		}
		trakKids, err := iterMP4Boxes(raw, child.Offset+child.HdrSize, child.Offset+child.Size)
		if err != nil {
			return nil, err
		}
		mdia, ok := findBox(trakKids, "mdia")
		if !ok {
			continue
		}
		mdiaKids, err := iterMP4Boxes(raw, mdia.Offset+mdia.HdrSize, mdia.Offset+mdia.Size)
		if err != nil {
			return nil, err
		}
		hdlr, ok := findBox(mdiaKids, "hdlr")
		if !ok {
			continue
		}
		hdlrBody := raw[hdlr.Offset+hdlr.HdrSize : hdlr.Offset+hdlr.Size]
		if len(hdlrBody) < 12 || string(hdlrBody[8:12]) != "soun" {
			continue
		}
		mdhd, ok := findBox(mdiaKids, "mdhd")
		if !ok {
			return nil, errors.New("cmaf: audio mp4 missing mdhd")
		}
		ts, err := parseMDHDTimescale(raw[mdhd.Offset+mdhd.HdrSize : mdhd.Offset+mdhd.Size])
		if err != nil {
			return nil, err
		}
		minf, ok := findBox(mdiaKids, "minf")
		if !ok {
			return nil, errors.New("cmaf: audio mp4 missing minf")
		}
		minfKids, err := iterMP4Boxes(raw, minf.Offset+minf.HdrSize, minf.Offset+minf.Size)
		if err != nil {
			return nil, err
		}
		stbl, ok := findBox(minfKids, "stbl")
		if !ok {
			return nil, errors.New("cmaf: audio mp4 missing stbl")
		}
		stblKids, err := iterMP4Boxes(raw, stbl.Offset+stbl.HdrSize, stbl.Offset+stbl.Size)
		if err != nil {
			return nil, err
		}

		// Verify mp4a codec in stsd.
		if stsd, ok := findBox(stblKids, "stsd"); ok {
			stsdBody := raw[stsd.Offset+stsd.HdrSize : stsd.Offset+stsd.Size]
			if len(stsdBody) < 16 || string(stsdBody[12:16]) != "mp4a" {
				return nil, fmt.Errorf("cmaf: expected mp4a audio track, got %q", string(stsdBody[12:min(16, len(stsdBody))]))
			}
		}

		sizes, err := parseSTSZ(raw, stblKids)
		if err != nil {
			return nil, err
		}
		durations, err := parseSTTS(raw, stblKids, len(sizes))
		if err != nil {
			return nil, err
		}
		chunkOffsets, err := parseChunkOffsets(raw, stblKids)
		if err != nil {
			return nil, err
		}
		stscEntries, err := parseSTSC(raw, stblKids)
		if err != nil {
			return nil, err
		}

		frames := make([]AACFrame, 0, len(sizes))
		sampleIdx := 0
		var ptsSamples int64
		for chunkIdx := 0; chunkIdx < len(chunkOffsets) && sampleIdx < len(sizes); chunkIdx++ {
			chunkNum := uint32(chunkIdx + 1)
			spc := samplesPerChunkFor(stscEntries, chunkNum)
			if spc == 0 {
				return nil, fmt.Errorf("cmaf: stsc reports 0 samples for chunk %d", chunkNum)
			}
			fileOff := chunkOffsets[chunkIdx]
			for s := uint32(0); s < spc && sampleIdx < len(sizes); s++ {
				sz := int64(sizes[sampleIdx])
				if fileOff < 0 || fileOff+sz > int64(len(raw)) {
					return nil, fmt.Errorf("cmaf: audio sample %d [%d:%d] out of bounds (%d)", sampleIdx, fileOff, fileOff+sz, len(raw))
				}
				buf := make([]byte, sz)
				copy(buf, raw[fileOff:fileOff+sz])
				dur := durations[sampleIdx]
				frames = append(frames, AACFrame{
					OffsetSamples:   ptsSamples,
					DurationSamples: dur,
					Data:            buf,
				})
				ptsSamples += int64(dur)
				fileOff += sz
				sampleIdx++
			}
		}
		if len(frames) != len(sizes) {
			return nil, fmt.Errorf("cmaf: extracted %d audio frames, stsz declared %d", len(frames), len(sizes))
		}
		return &AudioTrackData{
			Timescale:     ts,
			TotalDuration: ptsSamples,
			Frames:        frames,
		}, nil
	}

	return nil, errors.New("cmaf: audio mp4 contains no soun track")
}

type stscEntry struct {
	firstChunk      uint32
	samplesPerChunk uint32
}

func parseSTSZ(raw []byte, stblKids []mp4Box) ([]uint32, error) {
	b, ok := findBox(stblKids, "stsz")
	if !ok {
		return nil, errors.New("cmaf: missing stsz")
	}
	body := raw[b.Offset+b.HdrSize : b.Offset+b.Size]
	if len(body) < 12 {
		return nil, errors.New("cmaf: truncated stsz")
	}
	constSize := binary.BigEndian.Uint32(body[4:8])
	count := int(binary.BigEndian.Uint32(body[8:12]))
	out := make([]uint32, count)
	if constSize != 0 {
		for i := range out {
			out[i] = constSize
		}
		return out, nil
	}
	if len(body) < 12+count*4 {
		return nil, fmt.Errorf("cmaf: truncated stsz table (need %d, have %d)", 12+count*4, len(body))
	}
	for i := 0; i < count; i++ {
		out[i] = binary.BigEndian.Uint32(body[12+i*4 : 16+i*4])
	}
	return out, nil
}

func parseSTTS(raw []byte, stblKids []mp4Box, sampleCount int) ([]uint32, error) {
	b, ok := findBox(stblKids, "stts")
	if !ok {
		return nil, errors.New("cmaf: missing stts")
	}
	body := raw[b.Offset+b.HdrSize : b.Offset+b.Size]
	if len(body) < 8 {
		return nil, errors.New("cmaf: truncated stts")
	}
	entryCount := int(binary.BigEndian.Uint32(body[4:8]))
	if len(body) < 8+entryCount*8 {
		return nil, errors.New("cmaf: truncated stts entries")
	}
	out := make([]uint32, 0, sampleCount)
	for i := 0; i < entryCount; i++ {
		cnt := int(binary.BigEndian.Uint32(body[8+i*8 : 12+i*8]))
		delta := binary.BigEndian.Uint32(body[12+i*8 : 16+i*8])
		for j := 0; j < cnt; j++ {
			out = append(out, delta)
		}
	}
	if len(out) != sampleCount {
		return nil, fmt.Errorf("cmaf: stts total samples %d != stsz %d", len(out), sampleCount)
	}
	return out, nil
}

func parseChunkOffsets(raw []byte, stblKids []mp4Box) ([]int64, error) {
	if b, ok := findBox(stblKids, "stco"); ok {
		body := raw[b.Offset+b.HdrSize : b.Offset+b.Size]
		if len(body) < 8 {
			return nil, errors.New("cmaf: truncated stco")
		}
		n := int(binary.BigEndian.Uint32(body[4:8]))
		if len(body) < 8+n*4 {
			return nil, errors.New("cmaf: truncated stco entries")
		}
		out := make([]int64, n)
		for i := 0; i < n; i++ {
			out[i] = int64(binary.BigEndian.Uint32(body[8+i*4 : 12+i*4]))
		}
		return out, nil
	}
	if b, ok := findBox(stblKids, "co64"); ok {
		body := raw[b.Offset+b.HdrSize : b.Offset+b.Size]
		if len(body) < 8 {
			return nil, errors.New("cmaf: truncated co64")
		}
		n := int(binary.BigEndian.Uint32(body[4:8]))
		if len(body) < 8+n*8 {
			return nil, errors.New("cmaf: truncated co64 entries")
		}
		out := make([]int64, n)
		for i := 0; i < n; i++ {
			out[i] = int64(binary.BigEndian.Uint64(body[8+i*8 : 16+i*8]))
		}
		return out, nil
	}
	return nil, errors.New("cmaf: missing stco/co64")
}

func parseSTSC(raw []byte, stblKids []mp4Box) ([]stscEntry, error) {
	b, ok := findBox(stblKids, "stsc")
	if !ok {
		return nil, errors.New("cmaf: missing stsc")
	}
	body := raw[b.Offset+b.HdrSize : b.Offset+b.Size]
	if len(body) < 8 {
		return nil, errors.New("cmaf: truncated stsc")
	}
	n := int(binary.BigEndian.Uint32(body[4:8]))
	if len(body) < 8+n*12 {
		return nil, errors.New("cmaf: truncated stsc entries")
	}
	out := make([]stscEntry, n)
	for i := 0; i < n; i++ {
		out[i] = stscEntry{
			firstChunk:      binary.BigEndian.Uint32(body[8+i*12 : 12+i*12]),
			samplesPerChunk: binary.BigEndian.Uint32(body[12+i*12 : 16+i*12]),
		}
	}
	return out, nil
}

func samplesPerChunkFor(entries []stscEntry, chunkNum uint32) uint32 {
	var spc uint32
	for _, e := range entries {
		if e.firstChunk <= chunkNum {
			spc = e.samplesPerChunk
		} else {
			break
		}
	}
	return spc
}

// ParsedCMAFSegment holds the parsed structure of a single AV1+AAC CMAF .m4s segment.
type ParsedCMAFSegment struct {
	StypRaw             []byte
	SidxRaw             [][]byte // original sidx boxes in order
	MfhdRaw             []byte
	VideoTrafRaw        []byte
	VideoTrunDataOffPos int // byte offset of the 4-byte data_offset field inside VideoTrafRaw
	VideoPayload        []byte
	VideoTrackID        uint32
	VideoBaseDecodeTime int64
	VideoDuration       int64
	AudioTrackID        uint32
	AudioBaseDecodeTime int64
	AudioDuration       int64
}

// ParseCMAFSegment parses an existing FFmpeg-packaged CMAF fMP4 segment (styp + sidx + moof + mdat)
// so its audio track can be losslessly replaced while keeping Track 1 (AV1 video) bit-for-bit identical.
func ParseCMAFSegment(raw []byte, videoTrackID, audioTrackID uint32) (*ParsedCMAFSegment, error) {
	if videoTrackID == 0 {
		videoTrackID = 1
	}
	if audioTrackID == 0 {
		audioTrackID = 2
	}

	top, err := iterMP4Boxes(raw, 0, len(raw))
	if err != nil {
		return nil, fmt.Errorf("parse cmaf segment: %w", err)
	}

	var (
		stypBox *mp4Box
		sidxes  []mp4Box
		moofBox *mp4Box
		mdatBox *mp4Box
	)
	for i := range top {
		b := &top[i]
		switch b.Type {
		case boxType("styp"):
			stypBox = b
		case boxType("sidx"):
			sidxes = append(sidxes, *b)
		case boxType("moof"):
			if moofBox != nil {
				return nil, errors.New("cmaf: multi-moof segment not supported")
			}
			moofBox = b
		case boxType("mdat"):
			if mdatBox != nil {
				return nil, errors.New("cmaf: multi-mdat segment not supported")
			}
			mdatBox = b
		}
	}
	if moofBox == nil || mdatBox == nil {
		return nil, errors.New("cmaf: segment missing moof or mdat")
	}

	moofKids, err := iterMP4Boxes(raw, moofBox.Offset+moofBox.HdrSize, moofBox.Offset+moofBox.Size)
	if err != nil {
		return nil, fmt.Errorf("parse moof children: %w", err)
	}
	mfhd, ok := findBox(moofKids, "mfhd")
	if !ok {
		return nil, errors.New("cmaf: moof missing mfhd")
	}

	out := &ParsedCMAFSegment{
		MfhdRaw:      append([]byte(nil), raw[mfhd.Offset:mfhd.Offset+mfhd.Size]...),
		VideoTrackID: videoTrackID,
		AudioTrackID: audioTrackID,
	}
	if stypBox != nil {
		out.StypRaw = append([]byte(nil), raw[stypBox.Offset:stypBox.Offset+stypBox.Size]...)
	}
	for _, sb := range sidxes {
		out.SidxRaw = append(out.SidxRaw, append([]byte(nil), raw[sb.Offset:sb.Offset+sb.Size]...))
	}

	var foundVideo, foundAudio bool
	for _, kid := range moofKids {
		if kid.Type != boxType("traf") {
			continue
		}
		trafBytes := raw[kid.Offset : kid.Offset+kid.Size]
		trafKids, err := iterMP4Boxes(trafBytes, kid.HdrSize, len(trafBytes))
		if err != nil {
			return nil, fmt.Errorf("parse traf children: %w", err)
		}
		tfhdBox, ok := findBox(trafKids, "tfhd")
		if !ok {
			return nil, errors.New("cmaf: traf missing tfhd")
		}
		tid, defDur, defSize, err := parseTFHD(trafBytes[tfhdBox.Offset+tfhdBox.HdrSize : tfhdBox.Offset+tfhdBox.Size])
		if err != nil {
			return nil, err
		}
		tfdtBox, ok := findBox(trafKids, "tfdt")
		if !ok {
			return nil, fmt.Errorf("cmaf: traf track %d missing tfdt", tid)
		}
		baseDecode, err := parseTFDT(trafBytes[tfdtBox.Offset+tfdtBox.HdrSize : tfdtBox.Offset+tfdtBox.Size])
		if err != nil {
			return nil, err
		}
		trunBox, ok := findBox(trafKids, "trun")
		if !ok {
			return nil, fmt.Errorf("cmaf: traf track %d missing trun", tid)
		}
		trunInfo, err := parseTRUN(trafBytes[trunBox.Offset+trunBox.HdrSize:trunBox.Offset+trunBox.Size], defDur, defSize)
		if err != nil {
			return nil, fmt.Errorf("cmaf: parse trun track %d: %w", tid, err)
		}

		switch tid {
		case videoTrackID:
			if !trunInfo.hasDataOffset {
				return nil, errors.New("cmaf: video trun missing data_offset flag")
			}
			absStart := moofBox.Offset + int(trunInfo.dataOffset)
			absEnd := absStart + int(trunInfo.totalBytes)
			mdatDataStart := mdatBox.Offset + mdatBox.HdrSize
			mdatDataEnd := mdatBox.Offset + mdatBox.Size
			if absStart < mdatDataStart || absEnd > mdatDataEnd {
				return nil, fmt.Errorf("cmaf: video payload [%d:%d] outside mdat [%d:%d]", absStart, absEnd, mdatDataStart, mdatDataEnd)
			}
			out.VideoTrafRaw = append([]byte(nil), trafBytes...)
			out.VideoTrunDataOffPos = trunBox.Offset + trunBox.HdrSize + 8
			out.VideoPayload = append([]byte(nil), raw[absStart:absEnd]...)
			out.VideoBaseDecodeTime = baseDecode
			out.VideoDuration = trunInfo.totalDuration
			foundVideo = true

		case audioTrackID:
			out.AudioBaseDecodeTime = baseDecode
			out.AudioDuration = trunInfo.totalDuration
			foundAudio = true
		}
	}

	if !foundVideo {
		return nil, fmt.Errorf("cmaf: segment missing video track %d", videoTrackID)
	}
	if !foundAudio {
		return nil, fmt.Errorf("cmaf: segment missing audio track %d", audioTrackID)
	}
	return out, nil
}

func parseTFHD(body []byte) (trackID, defaultDur, defaultSize uint32, err error) {
	if len(body) < 8 {
		return 0, 0, 0, errors.New("cmaf: truncated tfhd")
	}
	flags := uint32(body[1])<<16 | uint32(body[2])<<8 | uint32(body[3])
	trackID = binary.BigEndian.Uint32(body[4:8])
	pos := 8
	if flags&0x000001 != 0 { // base-data-offset-present
		pos += 8
	}
	if flags&0x000002 != 0 { // sample-description-index-present
		pos += 4
	}
	if flags&0x000008 != 0 { // default-sample-duration-present
		if pos+4 > len(body) {
			return 0, 0, 0, errors.New("cmaf: truncated tfhd default_sample_duration")
		}
		defaultDur = binary.BigEndian.Uint32(body[pos : pos+4])
		pos += 4
	}
	if flags&0x000010 != 0 { // default-sample-size-present
		if pos+4 > len(body) {
			return 0, 0, 0, errors.New("cmaf: truncated tfhd default_sample_size")
		}
		defaultSize = binary.BigEndian.Uint32(body[pos : pos+4])
	}
	return trackID, defaultDur, defaultSize, nil
}

func parseTFDT(body []byte) (int64, error) {
	if len(body) < 8 {
		return 0, errors.New("cmaf: truncated tfdt")
	}
	if body[0] == 1 {
		if len(body) < 12 {
			return 0, errors.New("cmaf: truncated tfdt v1")
		}
		return int64(binary.BigEndian.Uint64(body[4:12])), nil
	}
	return int64(binary.BigEndian.Uint32(body[4:8])), nil
}

type parsedTRUN struct {
	hasDataOffset bool
	dataOffset    int32
	sampleCount   uint32
	totalBytes    int64
	totalDuration int64
}

func parseTRUN(body []byte, defaultDur, defaultSize uint32) (parsedTRUN, error) {
	if len(body) < 8 {
		return parsedTRUN{}, errors.New("cmaf: truncated trun")
	}
	flags := uint32(body[1])<<16 | uint32(body[2])<<8 | uint32(body[3])
	count := binary.BigEndian.Uint32(body[4:8])
	pos := 8
	var out parsedTRUN
	out.sampleCount = count
	if flags&0x000001 != 0 {
		if pos+4 > len(body) {
			return parsedTRUN{}, errors.New("cmaf: truncated trun data_offset")
		}
		out.hasDataOffset = true
		out.dataOffset = int32(binary.BigEndian.Uint32(body[pos : pos+4]))
		pos += 4
	}
	if flags&0x000004 != 0 {
		pos += 4
	}
	hasDur := flags&0x000100 != 0
	hasSize := flags&0x000200 != 0
	hasFlags := flags&0x000400 != 0
	hasCTO := flags&0x000800 != 0

	for i := uint32(0); i < count; i++ {
		dur := defaultDur
		sz := defaultSize
		if hasDur {
			if pos+4 > len(body) {
				return parsedTRUN{}, errors.New("cmaf: truncated trun sample_duration")
			}
			dur = binary.BigEndian.Uint32(body[pos : pos+4])
			pos += 4
		}
		if hasSize {
			if pos+4 > len(body) {
				return parsedTRUN{}, errors.New("cmaf: truncated trun sample_size")
			}
			sz = binary.BigEndian.Uint32(body[pos : pos+4])
			pos += 4
		}
		if hasFlags {
			pos += 4
		}
		if hasCTO {
			pos += 4
		}
		if pos > len(body) {
			return parsedTRUN{}, errors.New("cmaf: truncated trun sample entry")
		}
		out.totalDuration += int64(dur)
		out.totalBytes += int64(sz)
	}
	return out, nil
}

// RebuildCMAFSegmentWithAudio reconstructs a single CMAF .m4s segment keeping Track 1 (AV1 video)
// bit-for-bit intact while replacing Track 2 (AAC audio) with the supplied unmuted AAC frames.
func RebuildCMAFSegmentWithAudio(seg *ParsedCMAFSegment, audioBaseDecodeTime int64, frames []AACFrame) ([]byte, error) {
	if seg == nil {
		return nil, errors.New("cmaf: nil segment")
	}
	if len(frames) == 0 {
		return nil, errors.New("cmaf: cannot rebuild segment with 0 audio frames")
	}
	if audioBaseDecodeTime < 0 {
		return nil, fmt.Errorf("cmaf: negative audio base decode time %d", audioBaseDecodeTime)
	}

	var audioPayloadLen int
	var audioTotalDur int64
	for _, f := range frames {
		audioPayloadLen += len(f.Data)
		audioTotalDur += int64(f.DurationSamples)
	}

	// Build Track 2 (audio) traf box with explicit duration + size per AAC frame.
	// tfhd: 8 header + 4 ver/flags + 4 track_id + 4 def_dur + 4 def_size + 4 def_flags = 28 bytes
	tfhd := make([]byte, 28)
	binary.BigEndian.PutUint32(tfhd[0:4], 28)
	copy(tfhd[4:8], "tfhd")
	// flags = 0x020038: default-base-is-moof | default-sample-duration | default-sample-size | default-sample-flags
	tfhd[9] = 0x02
	tfhd[10] = 0x00
	tfhd[11] = 0x38
	binary.BigEndian.PutUint32(tfhd[12:16], seg.AudioTrackID)
	binary.BigEndian.PutUint32(tfhd[16:20], frames[0].DurationSamples)
	binary.BigEndian.PutUint32(tfhd[20:24], uint32(len(frames[0].Data)))
	binary.BigEndian.PutUint32(tfhd[24:28], 0x02000000)

	// tfdt v1: 8 header + 4 ver/flags + 8 baseMediaDecodeTime = 20 bytes
	tfdt := make([]byte, 20)
	binary.BigEndian.PutUint32(tfdt[0:4], 20)
	copy(tfdt[4:8], "tfdt")
	tfdt[8] = 1
	binary.BigEndian.PutUint64(tfdt[12:20], uint64(audioBaseDecodeTime))

	// trun v0: 8 header + 4 ver/flags + 4 sample_count + 4 data_offset + 8*N (dur, size)
	trunSize := 20 + len(frames)*8
	trun := make([]byte, trunSize)
	binary.BigEndian.PutUint32(trun[0:4], uint32(trunSize))
	copy(trun[4:8], "trun")
	// flags = 0x000301: data-offset-present | sample-duration-present | sample-size-present
	trun[9] = 0x00
	trun[10] = 0x03
	trun[11] = 0x01
	binary.BigEndian.PutUint32(trun[12:16], uint32(len(frames)))

	audioTrafSize := 8 + len(tfhd) + len(tfdt) + len(trun)
	videoTraf := append([]byte(nil), seg.VideoTrafRaw...)

	moofSize := 8 + len(seg.MfhdRaw) + len(videoTraf) + audioTrafSize
	videoDataOffset := int32(moofSize + 8)
	audioDataOffset := int32(moofSize + 8 + len(seg.VideoPayload))

	// Patch data_offset in both video and audio trun boxes.
	if seg.VideoTrunDataOffPos+4 > len(videoTraf) {
		return nil, errors.New("cmaf: invalid video trun data_offset position")
	}
	binary.BigEndian.PutUint32(videoTraf[seg.VideoTrunDataOffPos:seg.VideoTrunDataOffPos+4], uint32(videoDataOffset))
	binary.BigEndian.PutUint32(trun[16:20], uint32(audioDataOffset))

	for i, f := range frames {
		off := 20 + i*8
		binary.BigEndian.PutUint32(trun[off:off+4], f.DurationSamples)
		binary.BigEndian.PutUint32(trun[off+4:off+8], uint32(len(f.Data)))
	}

	mdatSize := 8 + len(seg.VideoPayload) + audioPayloadLen
	moofAndMdatSize := uint32(moofSize + mdatSize)
	if moofAndMdatSize&0x80000000 != 0 {
		return nil, fmt.Errorf("cmaf: segment moof+mdat size %d overflows 31-bit sidx referenced_size", moofAndMdatSize)
	}

	// Update any original sidx boxes (referenced_size, first_offset, and audio ept/subsegment_duration).
	updatedSidx := make([][]byte, len(seg.SidxRaw))
	for i, rawSidx := range seg.SidxRaw {
		cp := append([]byte(nil), rawSidx...)
		var trailingBytes uint64
		for j := i + 1; j < len(seg.SidxRaw); j++ {
			trailingBytes += uint64(len(seg.SidxRaw[j]))
		}
		if err := patchSIDX(cp, seg.AudioTrackID, trailingBytes, moofAndMdatSize, uint64(audioBaseDecodeTime), uint32(audioTotalDur)); err != nil {
			return nil, fmt.Errorf("cmaf: patch sidx[%d]: %w", i, err)
		}
		updatedSidx[i] = cp
	}

	var totalSize int
	totalSize += len(seg.StypRaw)
	for _, sb := range updatedSidx {
		totalSize += len(sb)
	}
	totalSize += moofSize + mdatSize

	out := bytes.NewBuffer(make([]byte, 0, totalSize))
	out.Write(seg.StypRaw)
	for _, sb := range updatedSidx {
		out.Write(sb)
	}

	// Write moof
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(moofSize))
	copy(hdr[4:8], "moof")
	out.Write(hdr[:])
	out.Write(seg.MfhdRaw)
	out.Write(videoTraf)

	// Write audio traf
	binary.BigEndian.PutUint32(hdr[0:4], uint32(audioTrafSize))
	copy(hdr[4:8], "traf")
	out.Write(hdr[:])
	out.Write(tfhd)
	out.Write(tfdt)
	out.Write(trun)

	// Write mdat
	binary.BigEndian.PutUint32(hdr[0:4], uint32(mdatSize))
	copy(hdr[4:8], "mdat")
	out.Write(hdr[:])
	out.Write(seg.VideoPayload)
	for _, f := range frames {
		out.Write(f.Data)
	}

	return out.Bytes(), nil
}

func patchSIDX(sidx []byte, audioTrackID uint32, firstOffset uint64, referencedSize uint32, audioEPT uint64, audioSubDur uint32) error {
	if len(sidx) < 32 {
		return errors.New("truncated sidx")
	}
	ver := sidx[8]
	refID := binary.BigEndian.Uint32(sidx[12:16])
	var refPos int
	if ver == 0 {
		if len(sidx) < 44 {
			return errors.New("truncated sidx v0")
		}
		if refID == audioTrackID {
			binary.BigEndian.PutUint32(sidx[20:24], uint32(audioEPT))
		}
		binary.BigEndian.PutUint32(sidx[24:28], uint32(firstOffset))
		refPos = 32
	} else {
		if len(sidx) < 52 {
			return errors.New("truncated sidx v1")
		}
		if refID == audioTrackID {
			binary.BigEndian.PutUint64(sidx[20:28], audioEPT)
		}
		binary.BigEndian.PutUint64(sidx[28:36], firstOffset)
		refPos = 40
	}
	refCount := binary.BigEndian.Uint16(sidx[refPos-2 : refPos])
	if refCount != 1 || refPos+12 > len(sidx) {
		return fmt.Errorf("unexpected sidx reference_count=%d", refCount)
	}
	// Preserve high bit (reference_type) and replace lower 31 bits (referenced_size).
	oldTypeAndSize := binary.BigEndian.Uint32(sidx[refPos : refPos+4])
	binary.BigEndian.PutUint32(sidx[refPos:refPos+4], (oldTypeAndSize&0x80000000)|(referencedSize&0x7fffffff))
	if refID == audioTrackID {
		binary.BigEndian.PutUint32(sidx[refPos+4:refPos+8], audioSubDur)
	}
	return nil
}

// SliceAudioFramesForSegments partitions continuous unmuted AAC frames across a contiguous slice
// of parsed CMAF segments [segs[0]..segs[K-1]], starting at srcStartSample in audio.Frames.
// If nextSegAudioTFDT > 0, it defines the exact audio timestamp where the segment immediately
// following segs[K-1] begins; otherwise segs[K-1].AudioBaseDecodeTime + segs[K-1].AudioDuration is used.
func SliceAudioFramesForSegments(
	segs []*ParsedCMAFSegment,
	nextSegAudioTFDT int64,
	audio *AudioTrackData,
	srcStartSample int64,
) (newTFDTs []int64, perSegFrames [][]AACFrame, err error) {
	if len(segs) == 0 {
		return nil, nil, errors.New("cmaf: no segments to patch")
	}
	if audio == nil || len(audio.Frames) == 0 {
		return nil, nil, errors.New("cmaf: empty audio track data")
	}

	winAudioStart := segs[0].AudioBaseDecodeTime
	winAudioEnd := nextSegAudioTFDT
	if winAudioEnd <= winAudioStart {
		last := segs[len(segs)-1]
		winAudioEnd = last.AudioBaseDecodeTime + last.AudioDuration
	}

	// Find the first frame whose start offset is closest to srcStartSample.
	fIdx := 0
	bestDist := int64(math.MaxInt64)
	for i, f := range audio.Frames {
		d := f.OffsetSamples - srcStartSample
		if d < 0 {
			d = -d
		}
		if d < bestDist {
			bestDist = d
			fIdx = i
		} else if f.OffsetSamples > srcStartSample {
			break
		}
	}
	if bestDist > 48000 { // >1s off means source audio doesn't cover the window start!
		return nil, nil, fmt.Errorf("cmaf: source audio does not cover start sample %d (nearest frame at %d)", srcStartSample, audio.Frames[fIdx].OffsetSamples)
	}

	newTFDTs = make([]int64, len(segs))
	perSegFrames = make([][]AACFrame, len(segs))
	cursorTFDT := winAudioStart

	for i := range segs {
		var segEndOffset int64
		if i+1 < len(segs) {
			segEndOffset = segs[i+1].AudioBaseDecodeTime - winAudioStart
		} else {
			segEndOffset = winAudioEnd - winAudioStart
		}
		targetSrcEnd := srcStartSample + segEndOffset

		newTFDTs[i] = cursorTFDT
		var batch []AACFrame
		for fIdx < len(audio.Frames) {
			f := audio.Frames[fIdx]
			mid := f.OffsetSamples + int64(f.DurationSamples)/2
			if mid >= targetSrcEnd && len(batch) > 0 {
				break
			}
			batch = append(batch, f)
			cursorTFDT += int64(f.DurationSamples)
			fIdx++
			if mid >= targetSrcEnd {
				break
			}
		}
		if len(batch) == 0 {
			return nil, nil, fmt.Errorf("cmaf: source audio ran dry at segment %d/%d (targetSrcEnd=%d, totalDur=%d)", i, len(segs), targetSrcEnd, audio.TotalDuration)
		}
		perSegFrames[i] = batch
	}

	return newTFDTs, perSegFrames, nil
}

// ExtractMPEGTSToAudioMP4 losslessly extracts the AAC-LC audio stream from an ordered list of
// local MPEG-TS files into a single standard MP4 file using stream copy + aac_adtstoasc.
func ExtractMPEGTSToAudioMP4(ctx context.Context, ffmpegBin string, tsPaths []string, outMP4 string) error {
	if len(tsPaths) == 0 {
		return errors.New("cmaf: no ts paths provided")
	}
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}
	workDir := filepath.Dir(outMP4)

	// Split by PAT/PMT stream layout & PTS monotonicity to avoid FFmpeg concat demuxer glitches.
	runs := groupSegmentsForConcat(tsPaths, nil, inspectMPEGTSSegment)
	if len(runs) == 1 {
		return extractSingleTSRunAudio(ctx, ffmpegBin, runs[0].Paths, workDir, "audio_list.txt", outMP4)
	}

	partMP4s := make([]string, 0, len(runs))
	for i, run := range runs {
		partOut := filepath.Join(workDir, fmt.Sprintf("audio_part_%03d.mp4", i))
		if err := extractSingleTSRunAudio(ctx, ffmpegBin, run.Paths, workDir, fmt.Sprintf("audio_list_%03d.txt", i), partOut); err != nil {
			return fmt.Errorf("extract audio run %d/%d: %w", i+1, len(runs), err)
		}
		partMP4s = append(partMP4s, partOut)
	}
	concatPath := filepath.Join(workDir, "audio_parts_concat.txt")
	if err := mediautil.WriteConcatList(concatPath, partMP4s); err != nil {
		return err
	}
	return mediautil.RunFFmpeg(ctx, ffmpegBin, []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "concat", "-safe", "0", "-i", concatPath,
		"-vn", "-c:a", "copy", "-movflags", "+faststart", outMP4,
	})
}

func extractSingleTSRunAudio(ctx context.Context, ffmpegBin string, paths []string, workDir, listName, outMP4 string) error {
	args := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y"}
	if len(paths) == 1 {
		args = append(args, "-i", paths[0])
	} else {
		listPath := filepath.Join(workDir, listName)
		if err := mediautil.WriteConcatList(listPath, paths); err != nil {
			return err
		}
		args = append(args, "-f", "concat", "-safe", "0", "-i", listPath)
	}
	args = append(args,
		"-map", "0:a:0",
		"-vn",
		"-c:a", "copy",
		"-bsf:a", "aac_adtstoasc",
		"-movflags", "+faststart",
		outMP4,
	)
	return mediautil.RunFFmpeg(ctx, ffmpegBin, args)
}

// DecodeMonoPCM decodes a media file's audio track to raw float32 mono PCM at sampleRate Hz.
func DecodeMonoPCM(ctx context.Context, ffmpegBin, mediaPath string, sampleRate int) ([]float32, error) {
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}
	if sampleRate <= 0 {
		sampleRate = 8000
	}
	cmd := exec.CommandContext(ctx, ffmpegBin,
		"-nostdin", "-hide_banner", "-loglevel", "error",
		"-i", mediaPath,
		"-vn", "-ac", "1", "-ar", strconv.Itoa(sampleRate),
		"-f", "f32le", "pipe:1",
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("decode mono pcm %q: %w (%s)", mediaPath, err, strings.TrimSpace(stderr.String()))
	}
	raw := stdout.Bytes()
	n := len(raw) / 4
	samples := make([]float32, n)
	for i := 0; i < n; i++ {
		samples[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[i*4 : i*4+4]))
	}
	return samples, nil
}

// CrossCorrelatePCM finds the lag in haystack where needle best aligns using normalized
// cross-correlation (coarse stride 8 followed by exact 1-sample refinement).
// Returns (correlation [-1..1], bestLagSamples, ok). Returns ok=false if needle is near-silent.
func CrossCorrelatePCM(needle, haystack []float32, minLag, maxLag int) (corr float64, bestLag int, ok bool) {
	n := len(needle)
	if n == 0 || len(haystack) < n {
		return 0, 0, false
	}
	var energyA float64
	for _, x := range needle {
		v := float64(x)
		energyA += v * v
	}
	rmsA := math.Sqrt(energyA / float64(n))
	if rmsA < 1e-4 {
		// Needle is effectively silent; cannot reliably cross-correlate.
		return 0, 0, false
	}
	normA := math.Sqrt(energyA)

	if minLag < 0 {
		minLag = 0
	}
	limit := len(haystack) - n
	if maxLag < 0 || maxLag > limit {
		maxLag = limit
	}
	if minLag > maxLag {
		return 0, 0, false
	}

	evalLag := func(lag int) float64 {
		var dot, energyB float64
		for i := 0; i < n; i++ {
			a := float64(needle[i])
			b := float64(haystack[lag+i])
			dot += a * b
			energyB += b * b
		}
		if energyB < 1e-12 {
			return 0
		}
		return dot / (normA * math.Sqrt(energyB))
	}

	bestCorr := -2.0
	best := minLag
	for lag := minLag; lag <= maxLag; lag += 2 {
		c := evalLag(lag)
		if c > bestCorr {
			bestCorr = c
			best = lag
		}
	}
	// Refine +/- 4 samples around coarse peak.
	refMin := max(minLag, best-4)
	refMax := min(maxLag, best+4)
	for lag := refMin; lag <= refMax; lag++ {
		c := evalLag(lag)
		if c > bestCorr {
			bestCorr = c
			best = lag
		}
	}
	return bestCorr, best, true
}

var (
	reMeanVol = regexp.MustCompile(`mean_volume:\s*([-\d.]+)\s*dB`)
	reMaxVol  = regexp.MustCompile(`max_volume:\s*([-\d.]+)\s*dB`)
	rePSNRAvg = regexp.MustCompile(`average:([-\d.]+|inf)`)
)

// MeasureAudioVolumeDB measures mean_volume and max_volume (dBFS) via FFmpeg's volumedetect filter.
func MeasureAudioVolumeDB(ctx context.Context, ffmpegBin, mediaPath string) (meanDB, maxDB float64, err error) {
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}
	cmd := exec.CommandContext(ctx, ffmpegBin,
		"-nostdin", "-hide_banner",
		"-i", mediaPath,
		"-af", "volumedetect",
		"-f", "null", "-",
	)
	out, runErr := cmd.CombinedOutput()
	text := string(out)
	if runErr != nil {
		return 0, 0, fmt.Errorf("volumedetect %q: %w (%s)", mediaPath, runErr, strings.TrimSpace(text))
	}
	mMean := reMeanVol.FindStringSubmatch(text)
	mMax := reMaxVol.FindStringSubmatch(text)
	if len(mMean) != 2 || len(mMax) != 2 {
		return 0, 0, fmt.Errorf("volumedetect %q: missing volume stats in output", mediaPath)
	}
	meanDB, err = strconv.ParseFloat(mMean[1], 64)
	if err != nil {
		return 0, 0, err
	}
	maxDB, err = strconv.ParseFloat(mMax[1], 64)
	if err != nil {
		return 0, 0, err
	}
	return meanDB, maxDB, nil
}

// MeasureFirstFramePSNR compares frame 0 of mediaA and mediaB via FFmpeg PSNR filter.
func MeasureFirstFramePSNR(ctx context.Context, ffmpegBin, mediaA, mediaB string) (float64, error) {
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}
	cmd := exec.CommandContext(ctx, ffmpegBin,
		"-nostdin", "-hide_banner",
		"-i", mediaA,
		"-i", mediaB,
		"-frames:v", "1",
		"-lavfi", "[0:v]select=eq(n\\,0)[a];[1:v]select=eq(n\\,0)[b];[a][b]psnr",
		"-f", "null", "-",
	)
	out, runErr := cmd.CombinedOutput()
	text := string(out)
	if runErr != nil {
		return 0, fmt.Errorf("psnr %q vs %q: %w (%s)", mediaA, mediaB, runErr, strings.TrimSpace(text))
	}
	m := rePSNRAvg.FindStringSubmatch(text)
	if len(m) != 2 {
		return 0, fmt.Errorf("psnr %q vs %q: average PSNR not found in output", mediaA, mediaB)
	}
	if strings.EqualFold(m[1], "inf") {
		return 100.0, nil
	}
	return strconv.ParseFloat(m[1], 64)
}

// VerifyCombinedCMAFDecodes concatenates init.mp4 + ordered .m4s paths and runs a full
// FFmpeg null decode pass (audio + video) with -loglevel error to prove zero decode/container errors.
func VerifyCombinedCMAFDecodes(ctx context.Context, ffmpegBin, workDir, initPath string, segPaths []string) error {
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}
	combinedPath := filepath.Join(workDir, "verify_combined.mp4")
	defer func() { _ = os.Remove(combinedPath) }()

	sources := make([]string, 0, 1+len(segPaths))
	sources = append(sources, initPath)
	sources = append(sources, segPaths...)
	if err := mediautil.ConcatFilesBinary(combinedPath, sources...); err != nil {
		return fmt.Errorf("assemble combined verify mp4: %w", err)
	}
	cmd := exec.CommandContext(ctx, ffmpegBin,
		"-nostdin", "-hide_banner", "-v", "error", "-xerror",
		"-i", combinedPath,
		"-f", "null", "-",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("ffmpeg decode verify failed: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	if trimmed := strings.TrimSpace(string(out)); trimmed != "" {
		return fmt.Errorf("ffmpeg decode verify reported errors: %s", trimmed)
	}
	return nil
}
