package mediautil

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

const (
	mpegTSPacketSize       = 188
	mpegTSSyncByte         = 0x47
	mpegTSPTSClockHz       = 90000
	mpegTSPTSMod           = int64(1) << 33
	mpegTSPTSHalfMod       = int64(1) << 32
	mpegTSID3MaxBytes      = 64 * 1024
	mpegTSID3PTSMergeTicks = 9000 // 100ms in 90kHz ticks (merges co-located TDEN + content=ad tags)
)

// TwitchID3Tag holds parsed fields from Twitch's in-band MPEG-TS timed_id3 (ID3v2.4)
// metadata packets embedded on PID 0x102 (private_stream_1, stream_id 0xBD).
type TwitchID3Tag struct {
	PTS90k          int64     // 33-bit 90 kHz PES PTS of the ID3 packet (valid when HasPTS is true)
	HasPTS          bool      // true when PES header carried a PTS
	TDEN            time.Time // UTC encoding timestamp from ID3 TDEN frame
	TDTG            time.Time // UTC tagging timestamp from ID3 TDTG frame
	TOFN            string    // Original source segment filename (e.g. "index-0000000000.ts")
	Content         string    // TXXX "content" value (e.g. "ad" on Twitch ad slates)
	IsAd            bool      // true when marked as a Twitch ad slate
	SegmentMetadata string    // TXXX "segmentmetadata" JSON payload when present
}

// WallTime returns the authoritative UTC timestamp carried by the ID3 tag (TDEN, falling back to TDTG).
func (t TwitchID3Tag) WallTime() time.Time {
	if !t.TDEN.IsZero() {
		return t.TDEN.UTC()
	}
	if !t.TDTG.IsZero() {
		return t.TDTG.UTC()
	}
	return time.Time{}
}

// MPEGTSID3Timeline holds the authoritative stream-wide in-band ID3 timeline extracted
// from a monolithic MPEG-TS file.
type MPEGTSID3Timeline struct {
	FirstMediaPTS90k int64
	HasFirstMediaPTS bool
	Tags             []TwitchID3Tag
}

// AuthoritativeStartTime returns the exact UTC timestamp corresponding to media offset 0
// of the MPEG-TS file, derived from the first non-ad ID3 TDEN/TDTG minus its relative PTS
// offset from the start of the file (correctly accounting for any leading pre-roll ad slate).
// It also returns the pre-roll ad offset in milliseconds before real broadcast content begins.
func (tl *MPEGTSID3Timeline) AuthoritativeStartTime() (startUTC time.Time, preRollMS int64, ok bool) {
	if tl == nil {
		return time.Time{}, 0, false
	}
	for _, tag := range tl.Tags {
		if tag.IsAd {
			continue
		}
		wt := tag.WallTime()
		if wt.IsZero() {
			continue
		}
		if tl.HasFirstMediaPTS && tag.HasPTS {
			deltaMS := PTSDeltaMS(tl.FirstMediaPTS90k, tag.PTS90k)
			if deltaMS > 0 && deltaMS < 10*60*1000 {
				return wt.Add(-time.Duration(deltaMS) * time.Millisecond), deltaMS, true
			}
		}
		return wt, 0, true
	}
	return time.Time{}, 0, false
}

// WallTimeAtMediaOffsetMS returns the nearest authoritative non-ad UTC timestamp at mediaOffsetMS
// relative to FirstMediaPTS90k (interpolating within <=15s of the closest tag).
func (tl *MPEGTSID3Timeline) WallTimeAtMediaOffsetMS(mediaOffsetMS int64) (time.Time, bool) {
	if tl == nil || !tl.HasFirstMediaPTS || len(tl.Tags) == 0 {
		return time.Time{}, false
	}

	var bestTag TwitchID3Tag
	var bestAbsDiffMS int64 = -1
	var bestTagMediaMS int64
	for _, tag := range tl.Tags {
		if tag.IsAd || !tag.HasPTS || tag.WallTime().IsZero() {
			continue
		}
		tagMediaMS := PTSDeltaMS(tl.FirstMediaPTS90k, tag.PTS90k)
		if tagMediaMS < 0 {
			continue
		}
		diff := mediaOffsetMS - tagMediaMS
		absDiff := diff
		if absDiff < 0 {
			absDiff = -absDiff
		}
		if bestAbsDiffMS < 0 || absDiff < bestAbsDiffMS {
			bestAbsDiffMS = absDiff
			bestTag = tag
			bestTagMediaMS = tagMediaMS
		}
	}
	if bestAbsDiffMS < 0 || bestAbsDiffMS > 15_000 {
		return time.Time{}, false
	}
	return bestTag.WallTime().Add(time.Duration(mediaOffsetMS-bestTagMediaMS) * time.Millisecond), true
}

// PTSDeltaMS computes signed (cur - base) in milliseconds handling 33-bit 90 kHz PTS wraparound.
func PTSDeltaMS(basePTS90k, curPTS90k int64) int64 {
	delta := curPTS90k - basePTS90k
	if delta < -mpegTSPTSHalfMod {
		delta += mpegTSPTSMod
	} else if delta >= mpegTSPTSHalfMod {
		delta -= mpegTSPTSMod
	}
	return (delta * 1000) / mpegTSPTSClockHz
}

// ExtractFirstTwitchID3 inspects the leading packets of a single MPEG-TS segment and
// returns its first merged TwitchID3Tag (if present).
func ExtractFirstTwitchID3(data []byte) (TwitchID3Tag, bool) {
	// Twitch embeds timed_id3 immediately after PAT/PMT at the start of each segment.
	// Inspect up to 64 KiB so multi-packet ID3 + adjacent content=ad tags are always captured.
	limit := len(data)
	if limit > 64*1024 {
		limit = 64 * 1024
	}
	tags := ParseTwitchID3Tags(data[:limit])
	if len(tags) == 0 {
		return TwitchID3Tag{}, false
	}
	return tags[0], true
}

// ParseTwitchID3Tags demuxes 188-byte MPEG-TS packets from data, reassembles multi-packet
// private_stream_1 (0xBD) PES packets carrying ID3v2.4/v2.3 metadata, and merges tags that
// share the same PES PTS (e.g. a TDEN tag followed immediately by a TXXX content=ad tag).
func ParseTwitchID3Tags(data []byte) []TwitchID3Tag {
	scanner := newTSID3Scanner()
	scanner.feed(data)
	scanner.flushAll()
	return scanner.tags
}

// ScanFileTwitchID3Timeline streams a local MPEG-TS file and extracts its first media PES PTS
// along with all embedded Twitch ID3v2.4 tags in chronological order.
func ScanFileTwitchID3Timeline(path string) (*MPEGTSID3Timeline, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("mediautil: open mpegts for id3 scan %q: %w", path, err)
	}
	defer f.Close()

	scanner := newTSID3Scanner()
	buf := make([]byte, 1024*1024) // 1 MiB aligned read buffer
	var leftover []byte
	for {
		n, readErr := f.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			if len(leftover) > 0 {
				combined := make([]byte, len(leftover)+n)
				copy(combined, leftover)
				copy(combined[len(leftover):], chunk)
				chunk = combined
				leftover = nil
			}
			rem := scanner.feed(chunk)
			if len(rem) > 0 {
				leftover = append(leftover[:0], rem...)
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, fmt.Errorf("mediautil: read mpegts for id3 scan %q: %w", path, readErr)
		}
	}
	scanner.flushAll()

	return &MPEGTSID3Timeline{
		FirstMediaPTS90k: scanner.firstMediaPTS,
		HasFirstMediaPTS: scanner.hasFirstMediaPTS,
		Tags:             scanner.tags,
	}, nil
}

type pendingID3PES struct {
	pts90k   int64
	hasPTS   bool
	expected int
	buf      []byte
}

type tsID3Scanner struct {
	synced           bool
	firstMediaPTS    int64
	hasFirstMediaPTS bool
	pending          map[uint16]*pendingID3PES
	tags             []TwitchID3Tag
}

func newTSID3Scanner() *tsID3Scanner {
	return &tsID3Scanner{
		pending: make(map[uint16]*pendingID3PES),
	}
}

// feed processes complete 188-byte MPEG-TS packets from data and returns any trailing partial packet.
func (s *tsID3Scanner) feed(data []byte) []byte {
	off := 0
	if !s.synced {
		syncOff := findTSSyncOffset(data)
		if syncOff < 0 {
			if len(data) > mpegTSPacketSize {
				return data[len(data)-mpegTSPacketSize:]
			}
			return data
		}
		off = syncOff
		s.synced = true
	}

	for off+mpegTSPacketSize <= len(data) {
		if data[off] != mpegTSSyncByte {
			// Re-sync if a corrupt byte appeared.
			rel := findTSSyncOffset(data[off:])
			if rel < 0 {
				s.synced = false
				return nil
			}
			off += rel
			if off+mpegTSPacketSize > len(data) {
				break
			}
		}
		s.processPacket(data[off : off+mpegTSPacketSize])
		off += mpegTSPacketSize
	}
	if off < len(data) {
		return data[off:]
	}
	return nil
}

func findTSSyncOffset(data []byte) int {
	for i := 0; i < len(data); i++ {
		if data[i] != mpegTSSyncByte {
			continue
		}
		if i+mpegTSPacketSize < len(data) && data[i+mpegTSPacketSize] != mpegTSSyncByte {
			continue
		}
		if i+2*mpegTSPacketSize < len(data) && data[i+2*mpegTSPacketSize] != mpegTSSyncByte {
			continue
		}
		return i
	}
	return -1
}

func (s *tsID3Scanner) processPacket(pkt []byte) {
	pusi := (pkt[1] & 0x40) != 0
	pid := (uint16(pkt[1]&0x1F) << 8) | uint16(pkt[2])
	if pid == 0x1FFF {
		return
	}
	afc := (pkt[3] >> 4) & 0x03
	if afc == 0 || afc == 2 {
		return // no payload
	}
	payOff := 4
	if afc == 3 {
		adLen := int(pkt[4])
		payOff = 5 + adLen
		if payOff >= mpegTSPacketSize {
			return
		}
	}
	payload := pkt[payOff:mpegTSPacketSize]
	if len(payload) == 0 {
		return
	}

	if pusi {
		if pend, ok := s.pending[pid]; ok {
			s.emitPending(pend)
			delete(s.pending, pid)
		}
		// Check for PES start code: 0x00 0x00 0x01 <stream_id>
		if len(payload) < 9 || payload[0] != 0x00 || payload[1] != 0x00 || payload[2] != 0x01 {
			return
		}
		streamID := payload[3]
		flags2 := payload[7]
		pesHdrLen := int(payload[8])
		dataStart := 9 + pesHdrLen
		if dataStart > len(payload) {
			return
		}

		var pts90k int64
		hasPTS := false
		if (flags2&0x80) != 0 && pesHdrLen >= 5 && 14 <= len(payload) {
			pts90k = decodeMPEGTSPTS(payload[9:14])
			hasPTS = true
		}

		// Capture first audio/video PES PTS as the file's media clock origin.
		if !s.hasFirstMediaPTS && hasPTS && ((streamID >= 0xC0 && streamID <= 0xDF) || (streamID >= 0xE0 && streamID <= 0xEF)) {
			s.firstMediaPTS = pts90k
			s.hasFirstMediaPTS = true
		}

		// Timed ID3 metadata travels in private_stream_1 (0xBD).
		if streamID != 0xBD {
			return
		}
		pesBody := payload[dataStart:]
		if len(pesBody) < 10 || pesBody[0] != 'I' || pesBody[1] != 'D' || pesBody[2] != '3' {
			return
		}
		ver := pesBody[3]
		if ver != 3 && ver != 4 {
			return
		}
		tagBodySize := decodeSyncsafe32(pesBody[6:10])
		if tagBodySize <= 0 || tagBodySize > mpegTSID3MaxBytes {
			return
		}
		expected := 10 + tagBodySize
		pend := &pendingID3PES{
			pts90k:   pts90k,
			hasPTS:   hasPTS,
			expected: expected,
			buf:      make([]byte, 0, expected),
		}
		pend.buf = append(pend.buf, pesBody...)
		if len(pend.buf) >= pend.expected {
			s.emitPending(pend)
			return
		}
		s.pending[pid] = pend
		return
	}

	if pend, ok := s.pending[pid]; ok {
		need := pend.expected - len(pend.buf)
		if need <= 0 {
			s.emitPending(pend)
			delete(s.pending, pid)
			return
		}
		if len(payload) > need {
			pend.buf = append(pend.buf, payload[:need]...)
		} else {
			pend.buf = append(pend.buf, payload...)
		}
		if len(pend.buf) >= pend.expected {
			s.emitPending(pend)
			delete(s.pending, pid)
		}
	}
}

func (s *tsID3Scanner) flushAll() {
	for pid, pend := range s.pending {
		s.emitPending(pend)
		delete(s.pending, pid)
	}
}

func (s *tsID3Scanner) emitPending(pend *pendingID3PES) {
	if pend == nil || len(pend.buf) < 10 {
		return
	}
	tag, ok := parseID3v2Tag(pend.buf)
	if !ok {
		return
	}
	tag.PTS90k = pend.pts90k
	tag.HasPTS = pend.hasPTS

	// Merge tags emitted at the exact same PES PTS (Twitch emits a TDEN/segmentmetadata
	// ID3 packet followed immediately by a TXXX content=ad ID3 packet at the same PTS).
	if n := len(s.tags); n > 0 {
		prev := &s.tags[n-1]
		if prev.HasPTS && tag.HasPTS && absInt64(PTSDeltaMS(prev.PTS90k, tag.PTS90k)) <= (mpegTSID3PTSMergeTicks*1000)/mpegTSPTSClockHz {
			mergeTwitchID3Tag(prev, tag)
			return
		}
	}
	s.tags = append(s.tags, tag)
}

func mergeTwitchID3Tag(dst *TwitchID3Tag, src TwitchID3Tag) {
	if dst.TDEN.IsZero() && !src.TDEN.IsZero() {
		dst.TDEN = src.TDEN
	}
	if dst.TDTG.IsZero() && !src.TDTG.IsZero() {
		dst.TDTG = src.TDTG
	}
	if dst.TOFN == "" && src.TOFN != "" {
		dst.TOFN = src.TOFN
	}
	if src.Content != "" {
		dst.Content = src.Content
	}
	if src.IsAd {
		dst.IsAd = true
	}
	if dst.SegmentMetadata == "" && src.SegmentMetadata != "" {
		dst.SegmentMetadata = src.SegmentMetadata
	}
}

func parseID3v2Tag(raw []byte) (TwitchID3Tag, bool) {
	if len(raw) < 10 || raw[0] != 'I' || raw[1] != 'D' || raw[2] != '3' {
		return TwitchID3Tag{}, false
	}
	ver := raw[3]
	if ver != 3 && ver != 4 {
		return TwitchID3Tag{}, false
	}
	tagSize := decodeSyncsafe32(raw[6:10])
	if tagSize <= 0 {
		return TwitchID3Tag{}, false
	}
	end := 10 + tagSize
	if end > len(raw) {
		end = len(raw)
	}
	body := raw[10:end]

	var tag TwitchID3Tag
	foundAny := false
	pos := 0
	for pos+10 <= len(body) {
		if body[pos] == 0 {
			break // padding
		}
		fid := string(body[pos : pos+4])
		var fsz int
		if ver == 4 {
			fsz = decodeSyncsafe32(body[pos+4 : pos+8])
		} else {
			fsz = int(uint32(body[pos+4])<<24 | uint32(body[pos+5])<<16 | uint32(body[pos+6])<<8 | uint32(body[pos+7]))
		}
		if fsz <= 0 || pos+10+fsz > len(body) {
			break
		}
		fval := body[pos+10 : pos+10+fsz]
		pos += 10 + fsz

		switch fid {
		case "TDEN":
			if ts, ok := parseID3UTCTimestamp(decodeID3TextFrame(fval)); ok {
				tag.TDEN = ts
				foundAny = true
			}
		case "TDTG":
			if ts, ok := parseID3UTCTimestamp(decodeID3TextFrame(fval)); ok {
				tag.TDTG = ts
				foundAny = true
			}
		case "TOFN":
			if s := strings.TrimSpace(decodeID3TextFrame(fval)); s != "" {
				tag.TOFN = s
				foundAny = true
			}
		case "TXXX":
			desc, val, ok := decodeID3TXXXFrame(fval)
			if !ok {
				continue
			}
			switch strings.ToLower(strings.TrimSpace(desc)) {
			case "content":
				tag.Content = strings.TrimSpace(val)
				if strings.EqualFold(tag.Content, "ad") {
					tag.IsAd = true
				}
				foundAny = true
			case "segmentmetadata":
				tag.SegmentMetadata = strings.TrimSpace(val)
				foundAny = true
			}
		}
	}
	return tag, foundAny
}

func decodeID3TextFrame(raw []byte) string {
	if len(raw) <= 1 {
		return ""
	}
	// Byte 0 is text encoding (0x00 Latin-1, 0x03 UTF-8).
	return string(bytes.TrimRight(raw[1:], "\x00"))
}

func decodeID3TXXXFrame(raw []byte) (desc, val string, ok bool) {
	if len(raw) <= 1 {
		return "", "", false
	}
	body := raw[1:]
	idx := bytes.IndexByte(body, 0)
	if idx < 0 {
		return "", "", false
	}
	desc = string(body[:idx])
	val = string(bytes.TrimRight(body[idx+1:], "\x00"))
	return desc, val, true
}

func parseID3UTCTimestamp(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

func decodeSyncsafe32(b []byte) int {
	if len(b) < 4 {
		return 0
	}
	return int(b[0]&0x7F)<<21 | int(b[1]&0x7F)<<14 | int(b[2]&0x7F)<<7 | int(b[3]&0x7F)
}

func decodeMPEGTSPTS(b []byte) int64 {
	return (int64(b[0]&0x0E) << 29) |
		(int64(b[1]) << 22) |
		(int64(b[2]&0xFE) << 14) |
		(int64(b[3]) << 7) |
		(int64(b[4]) >> 1)
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}
