package transcode

import (
	"fmt"
	"os"
	"strings"
)

const (
	tsPacketSize        = 188
	tsSyncByte          = 0x47
	tsProbeChunkSize    = 64 * 1024
	tsMaxProbeSize      = 1024 * 1024
	tsMaxSectionBytes   = 4096
	ptsClockHz          = 90000
	ptsMod              = int64(1) << 33
	ptsHalfMod          = int64(1) << 32
	ptsMaxBackwardSec   = 1.0
	ptsMaxForwardPadSec = 30.0
)

// mpegtsSegmentInfo captures the PAT/PMT elementary stream layout and initial
// video/audio PES PTS timestamps extracted in pure Go from an MPEG-TS segment.
type mpegtsSegmentInfo struct {
	Signature     string
	HasVideoPTS   bool
	FirstVideoPTS int64
	HasAudioPTS   bool
	FirstAudioPTS int64
}

// psiAssembler reassembles single- or multi-packet MPEG-TS PSI sections (PAT/PMT)
// across 188-byte TS packets while honoring pointer_field and section_length.
type psiAssembler struct {
	buf      []byte
	expected int
	active   bool
}

// push feeds a TS packet payload belonging to this PSI PID and returns any
// completed section(s). A single packet with pusi=1 and pointer_field>0 can
// complete an in-progress section and also begin (or complete) a new section.
func (a *psiAssembler) push(pusi bool, payload []byte) [][]byte {
	if len(payload) == 0 {
		return nil
	}
	var completed [][]byte
	if pusi {
		pointer := int(payload[0])
		tailEnd := 1 + pointer
		if tailEnd > len(payload) {
			a.reset()
			return nil
		}
		if a.active && pointer > 0 {
			a.buf = append(a.buf, payload[1:tailEnd]...)
			if sec := a.tryComplete(); sec != nil {
				completed = append(completed, sec)
			}
		}
		a.reset()
		if tailEnd < len(payload) && payload[tailEnd] != 0xFF {
			a.active = true
			a.buf = append(a.buf, payload[tailEnd:]...)
			if sec := a.tryComplete(); sec != nil {
				completed = append(completed, sec)
			}
		}
		return completed
	}

	if !a.active {
		return nil
	}
	a.buf = append(a.buf, payload...)
	if sec := a.tryComplete(); sec != nil {
		completed = append(completed, sec)
	}
	return completed
}

func (a *psiAssembler) tryComplete() []byte {
	if !a.active || len(a.buf) < 3 {
		return nil
	}
	if a.expected == 0 {
		secLen := int(a.buf[1]&0x0F)<<8 | int(a.buf[2])
		total := 3 + secLen
		if secLen < 5 || total > tsMaxSectionBytes {
			a.reset()
			return nil
		}
		a.expected = total
	}
	if len(a.buf) < a.expected {
		return nil
	}
	sec := make([]byte, a.expected)
	copy(sec, a.buf[:a.expected])
	a.reset()
	return sec
}

func (a *psiAssembler) reset() {
	a.buf = a.buf[:0]
	a.expected = 0
	a.active = false
}

type tsInspector struct {
	patAsm        psiAssembler
	pmtAsm        psiAssembler
	pmtPID        int
	signature     string
	videoPID      int
	audioPID      int
	firstPTSByPID map[int]int64
}

func newTSInspector() *tsInspector {
	return &tsInspector{
		pmtPID:        -1,
		videoPID:      -1,
		audioPID:      -1,
		firstPTSByPID: make(map[int]int64, 4),
	}
}

func (ins *tsInspector) done() bool {
	if ins.signature == "" {
		return false
	}
	if ins.videoPID >= 0 {
		if _, ok := ins.firstPTSByPID[ins.videoPID]; !ok {
			return false
		}
	}
	if ins.audioPID >= 0 {
		if _, ok := ins.firstPTSByPID[ins.audioPID]; !ok {
			return false
		}
	}
	return true
}

func (ins *tsInspector) result() mpegtsSegmentInfo {
	info := mpegtsSegmentInfo{
		Signature: ins.signature,
	}
	if ins.videoPID >= 0 {
		if pts, ok := ins.firstPTSByPID[ins.videoPID]; ok {
			info.HasVideoPTS = true
			info.FirstVideoPTS = pts
		}
	}
	if ins.audioPID >= 0 {
		if pts, ok := ins.firstPTSByPID[ins.audioPID]; ok {
			info.HasAudioPTS = true
			info.FirstAudioPTS = pts
		}
	}
	return info
}

func (ins *tsInspector) feedPacket(pkt []byte) {
	if len(pkt) < tsPacketSize || pkt[0] != tsSyncByte {
		return
	}
	if (pkt[1] & 0x80) != 0 {
		return // transport_error_indicator
	}
	if ((pkt[3] >> 6) & 0x03) != 0 {
		return // scrambled payload
	}
	pusi := (pkt[1] & 0x40) != 0
	pid := int(pkt[1]&0x1F)<<8 | int(pkt[2])
	afc := (pkt[3] >> 4) & 0x03
	if afc == 0 || afc == 2 {
		return // no payload
	}
	pos := 4
	if afc == 3 {
		adaptLen := int(pkt[4])
		pos = 5 + adaptLen
		if pos >= tsPacketSize {
			return
		}
	}
	payload := pkt[pos:tsPacketSize]

	if pid == 0 && ins.pmtPID < 0 {
		for _, sec := range ins.patAsm.push(pusi, payload) {
			if pmt := parsePATSection(sec); pmt > 0 {
				ins.pmtPID = pmt
				break
			}
		}
		return
	}

	if ins.pmtPID > 0 && pid == ins.pmtPID && ins.signature == "" {
		for _, sec := range ins.pmtAsm.push(pusi, payload) {
			if sig, vPID, aPID := parsePMTSection(sec); sig != "" {
				ins.signature = sig
				ins.videoPID = vPID
				ins.audioPID = aPID
				break
			}
		}
		return
	}

	// Capture the first PES PTS for any non-PAT/PMT PID so we still have it
	// even if a PES packet appeared before a multi-packet PMT finished reassembling.
	if pusi && pid != 0 && pid != ins.pmtPID {
		if _, seen := ins.firstPTSByPID[pid]; !seen {
			if pts, ok := parsePESFirstPTS(payload); ok {
				ins.firstPTSByPID[pid] = pts
			}
		}
	}
}

func parsePATSection(sec []byte) int {
	if len(sec) < 12 || sec[0] != 0x00 {
		return -1
	}
	end := len(sec) - 4 // exclude CRC32
	for p := 8; p+4 <= end; p += 4 {
		progNum := int(sec[p])<<8 | int(sec[p+1])
		if progNum == 0 {
			continue // NIT PID
		}
		return int(sec[p+2]&0x1F)<<8 | int(sec[p+3])
	}
	return -1
}

// parsePMTSection parses a complete PMT section (table_id == 0x02) and returns
// the canonical layout signature including ALL elementary streams (including
// 0x15 timed_id3/data streams, since ffmpeg -f concat matches streams by
// positional index and rejects stream-count mismatches) plus the first video
// and audio PIDs.
func parsePMTSection(sec []byte) (sig string, videoPID int, audioPID int) {
	videoPID = -1
	audioPID = -1
	if len(sec) < 16 || sec[0] != 0x02 {
		return "", -1, -1
	}
	end := len(sec) - 4 // exclude CRC32
	progInfoLen := int(sec[10]&0x0F)<<8 | int(sec[11])
	p := 12 + progInfoLen
	if p > end {
		return "", -1, -1
	}

	var parts []string
	for p+5 <= end {
		streamType := sec[p]
		elemPID := int(sec[p+1]&0x1F)<<8 | int(sec[p+2])
		esInfoLen := int(sec[p+3]&0x0F)<<8 | int(sec[p+4])
		if p+5+esInfoLen > end {
			break
		}
		parts = append(parts, fmt.Sprintf("%02x:%04x", streamType, elemPID))
		if videoPID < 0 && isMPEGTSVideoStreamType(streamType) {
			videoPID = elemPID
		}
		if audioPID < 0 && isMPEGTSAudioStreamType(streamType) {
			audioPID = elemPID
		}
		p += 5 + esInfoLen
	}
	if len(parts) == 0 {
		return "", -1, -1
	}
	return strings.Join(parts, ","), videoPID, audioPID
}

func isMPEGTSVideoStreamType(st byte) bool {
	switch st {
	case 0x01, 0x02, 0x10, 0x1B, 0x24:
		return true
	default:
		return false
	}
}

func isMPEGTSAudioStreamType(st byte) bool {
	switch st {
	case 0x03, 0x04, 0x0F, 0x11, 0x81, 0x87:
		return true
	default:
		return false
	}
}

// parsePESFirstPTS extracts the 33-bit 90 kHz PTS from the start of a PES packet.
func parsePESFirstPTS(payload []byte) (int64, bool) {
	if len(payload) < 14 {
		return 0, false
	}
	if payload[0] != 0x00 || payload[1] != 0x00 || payload[2] != 0x01 {
		return 0, false
	}
	switch payload[3] {
	case 0xBC, 0xBE, 0xBF, 0xF0, 0xF1, 0xF2, 0xF8, 0xFF:
		return 0, false
	}
	if (payload[6] & 0xC0) != 0x80 {
		return 0, false // not MPEG-2 PES optional header
	}
	ptsDTSFlags := (payload[7] >> 6) & 0x03
	if ptsDTSFlags != 2 && ptsDTSFlags != 3 {
		return 0, false
	}
	if payload[8] < 5 {
		return 0, false
	}
	prefix := payload[9] >> 4
	if prefix != 2 && prefix != 3 {
		return 0, false
	}
	if (payload[9]&0x01) != 1 || (payload[11]&0x01) != 1 || (payload[13]&0x01) != 1 {
		return 0, false
	}
	pts := (int64(payload[9]&0x0E) << 29) |
		(int64(payload[10]) << 22) |
		(int64(payload[11]&0xFE) << 14) |
		(int64(payload[12]) << 7) |
		(int64(payload[13]) >> 1)
	return pts, true
}

func findTSSyncOffset(buf []byte) int {
	for i := 0; i+tsPacketSize <= len(buf); i++ {
		if buf[i] != tsSyncByte {
			continue
		}
		if i+tsPacketSize < len(buf) && buf[i+tsPacketSize] != tsSyncByte {
			continue
		}
		if i+2*tsPacketSize < len(buf) && buf[i+2*tsPacketSize] != tsSyncByte {
			continue
		}
		return i
	}
	return -1
}

// inspectMPEGTSSegment reads up to tsMaxProbeSize (1 MiB) from path in pure Go,
// stopping early as soon as PAT, complete PMT, and first video/audio PTS are found.
func inspectMPEGTSSegment(path string) mpegtsSegmentInfo {
	f, err := os.Open(path)
	if err != nil {
		return mpegtsSegmentInfo{}
	}
	defer f.Close()

	ins := newTSInspector()
	chunk := make([]byte, tsProbeChunkSize)
	var rem []byte
	synced := false
	totalRead := 0

	for totalRead < tsMaxProbeSize {
		toRead := min(len(chunk), tsMaxProbeSize-totalRead)
		n, readErr := f.Read(chunk[:toRead])
		if n > 0 {
			totalRead += n
			var data []byte
			if len(rem) > 0 {
				data = append(rem, chunk[:n]...)
			} else {
				data = chunk[:n]
			}

			off := 0
			if !synced {
				syncPos := findTSSyncOffset(data)
				if syncPos < 0 {
					if len(data) > tsPacketSize*2 {
						rem = append(rem[:0], data[len(data)-tsPacketSize*2:]...)
					} else {
						rem = append(rem[:0], data...)
					}
					if readErr != nil {
						break
					}
					continue
				}
				off = syncPos
				synced = true
			}

			for off+tsPacketSize <= len(data) {
				if data[off] != tsSyncByte {
					nextSync := findTSSyncOffset(data[off:])
					if nextSync < 0 {
						off = len(data)
						break
					}
					off += nextSync
					if off+tsPacketSize > len(data) {
						break
					}
				}
				ins.feedPacket(data[off : off+tsPacketSize])
				if ins.done() {
					return ins.result()
				}
				off += tsPacketSize
			}
			rem = append(rem[:0], data[off:]...)
		}
		if readErr != nil {
			break
		}
	}
	return ins.result()
}

func parseMPEGTSInfo(buf []byte) mpegtsSegmentInfo {
	start := findTSSyncOffset(buf)
	if start < 0 {
		return mpegtsSegmentInfo{}
	}
	ins := newTSInspector()
	for off := start; off+tsPacketSize <= len(buf); off += tsPacketSize {
		if buf[off] != tsSyncByte {
			nextSync := findTSSyncOffset(buf[off:])
			if nextSync < 0 {
				break
			}
			off += nextSync
			if off+tsPacketSize > len(buf) {
				break
			}
		}
		ins.feedPacket(buf[off : off+tsPacketSize])
		if ins.done() {
			break
		}
	}
	return ins.result()
}

// detectMPEGTSStreamSignature reads the PAT and complete PMT tables from an MPEG-TS
// file in pure Go and returns a canonical elementary stream layout string including
// all elementary streams (e.g. "0f:0100,1b:0101,15:0102"). Returns "" if invalid.
func detectMPEGTSStreamSignature(path string) string {
	return inspectMPEGTSSegment(path).Signature
}

func parseMPEGTSStreamSignature(buf []byte) string {
	return parseMPEGTSInfo(buf).Signature
}

// ParseMPEGTSFirstPTSSec scans raw MPEG-TS bytes (finding 0x47 sync automatically)
// and returns the first valid audio/video PES PTS in seconds (90 kHz clock).
// Unlike parseMPEGTSInfo, it does not require a PAT/PMT inside the slice so it works
// reliably on small mid-GOP HTTP Range probes of monolithic .ts files.
func ParseMPEGTSFirstPTSSec(buf []byte) (float64, bool) {
	if info := parseMPEGTSInfo(buf); info.HasAudioPTS {
		return float64(info.FirstAudioPTS) / float64(ptsClockHz), true
	} else if info.HasVideoPTS {
		return float64(info.FirstVideoPTS) / float64(ptsClockHz), true
	}

	start := findTSSyncOffset(buf)
	if start < 0 {
		return 0, false
	}
	for off := start; off+tsPacketSize <= len(buf); off += tsPacketSize {
		if buf[off] != tsSyncByte {
			nextSync := findTSSyncOffset(buf[off:])
			if nextSync < 0 {
				break
			}
			off += nextSync
			if off+tsPacketSize > len(buf) {
				break
			}
		}
		pkt := buf[off : off+tsPacketSize]
		if pkt[1]&0x80 != 0 { // transport_error_indicator
			continue
		}
		if pkt[1]&0x40 == 0 { // PUSI must be 1 for PES start
			continue
		}
		pid := uint16(pkt[1]&0x1F)<<8 | uint16(pkt[2])
		if pid == 0 || pid == 0x1FFF {
			continue
		}
		afc := (pkt[3] >> 4) & 0x03
		if afc == 0 || afc == 2 { // no payload
			continue
		}
		pos := 4
		if afc == 3 {
			afLen := int(pkt[4])
			pos = 5 + afLen
			if pos >= tsPacketSize {
				continue
			}
		}
		payload := pkt[pos:]
		// Check PES packet_start_code_prefix (0x000001) + audio/video stream_id (0xC0..0xEF).
		if len(payload) < 14 || payload[0] != 0x00 || payload[1] != 0x00 || payload[2] != 0x01 {
			continue
		}
		streamID := payload[3]
		if streamID < 0xC0 || streamID > 0xEF {
			continue
		}
		if pts, ok := parsePESFirstPTS(payload); ok {
			return float64(pts) / float64(ptsClockHz), true
		}
	}
	return 0, false
}
