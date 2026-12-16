package transcode

import (
	"fmt"
	"io"
	"os"
	"strings"
)

const (
	tsPacketSize   = 188
	tsSyncByte     = 0x47
	tsMaxProbeSize = 256 * 1024
)

// detectMPEGTSStreamSignature reads the first PAT and PMT tables from an MPEG-TS file
// in pure Go (no subprocesses) and returns a canonical elementary stream layout string
// (e.g. "0f:0100,1b:0101" for audio-first Twitch TS vs "1b:0100,0f:0101" for video-first).
// Returns "" if no valid PAT/PMT is found within the probe window.
func detectMPEGTSStreamSignature(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()

	buf := make([]byte, tsMaxProbeSize)
	n, err := io.ReadFull(f, buf)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return ""
	}
	buf = buf[:n]
	return parseMPEGTSStreamSignature(buf)
}

func parseMPEGTSStreamSignature(buf []byte) string {
	// Find first valid 188-byte sync offset.
	start := -1
	for i := 0; i+tsPacketSize <= len(buf); i++ {
		if buf[i] == tsSyncByte && (i+tsPacketSize >= len(buf) || buf[i+tsPacketSize] == tsSyncByte) {
			start = i
			break
		}
	}
	if start < 0 {
		return ""
	}

	pmtPID := -1
	for off := start; off+tsPacketSize <= len(buf); off += tsPacketSize {
		pkt := buf[off : off+tsPacketSize]
		if pkt[0] != tsSyncByte {
			continue
		}
		pusi := (pkt[1] & 0x40) != 0
		pid := int(pkt[1]&0x1F)<<8 | int(pkt[2])
		afc := (pkt[3] >> 4) & 0x03
		if afc == 0 || afc == 2 {
			continue // no payload
		}
		pos := 4
		if afc == 3 {
			adaptLen := int(pkt[4])
			pos = 5 + adaptLen
			if pos >= tsPacketSize {
				continue
			}
		}
		if !pusi {
			continue
		}
		pointer := int(pkt[pos])
		pos += 1 + pointer
		if pos+3 >= tsPacketSize {
			continue
		}
		sec := pkt[pos:]

		if pid == 0 && pmtPID < 0 {
			// Program Association Table (table_id == 0x00)
			if sec[0] != 0x00 || len(sec) < 8 {
				continue
			}
			secLen := int(sec[1]&0x0F)<<8 | int(sec[2])
			end := 3 + secLen - 4 // exclude CRC32
			if end > len(sec) {
				end = len(sec)
			}
			for p := 8; p+4 <= end; p += 4 {
				progNum := int(sec[p])<<8 | int(sec[p+1])
				if progNum == 0 {
					continue // NIT PID
				}
				pmtPID = int(sec[p+2]&0x1F)<<8 | int(sec[p+3])
				break
			}
			continue
		}

		if pmtPID > 0 && pid == pmtPID {
			// Program Map Table (table_id == 0x02)
			if sec[0] != 0x02 || len(sec) < 12 {
				continue
			}
			secLen := int(sec[1]&0x0F)<<8 | int(sec[2])
			end := 3 + secLen - 4 // exclude CRC32
			if end > len(sec) {
				end = len(sec)
			}
			progInfoLen := int(sec[10]&0x0F)<<8 | int(sec[11])
			p := 12 + progInfoLen
			var parts []string
			for p+5 <= end {
				streamType := sec[p]
				elemPID := int(sec[p+1]&0x1F)<<8 | int(sec[p+2])
				esInfoLen := int(sec[p+3]&0x0F)<<8 | int(sec[p+4])
				// Track video/audio elementary streams; ignore timed_id3 metadata (0x15).
				if streamType != 0x15 {
					parts = append(parts, fmt.Sprintf("%02x:%04x", streamType, elemPID))
				}
				p += 5 + esInfoLen
			}
			if len(parts) > 0 {
				return strings.Join(parts, ",")
			}
		}
	}
	return ""
}

// groupSegmentsBySignature splits a slice of local MPEG-TS paths into contiguous runs
// sharing an identical PAT/PMT stream layout so ffmpeg -f concat never mixes segments
// whose stream 0/1 PIDs or codec assignments differ.
func groupSegmentsBySignature(paths []string, sigFn func(string) string) [][]string {
	if len(paths) == 0 {
		return nil
	}
	if sigFn == nil {
		sigFn = detectMPEGTSStreamSignature
	}
	var runs [][]string
	var curRun []string
	var curSig string
	for _, p := range paths {
		sig := sigFn(p)
		if len(curRun) == 0 {
			curRun = []string{p}
			curSig = sig
			continue
		}
		if sig != "" && curSig != "" && sig != curSig {
			runs = append(runs, curRun)
			curRun = []string{p}
			curSig = sig
			continue
		}
		if curSig == "" && sig != "" {
			curSig = sig
		}
		curRun = append(curRun, p)
	}
	if len(curRun) > 0 {
		runs = append(runs, curRun)
	}
	return runs
}
