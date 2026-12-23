package mediautil

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func encodeSyncsafe32(n int) [4]byte {
	return [4]byte{
		byte((n >> 21) & 0x7F),
		byte((n >> 14) & 0x7F),
		byte((n >> 7) & 0x7F),
		byte(n & 0x7F),
	}
}

func makeID3v24Frame(id string, payload []byte) []byte {
	var out bytes.Buffer
	out.WriteString(id)
	sz := encodeSyncsafe32(len(payload))
	out.Write(sz[:])
	out.Write([]byte{0, 0}) // flags
	out.Write(payload)
	return out.Bytes()
}

func makeID3v24Tag(frames ...[]byte) []byte {
	var body bytes.Buffer
	for _, f := range frames {
		body.Write(f)
	}
	var hdr bytes.Buffer
	hdr.Write([]byte{'I', 'D', '3', 4, 0, 0})
	sz := encodeSyncsafe32(body.Len())
	hdr.Write(sz[:])
	hdr.Write(body.Bytes())
	return hdr.Bytes()
}

func encodeMPEGTSPTS(pts int64) [5]byte {
	return [5]byte{
		byte(0x21 | ((pts >> 29) & 0x0E)),
		byte((pts >> 22) & 0xFF),
		byte(0x01 | ((pts >> 14) & 0xFE)),
		byte((pts >> 7) & 0xFF),
		byte(0x01 | ((pts << 1) & 0xFE)),
	}
}

func wrapPESInTSPackets(pid uint16, streamID byte, pts90k int64, payload []byte) []byte {
	var pes bytes.Buffer
	pes.Write([]byte{0x00, 0x00, 0x01, streamID})
	pes.Write([]byte{0x00, 0x00}) // unspecified length
	pes.Write([]byte{0x80, 0x80, 0x05})
	ptsBytes := encodeMPEGTSPTS(pts90k)
	pes.Write(ptsBytes[:])
	pes.Write(payload)

	raw := pes.Bytes()
	var ts bytes.Buffer
	first := true
	cc := byte(0)
	for len(raw) > 0 {
		pkt := make([]byte, mpegTSPacketSize)
		pkt[0] = mpegTSSyncByte
		pkt[1] = byte((pid >> 8) & 0x1F)
		if first {
			pkt[1] |= 0x40 // PUSI
			first = false
		}
		pkt[2] = byte(pid & 0xFF)
		chunkLen := min(len(raw), mpegTSPacketSize-4)
		if chunkLen < mpegTSPacketSize-4 {
			// Stuff with adaptation field so payload aligns cleanly.
			pad := (mpegTSPacketSize - 4) - chunkLen
			pkt[3] = 0x30 | (cc & 0x0F)
			pkt[4] = byte(pad - 1)
			if pad > 1 {
				pkt[5] = 0x00
				for i := 6; i < 4+pad; i++ {
					pkt[i] = 0xFF
				}
			}
			copy(pkt[4+pad:], raw[:chunkLen])
		} else {
			pkt[3] = 0x10 | (cc & 0x0F)
			copy(pkt[4:], raw[:chunkLen])
		}
		cc++
		raw = raw[chunkLen:]
		ts.Write(pkt)
	}
	return ts.Bytes()
}

func TestParseTwitchID3TagsMultiPacketAndAdMerge(t *testing.T) {
	// Simulate Twitch pre-roll ad segment (PTS = 62.0s) followed by real stream segment (PTS = 76.3s),
	// with a multi-packet segmentmetadata frame spanning >184 bytes.
	longMeta := `{"cmd":"ld_lat_data","broadc_r":0,"ingest_r":1775829719000,"padding":"` + string(bytes.Repeat([]byte("x"), 220)) + `"}`
	adMetaTag := makeID3v24Tag(
		makeID3v24Frame("TDEN", append([]byte{0x03}, []byte("2024-05-24T16:53:03\x00")...)),
		makeID3v24Frame("TXXX", append([]byte{0x03}, []byte("segmentmetadata\x00"+longMeta+"\x00")...)),
	)
	adContentTag := makeID3v24Tag(
		makeID3v24Frame("TXXX", append([]byte{0x03}, []byte("content\x00ad\x00")...)),
	)
	realTag := makeID3v24Tag(
		makeID3v24Frame("TDEN", append([]byte{0x03}, []byte("2026-04-10T14:01:59\x00")...)),
		makeID3v24Frame("TOFN", append([]byte{0x03}, []byte("index-0000000007.ts\x00")...)),
		makeID3v24Frame("TXXX", append([]byte{0x03}, []byte("segmentmetadata\x00"+longMeta+"\x00")...)),
	)

	var stream bytes.Buffer
	// First video packet at PTS 62.0s (5580000 ticks)
	stream.Write(wrapPESInTSPackets(0x101, 0xE0, 62*90000, []byte{0x00, 0x00, 0x00, 0x01, 0x09}))
	// Ad ID3 tags at PTS 62.0s
	stream.Write(wrapPESInTSPackets(0x102, 0xBD, 62*90000, adMetaTag))
	stream.Write(wrapPESInTSPackets(0x102, 0xBD, 62*90000, adContentTag))
	// Real stream ID3 tag at PTS 76.3s (14.3s after start)
	stream.Write(wrapPESInTSPackets(0x102, 0xBD, 76*90000+27000, realTag))

	tmpPath := filepath.Join(t.TempDir(), "sample.ts")
	if err := os.WriteFile(tmpPath, stream.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	tl, err := ScanFileTwitchID3Timeline(tmpPath)
	if err != nil {
		t.Fatalf("ScanFileTwitchID3Timeline failed: %v", err)
	}
	if !tl.HasFirstMediaPTS || tl.FirstMediaPTS90k != 62*90000 {
		t.Fatalf("first media PTS = (%v, %d), want (true, %d)", tl.HasFirstMediaPTS, tl.FirstMediaPTS90k, 62*90000)
	}
	if len(tl.Tags) != 2 {
		t.Fatalf("got %d merged tags, want 2: %+v", len(tl.Tags), tl.Tags)
	}
	if !tl.Tags[0].IsAd || tl.Tags[0].Content != "ad" {
		t.Errorf("tag[0] should be merged ad tag, got %+v", tl.Tags[0])
	}
	if tl.Tags[1].IsAd || tl.Tags[1].TOFN != "index-0000000007.ts" {
		t.Errorf("tag[1] unexpected: %+v", tl.Tags[1])
	}
	if tl.Tags[1].SegmentMetadata != longMeta {
		t.Errorf("multi-packet segmentmetadata mismatch: len=%d want=%d", len(tl.Tags[1].SegmentMetadata), len(longMeta))
	}

	startUTC, preRollMS, ok := tl.AuthoritativeStartTime()
	if !ok {
		t.Fatal("AuthoritativeStartTime returned ok=false")
	}
	if preRollMS != 14300 {
		t.Errorf("preRollMS = %d, want 14300", preRollMS)
	}
	wantStart := time.Date(2026, 4, 10, 14, 1, 44, 700_000_000, time.UTC)
	if !startUTC.Equal(wantStart) {
		t.Errorf("startUTC = %s, want %s", startUTC.Format(time.RFC3339Nano), wantStart.Format(time.RFC3339Nano))
	}

	// Verify ExtractFirstTwitchID3 on a single real segment.
	segBytes := wrapPESInTSPackets(0x102, 0xBD, 100*90000, realTag)
	tag, ok := ExtractFirstTwitchID3(segBytes)
	if !ok {
		t.Fatal("ExtractFirstTwitchID3 returned ok=false")
	}
	wantTDEN := time.Date(2026, 4, 10, 14, 1, 59, 0, time.UTC)
	if !tag.WallTime().Equal(wantTDEN) || tag.TOFN != "index-0000000007.ts" {
		t.Errorf("ExtractFirstTwitchID3 = %+v, want TDEN=%s", tag, wantTDEN)
	}
}
