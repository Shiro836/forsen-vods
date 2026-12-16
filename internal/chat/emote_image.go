package chat

import (
	"bytes"
	"encoding/binary"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"mime"
	"net/http"
	"strings"
)

func normalizeURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "//") {
		return "https:" + raw
	}
	return raw
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func detectImageTypeAndExt(headerCT string, data []byte, defaultExt string) (contentType, ext string) {
	ct := ""
	if headerCT != "" {
		if parsed, _, err := mime.ParseMediaType(headerCT); err == nil {
			ct = strings.ToLower(parsed)
		}
	}
	if ct == "" || ct == "application/octet-stream" {
		ct = strings.ToLower(http.DetectContentType(data))
	}
	// http.DetectContentType does not recognize AVIF; check ISO BMFF ftyp box.
	if ct == "application/octet-stream" && len(data) >= 12 && string(data[4:8]) == "ftyp" {
		brand := string(data[8:12])
		if brand == "avif" || brand == "avis" {
			ct = "image/avif"
		}
	}

	switch ct {
	case "image/webp":
		return "image/webp", "webp"
	case "image/png":
		return "image/png", "png"
	case "image/gif":
		return "image/gif", "gif"
	case "image/avif":
		return "image/avif", "avif"
	case "image/jpeg", "image/jpg":
		return "image/jpeg", "jpg"
	}

	ext = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(defaultExt), "."))
	switch ext {
	case "webp":
		return "image/webp", "webp"
	case "gif":
		return "image/gif", "gif"
	case "avif":
		return "image/avif", "avif"
	case "jpg", "jpeg":
		return "image/jpeg", "jpg"
	default:
		return "image/png", "png"
	}
}

func detectImageDimensions(data []byte, contentType string) (int, int) {
	if contentType == "image/webp" {
		return parseWebPDimensions(data)
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return 0, 0
	}
	return cfg.Width, cfg.Height
}

// parseWebPDimensions extracts width & height from VP8, VP8L, or VP8X WebP headers.
func parseWebPDimensions(data []byte) (int, int) {
	if len(data) < 30 || string(data[0:4]) != "RIFF" || string(data[8:12]) != "WEBP" {
		return 0, 0
	}
	chunk := string(data[12:16])
	switch chunk {
	case "VP8X":
		// Canvas width/height are stored as 24-bit little-endian minus 1 at offsets 24..29.
		w := (int(data[24]) | int(data[25])<<8 | int(data[26])<<16) + 1
		h := (int(data[27]) | int(data[28])<<8 | int(data[29])<<16) + 1
		return w, h
	case "VP8 ":
		if len(data) < 30 || data[23] != 0x9d || data[24] != 0x01 || data[25] != 0x2a {
			return 0, 0
		}
		w := int(binary.LittleEndian.Uint16(data[26:28]) & 0x3fff)
		h := int(binary.LittleEndian.Uint16(data[28:30]) & 0x3fff)
		return w, h
	case "VP8L":
		if len(data) < 25 || data[20] != 0x2f {
			return 0, 0
		}
		b := binary.LittleEndian.Uint32(data[21:25])
		w := int(b&0x3fff) + 1
		h := int((b>>14)&0x3fff) + 1
		return w, h
	default:
		return 0, 0
	}
}
