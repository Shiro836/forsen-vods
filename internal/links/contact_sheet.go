package links

import (
	"bytes"
	"fmt"
	"image"
	"image/png"
)

const (
	stripBytesPerPixel  = 3 // raw 8-bit RGB24
	contactSheetGutterW = 40
	contactSheetRowSepH = 4
	contactSheetMaxRows = 8
	digitBitmapW        = 5
	digitBitmapH        = 7
	digitBitmapScale    = 3 // 5x7 scaled 3x -> 15x21px
)

// 5x7 bitmap glyphs for digits 0..9 (each row holds 5 bits, MSB on the left).
var digitBitmap5x7 = [10][digitBitmapH]uint8{
	// 0
	{
		0b01110,
		0b10001,
		0b10011,
		0b10101,
		0b11001,
		0b10001,
		0b01110,
	},
	// 1
	{
		0b00100,
		0b01100,
		0b00100,
		0b00100,
		0b00100,
		0b00100,
		0b01110,
	},
	// 2
	{
		0b01110,
		0b10001,
		0b00001,
		0b00110,
		0b01000,
		0b10000,
		0b11111,
	},
	// 3
	{
		0b01110,
		0b10001,
		0b00001,
		0b00110,
		0b00001,
		0b10001,
		0b01110,
	},
	// 4
	{
		0b00010,
		0b00110,
		0b01010,
		0b10010,
		0b11111,
		0b00010,
		0b00010,
	},
	// 5
	{
		0b11111,
		0b10000,
		0b11110,
		0b00001,
		0b00001,
		0b10001,
		0b01110,
	},
	// 6
	{
		0b00110,
		0b01000,
		0b10000,
		0b11110,
		0b10001,
		0b10001,
		0b01110,
	},
	// 7
	{
		0b11111,
		0b00001,
		0b00010,
		0b00100,
		0b01000,
		0b01000,
		0b01000,
	},
	// 8
	{
		0b01110,
		0b10001,
		0b10001,
		0b01110,
		0b10001,
		0b10001,
		0b01110,
	},
	// 9
	{
		0b01110,
		0b10001,
		0b10001,
		0b01111,
		0b00001,
		0b00010,
		0b01100,
	},
}

// composeContactSheetPNG stacks 1..8 raw 1x RGB24 browser top-chrome strips vertically into
// a single in-memory PNG of dimensions (stripW + 40) x (len(strips) * (stripH + 4)).
//
// Each row has a 40px black left gutter bearing a crisp bright-yellow (#FFD400) 15x21px
// bitmap index digit (0..7), followed by the strip's exact unmodified 1x RGB24 pixels,
// separated vertically by 4px solid black bars.
func composeContactSheetPNG(strips [][]byte, stripW, stripH int) ([]byte, error) {
	if len(strips) == 0 || len(strips) > contactSheetMaxRows {
		return nil, fmt.Errorf("links: contact sheet requires 1..%d strips, got %d", contactSheetMaxRows, len(strips))
	}
	if stripW <= 0 || stripH <= 0 {
		return nil, fmt.Errorf("links: invalid strip dimensions %dx%d", stripW, stripH)
	}

	wantBytes := stripW * stripH * stripBytesPerPixel
	for i, s := range strips {
		if len(s) != wantBytes {
			return nil, fmt.Errorf("links: strip[%d] length %d != expected %d (%dx%d rgb24)", i, len(s), wantBytes, stripW, stripH)
		}
	}

	rowStrideY := stripH + contactSheetRowSepH
	sheetW := stripW + contactSheetGutterW
	sheetH := len(strips) * rowStrideY

	img := image.NewRGBA(image.Rect(0, 0, sheetW, sheetH))
	// Initialize opaque black background (R=0, G=0, B=0, A=255) for gutter and row separators.
	for i := 3; i < len(img.Pix); i += 4 {
		img.Pix[i] = 0xff
	}

	const (
		digitW = digitBitmapW * digitBitmapScale
		digitH = digitBitmapH * digitBitmapScale
		// Bright yellow #FFD400 on solid black for unmistakable row indexing.
		labelR uint8 = 0xff
		labelG uint8 = 0xd4
		labelB uint8 = 0x00
	)
	digitX0 := (contactSheetGutterW - digitW) / 2

	for rowIdx, strip := range strips {
		rowTop := rowIdx * rowStrideY

		// Draw 3x-scaled 5x7 yellow digit centered in the left gutter.
		digitY0 := rowTop + (stripH-digitH)/2
		if digitY0 < rowTop {
			digitY0 = rowTop
		}
		drawBitmapDigit(img, rowIdx, digitX0, digitY0, labelR, labelG, labelB)

		// Copy raw 1x RGB24 pixels verbatim to x=[contactSheetGutterW .. contactSheetGutterW+stripW).
		rowBytes := stripW * stripBytesPerPixel
		for sy := 0; sy < stripH; sy++ {
			srcRow := strip[sy*rowBytes : (sy+1)*rowBytes]
			dstOff := (rowTop+sy)*img.Stride + contactSheetGutterW*4
			for sx := 0; sx < stripW; sx++ {
				sIdx := sx * stripBytesPerPixel
				dIdx := dstOff + sx*4
				img.Pix[dIdx] = srcRow[sIdx]
				img.Pix[dIdx+1] = srcRow[sIdx+1]
				img.Pix[dIdx+2] = srcRow[sIdx+2]
				img.Pix[dIdx+3] = 0xff
			}
		}
	}

	var buf bytes.Buffer
	enc := png.Encoder{CompressionLevel: png.BestSpeed}
	if err := enc.Encode(&buf, img); err != nil {
		return nil, fmt.Errorf("links: encode contact sheet png: %w", err)
	}
	return buf.Bytes(), nil
}

func drawBitmapDigit(img *image.RGBA, digit, x0, y0 int, r, g, b uint8) {
	if digit < 0 || digit >= len(digitBitmap5x7) {
		return
	}
	glyph := digitBitmap5x7[digit]
	bounds := img.Bounds()
	for gy := 0; gy < digitBitmapH; gy++ {
		bits := glyph[gy]
		for gx := 0; gx < digitBitmapW; gx++ {
			if (bits & (1 << (digitBitmapW - 1 - gx))) == 0 {
				continue
			}
			px0 := x0 + gx*digitBitmapScale
			py0 := y0 + gy*digitBitmapScale
			for dy := 0; dy < digitBitmapScale; dy++ {
				py := py0 + dy
				if py < bounds.Min.Y || py >= bounds.Max.Y {
					continue
				}
				rowOff := py * img.Stride
				for dx := 0; dx < digitBitmapScale; dx++ {
					px := px0 + dx
					if px < bounds.Min.X || px >= bounds.Max.X {
						continue
					}
					off := rowOff + px*4
					img.Pix[off] = r
					img.Pix[off+1] = g
					img.Pix[off+2] = b
					img.Pix[off+3] = 0xff
				}
			}
		}
	}
}
