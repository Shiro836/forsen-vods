package linkle

import (
	"bytes"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"math"
	"sort"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// MaskFillColor is the solid opaque dark-slate (#0f172a) fill used to erase
// giveaway dates, clocks, alerts, and overlays irreversibly.
var MaskFillColor = color.RGBA{R: 15, G: 23, B: 42, A: 255}

// MaskedRender holds a rendered crop/masked RGBA image and the count of masked giveaway regions.
type MaskedRender struct {
	Image       *image.RGBA
	MaskedCount int
}

// RenderCamCrop crops Forsen's webcam from img with a -2px inward OBS border inset,
// enforces the <=45% giveaway occlusion gate, applies clean bottom-edge (<=20%) and
// tight top-edge (<=10%, max 24px) trims, and solid-fills any residual giveaways in #0f172a.
func RenderCamCrop(img image.Image, layout *db.FrameLayout) (*MaskedRender, error) {
	if img == nil || layout == nil || !layout.CamVisible {
		return nil, ErrLayoutUnsatisfied
	}
	bounds := img.Bounds()
	camRect := pixelToRect(layout.Cam).Intersect(bounds)
	if camRect.Dx() < 12 || camRect.Dy() < 12 {
		return nil, ErrLayoutUnsatisfied
	}

	// Inward -2px OBS border inset.
	if camRect.Dx() > 8 && camRect.Dy() > 8 {
		camRect = image.Rect(camRect.Min.X+2, camRect.Min.Y+2, camRect.Max.X-2, camRect.Max.Y-2)
	}

	// Collect giveaways expanded by +10px that intersect camRect.
	var expanded []image.Rectangle
	for _, g := range layout.Giveaways {
		gr := expandRect(pixelToRect(db.PixelRect{X: g.X, Y: g.Y, W: g.W, H: g.H}), 10, bounds)
		inter := gr.Intersect(camRect)
		if !inter.Empty() {
			expanded = append(expanded, inter)
		}
	}

	camArea := rectArea(camRect)
	if camArea <= 0 {
		return nil, ErrLayoutUnsatisfied
	}
	if len(expanded) > 0 {
		occArea := unionArea(expanded, camRect)
		if float64(occArea)/float64(camArea) > 0.45 {
			return nil, ErrCamOccluded
		}
	}

	// Apply clean bottom-edge trim (<=20% height) and tight top-edge trim (<=10% height, max 24px).
	cropRect := camRect
	origH := camRect.Dy()
	maxBottomTrim := int(math.Floor(0.20 * float64(origH)))
	maxTopTrim := min(24, int(math.Floor(0.10*float64(origH))))

	for _, inter := range expanded {
		// Bottom-edge trim: giveaway touches the bottom of camRect and stays within bottom 20%.
		if inter.Max.Y >= camRect.Max.Y && camRect.Max.Y-inter.Min.Y <= maxBottomTrim {
			if inter.Min.Y < cropRect.Max.Y {
				cropRect.Max.Y = inter.Min.Y
			}
		}
		// Tight top-edge trim: giveaway touches the top of camRect and stays within top 10% (max 24px).
		if inter.Min.Y <= camRect.Min.Y && inter.Max.Y-camRect.Min.Y <= maxTopTrim {
			if inter.Max.Y > cropRect.Min.Y {
				cropRect.Min.Y = inter.Max.Y
			}
		}
	}

	if cropRect.Dx() < 8 || cropRect.Dy() < 8 {
		return nil, ErrCamOccluded
	}

	out := cropToRGBA(img, cropRect)
	maskedCount := 0
	for _, inter := range expanded {
		rem := inter.Intersect(cropRect)
		if rem.Empty() {
			continue
		}
		local := rem.Sub(cropRect.Min)
		fillRect(out, local, MaskFillColor)
		maskedCount++
	}
	return &MaskedRender{Image: out, MaskedCount: maskedCount}, nil
}

// RenderYTLogoCrop crops the YouTube masthead logo with asymmetric padding
// (left -28, right +44, top -12, bottom +14), hard clamps against the browser URL bar,
// YouTube player box, and right boundary (<=320 at 1080p), and protects the sacred
// yt_logo core from giveaway masks.
func RenderYTLogoCrop(img image.Image, layout *db.FrameLayout) (*MaskedRender, error) {
	if img == nil || layout == nil || !layout.YTLogoVisible {
		return nil, ErrLayoutUnsatisfied
	}
	bounds := img.Bounds()
	fw, fh := bounds.Dx(), bounds.Dy()
	if !IsValidYTLogoRect(layout.YTLogo, fw, fh) {
		return nil, ErrLayoutUnsatisfied
	}

	logo := pixelToRect(layout.YTLogo).Intersect(bounds)
	if logo.Empty() {
		return nil, ErrLayoutUnsatisfied
	}

	x1 := logo.Min.X - 28
	x2 := logo.Max.X + 44
	y1 := logo.Min.Y - 12
	y2 := logo.Max.Y + 14

	// Hard top clamp: max(84, url_bar.Y2 + 4).
	minTop := int(math.Round(84.0 * float64(fh) / 1080.0))
	for _, g := range layout.Giveaways {
		k := strings.ToLower(strings.TrimSpace(g.Kind))
		if k == "url_bar" || k == "address_bar" {
			urlBottom := g.Y + g.H + 4
			if urlBottom > minTop {
				minTop = urlBottom
			}
		}
	}
	if y1 < minTop {
		y1 = minTop
	}

	// Hard bottom clamp: min(crop.Y2, link_box.Y - 4) when link_box_visible.
	if layout.LinkBoxVisible && layout.LinkBox.H > 0 {
		maxBottom := layout.LinkBox.Y - 4
		if y2 > maxBottom {
			y2 = maxBottom
		}
	}

	// Hard right clamp: <= 320 (scaled for non-1080p).
	maxRight := int(math.Round(320.0 * float64(fw) / 1920.0))
	if x2 > maxRight {
		x2 = maxRight
	}

	// Reject inverted bounds BEFORE image.Rect (whose .Canon() would silently swap
	// inverted edges back into the clamped-out URL bar or video player).
	if x2 <= x1 || y2 <= y1 {
		return nil, ErrLayoutUnsatisfied
	}

	cropRect := image.Rect(x1, y1, x2, y2).Intersect(bounds)
	if cropRect.Dx() < 16 || cropRect.Dy() < 12 {
		return nil, ErrLayoutUnsatisfied
	}

	out := cropToRGBA(img, cropRect)
	sacred := logo.Intersect(cropRect).Sub(cropRect.Min)
	maskedCount := 0

	for _, g := range layout.Giveaways {
		gr := expandRect(pixelToRect(db.PixelRect{X: g.X, Y: g.Y, W: g.W, H: g.H}), 4, bounds)
		inter := gr.Intersect(cropRect)
		if inter.Empty() {
			continue
		}
		local := inter.Sub(cropRect.Min)
		// Subtract the sacred yt_logo core so giveaways around the header never erase the logo.
		pieces := subtractRect(local, sacred)
		if len(pieces) == 0 {
			continue
		}
		for _, p := range pieces {
			fillRect(out, p, MaskFillColor)
		}
		maskedCount++
	}
	return &MaskedRender{Image: out, MaskedCount: maskedCount}, nil
}

// RenderPlayerFrame crops and masks either a YouTube player viewport (when link_box_visible)
// or a full gameplay chapter frame (when !link_box_visible), deterministically hiding
// Forsen's webcam (when requested) and game-specific HUD date/clock strips, plus applying
// Tier-1 runaway giveaway drop and Tier-2 over-mask rejection gates.
func RenderPlayerFrame(img image.Image, layout *db.FrameLayout, req LayoutRequirement) (*MaskedRender, error) {
	if img == nil || layout == nil {
		return nil, ErrLayoutUnsatisfied
	}
	bounds := img.Bounds()
	if bounds.Empty() {
		return nil, ErrLayoutUnsatisfied
	}

	isLink := layout.LinkBoxVisible
	if req.NeedLinkBox && !isLink {
		return nil, ErrLayoutUnsatisfied
	}

	base := bounds
	tier1MaxFrac := 0.20
	tier2MaxFrac := 0.40
	if isLink {
		base = pixelToRect(layout.LinkBox).Intersect(bounds)
		if base.Dx() < 64 || base.Dy() < 64 {
			return nil, ErrLayoutUnsatisfied
		}
		tier1MaxFrac = 0.25
		tier2MaxFrac = 0.35
	}

	baseArea := rectArea(base)
	if baseArea <= 0 {
		return nil, ErrLayoutUnsatisfied
	}

	// 1. Deterministic masks (webcam subtraction + known game HUD strips).
	var detMasks []image.Rectangle
	if layout.CamVisible && req.HideCamInFrame {
		camMask := expandRect(pixelToRect(layout.Cam), 16, bounds).Intersect(base)
		if !camMask.Empty() {
			detMasks = append(detMasks, camMask)
		}
	}
	if !isLink {
		for _, hudBox := range deterministicGameHUDMasks(req.GameName, bounds.Dx(), bounds.Dy()) {
			if inter := hudBox.Intersect(base); !inter.Empty() {
				detMasks = append(detMasks, inter)
			}
		}
	}

	// 2. Vision giveaways expanded +12px with Tier-1 runaway drop and Tier-2 over-mask gate.
	var validGiveaways []image.Rectangle
	for _, g := range layout.Giveaways {
		gr := expandRect(pixelToRect(db.PixelRect{X: g.X, Y: g.Y, W: g.W, H: g.H}), 12, bounds)
		inter := gr.Intersect(base)
		if inter.Empty() {
			continue
		}
		// Tier-1 runaway drop: discard hallucinated giant giveaway boxes.
		if float64(rectArea(inter))/float64(baseArea) > tier1MaxFrac {
			continue
		}
		validGiveaways = append(validGiveaways, inter)
	}

	if len(validGiveaways) > 0 {
		maskedArea := unionArea(validGiveaways, base)
		if float64(maskedArea)/float64(baseArea) > tier2MaxFrac {
			return nil, ErrFrameOverMasked
		}
	}

	out := cropToRGBA(img, base)
	for _, m := range detMasks {
		fillRect(out, m.Sub(base.Min), MaskFillColor)
	}
	for _, g := range validGiveaways {
		fillRect(out, g.Sub(base.Min), MaskFillColor)
	}

	return &MaskedRender{
		Image:       out,
		MaskedCount: len(detMasks) + len(validGiveaways),
	}, nil
}

// RenderThumbCrop re-renders img into a fresh opaque RGBA canvas (stripping metadata
// and source byte fingerprints), optionally taking a tight center 60% crop.
func RenderThumbCrop(img image.Image, crop bool) (*image.RGBA, error) {
	if img == nil {
		return nil, fmt.Errorf("linkle: thumbnail image is nil")
	}
	bounds := img.Bounds()
	if bounds.Empty() {
		return nil, fmt.Errorf("linkle: thumbnail image is empty")
	}
	target := bounds
	if crop {
		w := max(1, int(math.Round(float64(bounds.Dx())*0.60)))
		h := max(1, int(math.Round(float64(bounds.Dy())*0.60)))
		x0 := bounds.Min.X + (bounds.Dx()-w)/2
		y0 := bounds.Min.Y + (bounds.Dy()-h)/2
		target = image.Rect(x0, y0, x0+w, y0+h).Intersect(bounds)
	}
	return cropToRGBA(img, target), nil
}

// EncodeCleanJPEG encodes img into a clean, EXIF-free JPEG byte slice.
func EncodeCleanJPEG(img image.Image, quality int) ([]byte, error) {
	if img == nil {
		return nil, fmt.Errorf("linkle: cannot encode nil image")
	}
	if quality <= 0 || quality > 100 {
		quality = 86
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: quality}); err != nil {
		return nil, fmt.Errorf("linkle: encode jpeg: %w", err)
	}
	return buf.Bytes(), nil
}

func deterministicGameHUDMasks(gameName string, fw, fh int) []image.Rectangle {
	low := strings.ToLower(strings.TrimSpace(gameName))
	if low == "" || fw <= 0 || fh <= 0 {
		return nil
	}
	boxToRect := func(x1, y1, x2, y2 int) image.Rectangle {
		r, ok := NormalizeBox1000([]int{x1, y1, x2, y2}, fw, fh)
		if !ok {
			return image.Rectangle{}
		}
		return pixelToRect(r)
	}
	var out []image.Rectangle
	switch {
	case strings.Contains(low, "counter-strike") || strings.Contains(low, "cs2") || strings.Contains(low, "cs:go"):
		// CS2 bottom-left build-date & telemetry strip.
		if r := boxToRect(0, 962, 340, 1000); !r.Empty() {
			out = append(out, r)
		}
	case strings.Contains(low, "hearthstone"):
		// Hearthstone bottom-left system clock.
		if r := boxToRect(0, 955, 95, 1000); !r.Empty() {
			out = append(out, r)
		}
	}
	return out
}

func pixelToRect(r db.PixelRect) image.Rectangle {
	if r.W <= 0 || r.H <= 0 {
		return image.Rectangle{}
	}
	return image.Rect(r.X, r.Y, r.X+r.W, r.Y+r.H)
}

func expandRect(r image.Rectangle, pad int, bounds image.Rectangle) image.Rectangle {
	if r.Empty() {
		return image.Rectangle{}
	}
	return image.Rect(r.Min.X-pad, r.Min.Y-pad, r.Max.X+pad, r.Max.Y+pad).Intersect(bounds)
}

func rectArea(r image.Rectangle) int {
	if r.Empty() {
		return 0
	}
	return r.Dx() * r.Dy()
}

func cropToRGBA(src image.Image, r image.Rectangle) *image.RGBA {
	dst := image.NewRGBA(image.Rect(0, 0, r.Dx(), r.Dy()))
	draw.Draw(dst, dst.Bounds(), src, r.Min, draw.Src)
	return dst
}

func fillRect(dst *image.RGBA, r image.Rectangle, c color.RGBA) {
	clamped := r.Intersect(dst.Bounds())
	if clamped.Empty() {
		return
	}
	draw.Draw(dst, clamped, &image.Uniform{C: c}, image.Point{}, draw.Src)
}

// subtractRect returns up to 4 non-overlapping rectangles representing a \ b.
func subtractRect(a, b image.Rectangle) []image.Rectangle {
	inter := a.Intersect(b)
	if inter.Empty() {
		return []image.Rectangle{a}
	}
	var out []image.Rectangle
	// Top strip
	if inter.Min.Y > a.Min.Y {
		out = append(out, image.Rect(a.Min.X, a.Min.Y, a.Max.X, inter.Min.Y))
	}
	// Bottom strip
	if inter.Max.Y < a.Max.Y {
		out = append(out, image.Rect(a.Min.X, inter.Max.Y, a.Max.X, a.Max.Y))
	}
	// Left strip
	if inter.Min.X > a.Min.X {
		out = append(out, image.Rect(a.Min.X, inter.Min.Y, inter.Min.X, inter.Max.Y))
	}
	// Right strip
	if inter.Max.X < a.Max.X {
		out = append(out, image.Rect(inter.Max.X, inter.Min.Y, a.Max.X, inter.Max.Y))
	}
	return out
}

// unionArea computes the exact pixel area covered by the union of rects clipped to clip.
func unionArea(rects []image.Rectangle, clip image.Rectangle) int {
	if len(rects) == 0 || clip.Empty() {
		return 0
	}
	clipped := make([]image.Rectangle, 0, len(rects))
	xs := make([]int, 0, len(rects)*2)
	for _, r := range rects {
		c := r.Intersect(clip)
		if c.Empty() {
			continue
		}
		clipped = append(clipped, c)
		xs = append(xs, c.Min.X, c.Max.X)
	}
	if len(clipped) == 0 {
		return 0
	}
	sort.Ints(xs)
	// Deduplicate X coordinates.
	uniqX := xs[:0]
	for _, x := range xs {
		if len(uniqX) == 0 || uniqX[len(uniqX)-1] != x {
			uniqX = append(uniqX, x)
		}
	}

	type interval struct{ y1, y2 int }
	total := 0
	for i := 0; i+1 < len(uniqX); i++ {
		x1, x2 := uniqX[i], uniqX[i+1]
		if x2 <= x1 {
			continue
		}
		var ys []interval
		for _, r := range clipped {
			if r.Min.X <= x1 && r.Max.X >= x2 {
				ys = append(ys, interval{r.Min.Y, r.Max.Y})
			}
		}
		if len(ys) == 0 {
			continue
		}
		sort.Slice(ys, func(a, b int) bool {
			if ys[a].y1 != ys[b].y1 {
				return ys[a].y1 < ys[b].y1
			}
			return ys[a].y2 < ys[b].y2
		})
		curY1, curY2 := ys[0].y1, ys[0].y2
		coveredY := 0
		for _, iv := range ys[1:] {
			if iv.y1 <= curY2 {
				if iv.y2 > curY2 {
					curY2 = iv.y2
				}
			} else {
				coveredY += curY2 - curY1
				curY1, curY2 = iv.y1, iv.y2
			}
		}
		coveredY += curY2 - curY1
		total += (x2 - x1) * coveredY
	}
	return total
}
