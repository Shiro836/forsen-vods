package linkle

import (
	"image"
	"math"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// ProgrammaticModelName identifies FrameLayout rows produced by the pure-Go CV detector.
const ProgrammaticModelName = "programmatic-v1"

// IsProgrammaticLayout reports whether fl was produced by AnalyzeFrameProgrammatic
// rather than the authoritative Vision LLM.
func IsProgrammaticLayout(fl *db.FrameLayout) bool {
	return fl != nil && strings.HasPrefix(strings.ToLower(strings.TrimSpace(fl.Model)), "programmatic")
}

// framePixels holds unpacked 8-bit RGB + luma planes for fast, allocation-free CV passes.
type framePixels struct {
	w, h int
	r    []uint8
	g    []uint8
	b    []uint8
	luma []uint8
}

func unpackFramePixels(img image.Image) *framePixels {
	bounds := img.Bounds()
	w, h := bounds.Dx(), bounds.Dy()
	n := w * h
	fp := &framePixels{
		w:    w,
		h:    h,
		r:    make([]uint8, n),
		g:    make([]uint8, n),
		b:    make([]uint8, n),
		luma: make([]uint8, n),
	}

	switch src := img.(type) {
	case *image.YCbCr:
		// Fast path for jpeg.Decode output (no interface boxing per pixel).
		for y := 0; y < h; y++ {
			sy := bounds.Min.Y + y
			rowOff := y * w
			yRow := src.YOffset(bounds.Min.X, sy)
			cRow := src.COffset(bounds.Min.X, sy)
			switch src.SubsampleRatio {
			case image.YCbCrSubsampleRatio420, image.YCbCrSubsampleRatio422:
				for x := 0; x < w; x++ {
					yy := int32(src.Y[yRow+x])
					cx := x >> 1
					cb := int32(src.Cb[cRow+cx]) - 128
					cr := int32(src.Cr[cRow+cx]) - 128
					r, g, b := ycbcrToRGB8(yy, cb, cr)
					idx := rowOff + x
					fp.r[idx] = r
					fp.g[idx] = g
					fp.b[idx] = b
					fp.luma[idx] = uint8(yy)
				}
			case image.YCbCrSubsampleRatio444:
				for x := 0; x < w; x++ {
					yy := int32(src.Y[yRow+x])
					cb := int32(src.Cb[cRow+x]) - 128
					cr := int32(src.Cr[cRow+x]) - 128
					r, g, b := ycbcrToRGB8(yy, cb, cr)
					idx := rowOff + x
					fp.r[idx] = r
					fp.g[idx] = g
					fp.b[idx] = b
					fp.luma[idx] = uint8(yy)
				}
			default:
				for x := 0; x < w; x++ {
					sx := bounds.Min.X + x
					yy := int32(src.Y[src.YOffset(sx, sy)])
					ci := src.COffset(sx, sy)
					cb := int32(src.Cb[ci]) - 128
					cr := int32(src.Cr[ci]) - 128
					r, g, b := ycbcrToRGB8(yy, cb, cr)
					idx := rowOff + x
					fp.r[idx] = r
					fp.g[idx] = g
					fp.b[idx] = b
					fp.luma[idx] = uint8(yy)
				}
			}
		}
	case *image.RGBA:
		for y := 0; y < h; y++ {
			srcOff := src.PixOffset(bounds.Min.X, bounds.Min.Y+y)
			rowOff := y * w
			for x := 0; x < w; x++ {
				p := srcOff + x*4
				r, g, b := src.Pix[p], src.Pix[p+1], src.Pix[p+2]
				idx := rowOff + x
				fp.r[idx] = r
				fp.g[idx] = g
				fp.b[idx] = b
				fp.luma[idx] = rgbLuma(r, g, b)
			}
		}
	default:
		for y := 0; y < h; y++ {
			sy := bounds.Min.Y + y
			rowOff := y * w
			for x := 0; x < w; x++ {
				rr, gg, bb, _ := img.At(bounds.Min.X+x, sy).RGBA()
				r, g, b := uint8(rr>>8), uint8(gg>>8), uint8(bb>>8)
				idx := rowOff + x
				fp.r[idx] = r
				fp.g[idx] = g
				fp.b[idx] = b
				fp.luma[idx] = rgbLuma(r, g, b)
			}
		}
	}
	return fp
}

func ycbcrToRGB8(yy, cb, cr int32) (uint8, uint8, uint8) {
	yy1 := yy * 0x10101
	r := (yy1 + 91881*cr) >> 16
	g := (yy1 - 22554*cb - 46802*cr) >> 16
	b := (yy1 + 116130*cb) >> 16
	return clampU8(r), clampU8(g), clampU8(b)
}

func clampU8(v int32) uint8 {
	if v < 0 {
		return 0
	}
	if v > 255 {
		return 255
	}
	return uint8(v)
}

func rgbLuma(r, g, b uint8) uint8 {
	return uint8((int(r)*299 + int(g)*587 + int(b)*114) / 1000)
}

func (fp *framePixels) sx(v int) int {
	return int(math.Round(float64(v) * float64(fp.w) / 1920.0))
}

func (fp *framePixels) sy(v int) int {
	return int(math.Round(float64(v) * float64(fp.h) / 1080.0))
}

func (fp *framePixels) idx(x, y int) int {
	return y*fp.w + x
}

func (fp *framePixels) rgbDiff(i1, i2 int) int {
	dr := absInt(int(fp.r[i1]) - int(fp.r[i2]))
	dg := absInt(int(fp.g[i1]) - int(fp.g[i2]))
	db := absInt(int(fp.b[i1]) - int(fp.b[i2]))
	return max(dr, max(dg, db))
}

func (fp *framePixels) distFromRGB(i int, r, g, b uint8) int {
	return absInt(int(fp.r[i])-int(r)) + absInt(int(fp.g[i])-int(g)) + absInt(int(fp.b[i])-int(b))
}

func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

type chromeDetection struct {
	detected      bool
	dark          bool
	addrTopY      int
	chromeBottomY int
	tabBgR        uint8
	tabBgG        uint8
	tabBgB        uint8
	barBgR        uint8
	barBgG        uint8
	barBgB        uint8
}

type ytLogoDetection struct {
	visible     bool
	isPremium   bool
	rect        db.PixelRect
	redBox      db.PixelRect
	bgR, bgG    uint8
	bgB, bgLuma uint8
	darkMode    bool
}

// AnalyzeFrameProgrammatic runs a deterministic, pure-Go computer-vision layout detector
// on a Twitch stream frame (1920x1080 or scaled) in ~10-25ms, detecting browser chrome,
// YouTube masthead logo (Standard vs Premium, Light & Dark mode), Forsen's webcam
// (TR/TL/BL/BR/side-anchored/hidden), YouTube player viewport (default/shorts/theater/fullscreen),
// and spoiler giveaway regions (URL bar, YT title/channel, fullscreen HUD, Windows taskbar clock).
func AnalyzeFrameProgrammatic(img image.Image) *db.FrameLayout {
	if img == nil {
		return &db.FrameLayout{
			LinkBoxLayout: db.LinkBoxLayoutNone,
			Giveaways:     []db.GiveawayBox{},
			Model:         ProgrammaticModelName,
			AnalyzedAt:    time.Now().UTC(),
		}
	}
	bounds := img.Bounds()
	w, h := bounds.Dx(), bounds.Dy()
	fl := &db.FrameLayout{
		FrameWidth:    w,
		FrameHeight:   h,
		LinkBoxLayout: db.LinkBoxLayoutNone,
		Giveaways:     []db.GiveawayBox{},
		Model:         ProgrammaticModelName,
		AnalyzedAt:    time.Now().UTC(),
	}
	if w < 320 || h < 180 {
		return fl
	}

	fp := unpackFramePixels(img)

	// 1. Detect YouTube masthead logo first (strongest visual anchor on YouTube pages).
	ytLogo := fp.detectYTLogo()

	// 2. Detect Chrome browser bar / URL bar.
	chrome := fp.detectBrowserChrome(ytLogo)

	// Cross-check: if YT logo is present, ensure chrome bottom sits cleanly above it.
	if ytLogo.visible {
		fl.YTLogoVisible = true
		fl.YTLogoIsPremium = ytLogo.isPremium
		fl.YTLogo = ytLogo.rect
		if !chrome.detected {
			// Browser chrome might have unusual theme; infer URL bar band above masthead.
			chrome.detected = true
			chrome.addrTopY = fp.sy(40)
			chrome.chromeBottomY = clampInt(ytLogo.rect.Y-fp.sy(8), fp.sy(76), fp.sy(126))
		} else if chrome.chromeBottomY > ytLogo.rect.Y-fp.sy(4) {
			chrome.chromeBottomY = max(chrome.addrTopY+fp.sy(24), ytLogo.rect.Y-fp.sy(6))
		}
	}

	// 3. Detect Forsen's webcam (TR/TL/BL/BR/side-anchored, or absent).
	camRect, camVis := fp.detectWebcam(chrome, ytLogo)
	if camVis {
		fl.CamVisible = true
		fl.Cam = camRect
	}

	// 4. Detect YouTube player viewport (default / shorts / theater / fullscreen / none).
	if ytLogo.visible {
		lbRect, lbLayout, lbVis := fp.detectYouTubeLinkBox(ytLogo, camRect, camVis)
		if lbVis {
			fl.LinkBoxVisible = true
			fl.LinkBoxLayout = lbLayout
			fl.LinkBox = lbRect
		}
	} else if !chrome.detected {
		// No browser chrome: check for Fullscreen YouTube player scrubber/HUD.
		if fsGiveaways, ok := fp.detectFullscreenYouTube(camRect, camVis); ok {
			fl.LinkBoxVisible = true
			fl.LinkBoxLayout = db.LinkBoxLayoutFullscreen
			fl.LinkBox = db.PixelRect{X: 0, Y: 0, W: w, H: h}
			fl.Giveaways = append(fl.Giveaways, fsGiveaways...)
		}
	}

	// 5. Emit tight spoiler giveaways (URL bar, YT title/channel, Windows taskbar clock).
	if chrome.detected {
		urlMaxX := w
		if camVis && camRect.Y < chrome.chromeBottomY && camRect.X > w/2 {
			urlMaxX = min(urlMaxX, camRect.X-2)
		}
		urlY := clampInt(chrome.addrTopY, fp.sy(36), fp.sy(54))
		urlH := max(fp.sy(24), chrome.chromeBottomY-urlY)
		if ytLogo.visible && urlY+urlH > ytLogo.rect.Y-fp.sy(6) {
			urlH = max(fp.sy(20), ytLogo.rect.Y-fp.sy(6)-urlY)
		}
		if urlMaxX > fp.sx(200) && urlH >= fp.sy(18) {
			fl.Giveaways = append(fl.Giveaways, db.GiveawayBox{
				Kind:   "url_bar",
				X:      0,
				Y:      urlY,
				W:      urlMaxX,
				H:      urlH,
				Reason: "browser address bar",
			})
		}
	}

	if fl.LinkBoxVisible && (fl.LinkBoxLayout == db.LinkBoxLayoutDefault || fl.LinkBoxLayout == db.LinkBoxLayoutTheater) {
		titleY := fl.LinkBox.Y + fl.LinkBox.H + fp.sy(4)
		if titleY < h-fp.sy(16) {
			titleH := min(fp.sy(110), h-titleY)
			titleW := min(fl.LinkBox.W, fp.sx(1000))
			if fl.LinkBoxLayout == db.LinkBoxLayoutTheater {
				titleW = min(w, fp.sx(1200))
			}
			fl.Giveaways = append(fl.Giveaways, db.GiveawayBox{
				Kind:   "yt_title",
				X:      max(0, fl.LinkBox.X),
				Y:      titleY,
				W:      titleW,
				H:      titleH,
				Reason: "YouTube title and channel area",
			})
		}
	}

	if clockBox, ok := fp.detectWindowsTaskbarClock(camRect, camVis); ok {
		fl.Giveaways = append(fl.Giveaways, clockBox)
	}

	return fl
}

// detectYTLogo finds the distinctive red YouTube play button + wordmark inside the valid
// masthead region (y in [82..195], x in [16..240] at 1080p) for both Light and Dark mode,
// and distinguishes Standard "YouTube" vs "Premium" via uppercase ascender density.
func (fp *framePixels) detectYTLogo() ytLogoDetection {
	xMin := fp.sx(16)
	xMax := min(fp.w-1, fp.sx(240))
	yMin := fp.sy(82)
	yMax := min(fp.h-1, fp.sy(195))

	// Build compact binary mask of YouTube-red pixels inside the masthead search window.
	sw := xMax - xMin + 1
	sh := yMax - yMin + 1
	if sw <= 0 || sh <= 0 {
		return ytLogoDetection{}
	}
	mask := make([]bool, sw*sh)
	redTotal := 0
	for dy := 0; dy < sh; dy++ {
		y := yMin + dy
		row := y * fp.w
		mRow := dy * sw
		for dx := 0; dx < sw; dx++ {
			idx := row + xMin + dx
			r, g, b := int(fp.r[idx]), int(fp.g[idx]), int(fp.b[idx])
			if r >= 175 && g <= 70 && b <= 70 && (r-g) >= 115 && (r-b) >= 110 {
				mask[mRow+dx] = true
				redTotal++
			}
		}
	}
	if redTotal < 80 {
		return ytLogoDetection{}
	}

	// Connected components (4-connected) to isolate the play button cleanly even if
	// a notification badge or sidebar icon is nearby.
	visited := make([]bool, sw*sh)
	queue := make([]int, 0, 512)

	minIconW, maxIconW := fp.sx(18), fp.sx(46)
	minIconH, maxIconH := fp.sy(12), fp.sy(32)

	var best ytLogoDetection
	bestScore := -1.0

	for i := 0; i < sw*sh; i++ {
		if !mask[i] || visited[i] {
			continue
		}
		visited[i] = true
		queue = queue[:0]
		queue = append(queue, i)
		minX, maxX := sw, 0
		minY, maxY := sh, 0
		count := 0
		for head := 0; head < len(queue); head++ {
			cur := queue[head]
			cx, cy := cur%sw, cur/sw
			count++
			if cx < minX {
				minX = cx
			}
			if cx > maxX {
				maxX = cx
			}
			if cy < minY {
				minY = cy
			}
			if cy > maxY {
				maxY = cy
			}
			if cx > 0 && mask[cur-1] && !visited[cur-1] {
				visited[cur-1] = true
				queue = append(queue, cur-1)
			}
			if cx+1 < sw && mask[cur+1] && !visited[cur+1] {
				visited[cur+1] = true
				queue = append(queue, cur+1)
			}
			if cy > 0 && mask[cur-sw] && !visited[cur-sw] {
				visited[cur-sw] = true
				queue = append(queue, cur-sw)
			}
			if cy+1 < sh && mask[cur+sw] && !visited[cur+sw] {
				visited[cur+sw] = true
				queue = append(queue, cur+sw)
			}
		}

		rw := maxX - minX + 1
		rh := maxY - minY + 1
		if rw < minIconW || rw > maxIconW || rh < minIconH || rh > maxIconH {
			continue
		}
		aspect := float64(rw) / float64(rh)
		if aspect < 1.15 || aspect > 2.00 {
			continue
		}
		fill := float64(count) / float64(rw*rh)
		if fill < 0.45 || fill > 0.94 {
			continue
		}

		rx1 := xMin + minX
		ry1 := yMin + minY
		rx2 := xMin + maxX
		ry2 := yMin + maxY

		// Verify white play triangle inside the center of the red rectangle.
		whiteCnt := 0
		triX1 := rx1 + int(float64(rw)*0.28)
		triX2 := rx1 + int(float64(rw)*0.75)
		triY1 := ry1 + int(float64(rh)*0.18)
		triY2 := ry1 + int(float64(rh)*0.82)
		for y := triY1; y <= triY2; y++ {
			row := y * fp.w
			for x := triX1; x <= triX2; x++ {
				idx := row + x
				r, g, b := int(fp.r[idx]), int(fp.g[idx]), int(fp.b[idx])
				if r >= 175 && g >= 175 && b >= 175 && absInt(r-g) <= 35 && absInt(r-b) <= 35 {
					whiteCnt++
				}
			}
		}
		if whiteCnt < max(5, rw*rh/65) {
			continue
		}

		// Sample masthead background immediately around the icon (above, below, left).
		bgR, bgG, bgB, bgUniform := fp.sampleMastheadBG(rx1, ry1, rx2, ry2)
		if !bgUniform {
			continue
		}
		bgLuma := rgbLuma(bgR, bgG, bgB)
		isLight := bgLuma >= 215
		isDark := bgLuma <= 45
		if !isLight && !isDark {
			continue
		}
		// Ensure masthead background is neutral (low chroma saturation).
		bgSat := max(int(bgR), max(int(bgG), int(bgB))) - min(int(bgR), min(int(bgG), int(bgB)))
		if bgSat > 24 {
			continue
		}

		// Scan wordmark ink to the right of the red icon ("YouTube" or "Premium").
		wmStart := rx2 + max(2, fp.sx(2))
		wmLimit := min(fp.w-1, rx2+fp.sx(130))
		colInk := make([]int, 0, wmLimit-wmStart+1)
		for x := wmStart; x <= wmLimit; x++ {
			ink := 0
			for y := max(0, ry1-1); y <= min(fp.h-1, ry2+1); y++ {
				idx := y*fp.w + x
				if absInt(int(fp.luma[idx])-int(bgLuma)) >= 52 {
					ink++
				}
			}
			colInk = append(colInk, ink)
		}

		wmEnd := -1
		gap := 0
		maxGap := max(7, fp.sx(9))
		activeCols := 0
		for i, ink := range colInk {
			if ink > 0 {
				wmEnd = i
				gap = 0
				activeCols++
			} else {
				gap++
				if gap >= maxGap && wmEnd >= fp.sx(20) {
					break
				}
			}
		}
		if wmEnd < fp.sx(42) || activeCols < fp.sx(28) {
			continue
		}

		// Trim optional tiny superscript country code ("CY", "SE", "US") at far right
		// whose ink lies strictly in the upper half of the wordmark band.
		wmEnd = fp.trimCountrySuperscript(wmStart, wmEnd, ry1, ry2, bgLuma)

		// Distinguish "YouTube" vs "Premium":
		// "YouTube" has tall capital 'T' and 'b' inside [28%..88%] of wordmark width,
		// yielding upper-30% ascender ink ratio ~0.17-0.19; "Premium" has only lowercase
		// 'r e m i u m' after 'P', yielding ratio ~0.08-0.10.
		xa := wmStart + int(float64(wmEnd)*0.28)
		xb := wmStart + int(float64(wmEnd)*0.88)
		ySplit := ry1 + int(float64(rh)*0.30)
		topInk, midInk := 0, 0
		for x := xa; x <= xb && x < fp.w; x++ {
			for y := ry1; y <= ySplit && y < fp.h; y++ {
				if absInt(int(fp.luma[y*fp.w+x])-int(bgLuma)) >= 52 {
					topInk++
				}
			}
			for y := ySplit + 1; y <= ry2 && y < fp.h; y++ {
				if absInt(int(fp.luma[y*fp.w+x])-int(bgLuma)) >= 52 {
					midInk++
				}
			}
		}
		ascRatio := float64(topInk) / float64(max(1, midInk))
		isPremium := ascRatio < 0.135

		logoRect := db.PixelRect{
			X: max(0, rx1-fp.sx(4)),
			Y: max(0, ry1-fp.sy(3)),
			W: (wmStart + wmEnd - rx1) + fp.sx(8),
			H: rh + fp.sy(6),
		}
		if !IsValidYTLogoRect(logoRect, fp.w, fp.h) {
			continue
		}

		// Score preference for ideal ~1.55 aspect ratio & typical masthead position.
		score := 100.0 - math.Abs(aspect-1.55)*30.0 + float64(whiteCnt)*0.5
		if score > bestScore {
			bestScore = score
			best = ytLogoDetection{
				visible:   true,
				isPremium: isPremium,
				rect:      logoRect,
				redBox:    db.PixelRect{X: rx1, Y: ry1, W: rw, H: rh},
				bgR:       bgR,
				bgG:       bgG,
				bgB:       bgB,
				bgLuma:    bgLuma,
				darkMode:  isDark,
			}
		}
	}

	return best
}

func (fp *framePixels) trimCountrySuperscript(wmStart, wmEnd, ry1, ry2 int, bgLuma uint8) int {
	rh := max(1, ry2-ry1+1)
	lowerY := ry1 + int(float64(rh)*0.45)
	// Walk backward from wmEnd: if rightmost columns only have ink above lowerY
	// and are separated by >= 2px empty gap, trim them off the wordmark width.
	trimmed := wmEnd
	for x := wmStart + wmEnd; x > wmStart+fp.sx(45); x-- {
		hasLow := false
		for y := lowerY; y <= ry2 && y < fp.h; y++ {
			if absInt(int(fp.luma[y*fp.w+x])-int(bgLuma)) >= 52 {
				hasLow = true
				break
			}
		}
		if hasLow {
			trimmed = x - wmStart
			break
		}
	}
	return trimmed
}

func (fp *framePixels) sampleMastheadBG(rx1, ry1, rx2, ry2 int) (uint8, uint8, uint8, bool) {
	var sumR, sumG, sumB, n int
	var samples [][3]uint8
	addPt := func(x, y int) {
		if x < 0 || x >= fp.w || y < 0 || y >= fp.h {
			return
		}
		idx := y*fp.w + x
		r, g, b := fp.r[idx], fp.g[idx], fp.b[idx]
		sumR += int(r)
		sumG += int(g)
		sumB += int(b)
		n++
		samples = append(samples, [3]uint8{r, g, b})
	}
	for x := rx1 - 6; x <= rx2+6; x += 4 {
		addPt(x, ry1-7)
		addPt(x, ry2+7)
	}
	for y := ry1; y <= ry2; y += 3 {
		addPt(rx1-7, y)
		addPt(rx1-12, y)
	}
	// Also sample open whitespace to the right of the wordmark (between logo and search bar).
	for x := rx2 + fp.sx(135); x <= min(fp.w-1, rx2+fp.sx(210)); x += 8 {
		addPt(x, (ry1+ry2)/2)
	}
	if n < 12 {
		return 0, 0, 0, false
	}
	avgR := uint8(sumR / n)
	avgG := uint8(sumG / n)
	avgB := uint8(sumB / n)
	match := 0
	for _, s := range samples {
		if absInt(int(s[0])-int(avgR))+absInt(int(s[1])-int(avgG))+absInt(int(s[2])-int(avgB)) <= 24 {
			match++
		}
	}
	return avgR, avgG, avgB, float64(match)/float64(n) >= 0.80
}

// detectBrowserChrome detects Chrome/Chromium top tab strip + address bar across
// both Light Mode and Dark Mode (including optional bookmarks bar).
func (fp *framePixels) detectBrowserChrome(ytLogo ytLogoDetection) chromeDetection {
	x1 := fp.sx(380)
	x2 := fp.sx(1260)
	if x2 <= x1+100 {
		return chromeDetection{}
	}

	rowUniform := func(y int) (uint8, uint8, uint8, float64) {
		if y < 0 || y >= fp.h {
			return 0, 0, 0, 0
		}
		// Pick reference color from center-right of address bar (avoids URL text on left).
		refX := fp.sx(900)
		refIdx := y*fp.w + refX
		rr, rg, rb := fp.r[refIdx], fp.g[refIdx], fp.b[refIdx]
		match, total := 0, 0
		row := y * fp.w
		for x := x1; x <= x2; x += 4 {
			idx := row + x
			if absInt(int(fp.r[idx])-int(rr))+absInt(int(fp.g[idx])-int(rg))+absInt(int(fp.b[idx])-int(rb)) <= 18 {
				match++
			}
			total++
		}
		return rr, rg, rb, float64(match) / float64(max(1, total))
	}

	// Check tab strip uniformity (y ~ 12..28) and address pill uniformity (y ~ 52..68).
	tabUniformRows := 0
	var tabR, tabG, tabB uint8
	for y := fp.sy(10); y <= fp.sy(28); y += 3 {
		r, g, b, frac := rowUniform(y)
		if frac >= 0.85 {
			tabUniformRows++
			tabR, tabG, tabB = r, g, b
		}
	}

	barUniformRows := 0
	var barR, barG, barB uint8
	for y := fp.sy(52); y <= fp.sy(70); y += 3 {
		r, g, b, frac := rowUniform(y)
		if frac >= 0.88 {
			barUniformRows++
			barR, barG, barB = r, g, b
		}
	}

	if tabUniformRows < 4 || barUniformRows < 4 {
		return chromeDetection{}
	}

	// Require low-saturation browser chrome colors (Chrome light blue tab bar has B-R <= 55).
	tabSat := max(int(tabR), max(int(tabG), int(tabB))) - min(int(tabR), min(int(tabG), int(tabB)))
	barSat := max(int(barR), max(int(barG), int(barB))) - min(int(barR), min(int(barG), int(barB)))
	if tabSat > 60 || barSat > 40 {
		return chromeDetection{}
	}

	// Require a clear full-width horizontal divider between tab strip and toolbar around y ~ 34..48
	// across the middle-right span [550..1260] (prevents matching dark fullscreen video title bars
	// where white text sits only on the left half [40..500]!).
	hasDivider := false
	addrTopY := fp.sy(40)
	divX1 := fp.sx(550)
	maxCov := 0.0
	for y := fp.sy(32); y <= fp.sy(50); y++ {
		hits, cnt := 0, 0
		for x := divX1; x <= x2; x += 8 {
			if fp.rgbDiff((y-1)*fp.w+x, (y+1)*fp.w+x) >= 8 {
				hits++
			}
			cnt++
		}
		cov := float64(hits) / float64(max(1, cnt))
		if cov > maxCov {
			maxCov = cov
			addrTopY = y
		}
	}
	if maxCov >= 0.70 {
		hasDivider = true
	}
	if !hasDivider && !ytLogo.visible {
		return chromeDetection{}
	}

	// Determine bottom of Chrome toolbar (or bookmarks bar if present).
	chromeBottom := fp.sy(84)
	if ytLogo.visible && ytLogo.rect.Y >= fp.sy(122) {
		chromeBottom = clampInt(ytLogo.rect.Y-fp.sy(8), fp.sy(112), fp.sy(128))
	} else {
		// Look for bottom divider line in y in [74..92].
		bestDivY := fp.sy(84)
		bestDivScore := 0
		for y := fp.sy(74); y <= fp.sy(92); y++ {
			diffSum, cnt := 0, 0
			for x := x1; x <= x2; x += 8 {
				diffSum += fp.rgbDiff((y-1)*fp.w+x, (y+1)*fp.w+x)
				cnt++
			}
			avg := diffSum / max(1, cnt)
			if avg > bestDivScore {
				bestDivScore = avg
				bestDivY = y
			}
		}
		if bestDivScore >= 6 {
			chromeBottom = bestDivY
		}
	}

	return chromeDetection{
		detected:      true,
		dark:          rgbLuma(barR, barG, barB) < 100,
		addrTopY:      addrTopY,
		chromeBottomY: chromeBottom,
		tabBgR:        tabR,
		tabBgG:        tabG,
		tabBgB:        tabB,
		barBgR:        barR,
		barBgG:        barG,
		barBgB:        barB,
	}
}

type camCandidate struct {
	rect  db.PixelRect
	score float64
	quad  string
}

// detectWebcam locates Forsen's OBS webcam rectangle across all 4 corners (TR, TL, BL, BR)
// plus left/right mid-edge placements (e.g. Terraria), while rejecting no-cam frames
// (commercial slates, solid screens, pure gameplay without a camera overlay).
func (fp *framePixels) detectWebcam(chrome chromeDetection, ytLogo ytLogoDetection) (db.PixelRect, bool) {
	// Fast check: on a YouTube/Chrome page, Forsen's webcam in TR abruptly cuts off the
	// uniform Chrome tab strip and address bar! Measure that exact break point first.
	chromeBreakX := -1
	if chrome.detected {
		chromeBreakX = fp.findChromeRightBreak(chrome)
	}

	var cands []camCandidate

	// 1. Top-Right (TR) corner: x1 in [1240..1580], y2 in [250..515]
	if c, ok := fp.findCornerCam("TR", chromeBreakX, ytLogo.visible); ok {
		cands = append(cands, c)
	}

	// Only check other corners & mid-edges if NOT a clear YouTube-TR hit.
	// On YouTube pages, Forsen almost exclusively places his cam in TR, unless TR has no cam.
	checkOthers := true
	if ytLogo.visible && len(cands) > 0 && cands[0].score >= 0.62 {
		checkOthers = false
	}
	if checkOthers {
		for _, quad := range []string{"TL", "BL", "BR"} {
			if c, ok := fp.findCornerCam(quad, -1, ytLogo.visible); ok {
				cands = append(cands, c)
			}
		}
		if !ytLogo.visible {
			if c, ok := fp.findSideAnchoredCam(true, fp.sy(220), fp.sy(720)); ok {
				cands = append(cands, c)
			}
			if c, ok := fp.findSideAnchoredCam(false, fp.sy(220), fp.sy(720)); ok {
				cands = append(cands, c)
			}
		} else {
			// Handle right-anchored YouTube cams shifted down below Chrome's top bar (e.g. y=55..548).
			if c, ok := fp.findSideAnchoredCam(false, fp.sy(20), fp.sy(180)); ok {
				cands = append(cands, c)
			}
		}
	}

	if len(cands) == 0 {
		return db.PixelRect{}, false
	}

	best := cands[0]
	for _, c := range cands[1:] {
		if c.score > best.score {
			best = c
		}
	}
	minAccept := 0.50
	if ytLogo.visible && (best.quad == "TR" || best.quad == "RM") {
		minAccept = 0.46
	}
	if best.score < minAccept {
		return db.PixelRect{}, false
	}
	return best.rect, true
}

// findChromeRightBreak finds the exact X coordinate where Chrome's uniform tab bar
// and address bar stop on the right because an OBS webcam overlays them.
func (fp *framePixels) findChromeRightBreak(chrome chromeDetection) int {
	xStart := fp.sx(1180)
	xEnd := fp.sx(1600)
	if xEnd >= fp.w-4 {
		xEnd = fp.w - 4
	}
	// Reference tab & toolbar colors from x=1050 (well left of any TR cam).
	refX := fp.sx(1050)
	sampleYs := []int{fp.sy(14), fp.sy(22), fp.sy(54), fp.sy(64)}

	// For each x in [xStart..xEnd], count how many chrome rows break sharply from Chrome BG
	// AND stay broken for the next 24px (ignoring tiny extension icons!).
	bestX := -1
	bestJump := 0
	for x := xStart; x <= xEnd; x++ {
		brokenRows := 0
		jumpSum := 0
		for _, y := range sampleYs {
			refIdx := y*fp.w + refX
			leftDiff := fp.rgbDiff(y*fp.w+x-3, refIdx)
			if leftDiff > 35 {
				continue
			}
			// Check that pixels x+2..x+28 consistently deviate from Chrome BG.
			devCnt := 0
			for dx := 2; dx <= 28; dx += 4 {
				if x+dx < fp.w && fp.rgbDiff(y*fp.w+x+dx, refIdx) >= 22 {
					devCnt++
				}
			}
			if devCnt >= 6 {
				brokenRows++
				jumpSum += fp.rgbDiff(y*fp.w+x-2, y*fp.w+x+2)
			}
		}
		if brokenRows >= 3 && jumpSum > bestJump {
			bestJump = jumpSum
			bestX = x
		}
	}
	return bestX
}

func (fp *framePixels) findCornerCam(quad string, chromeBreakX int, isYT bool) (camCandidate, bool) {
	minW, maxW := fp.sx(350), fp.sx(660)
	minH, maxH := fp.sy(250), fp.sy(515)

	var xLo, xHi, yLo, yHi int
	switch quad {
	case "TR":
		xLo, xHi = fp.w-maxW, fp.w-minW
		yLo, yHi = minH, maxH
	case "TL":
		xLo, xHi = minW, maxW
		yLo, yHi = minH, maxH
	case "BL":
		xLo, xHi = minW, maxW
		yLo, yHi = fp.h-maxH, fp.h-minH
	case "BR":
		xLo, xHi = fp.w-maxW, fp.w-minW
		yLo, yHi = fp.h-maxH, fp.h-minH
	default:
		return camCandidate{}, false
	}

	// Step 1: Collect top vertical edge x candidates using coarse 2px scan over core vertical span.
	type edgePeak struct {
		pos   int
		score float64
	}
	topK := func(peaks []edgePeak, k int, minSep int) []edgePeak {
		var out []edgePeak
		for len(out) < k {
			bestIdx := -1
			for i, p := range peaks {
				if p.score <= 0 {
					continue
				}
				tooClose := false
				for _, chosen := range out {
					if absInt(chosen.pos-p.pos) < minSep {
						tooClose = true
						break
					}
				}
				if tooClose {
					continue
				}
				if bestIdx == -1 || p.score > peaks[bestIdx].score {
					bestIdx = i
				}
			}
			if bestIdx == -1 {
				break
			}
			out = append(out, peaks[bestIdx])
		}
		return out
	}

	var vPeaks []edgePeak
	vY1, vY2 := 0, fp.sy(310)
	if quad == "BL" || quad == "BR" {
		vY1, vY2 = fp.h-fp.sy(310), fp.h-1
	}
	inwardSignX := 1
	if quad == "TL" || quad == "BL" {
		inwardSignX = -1
	}
	for x := xLo; x <= xHi; x += 2 {
		sc := fp.verticalStepScore(x, vY1, vY2, inwardSignX)
		if quad == "TR" && chromeBreakX > 0 && absInt(x-chromeBreakX) <= 6 {
			sc += 0.35
		}
		vPeaks = append(vPeaks, edgePeak{pos: x, score: sc})
	}
	candXs := topK(vPeaks, 8, 8)
	if quad == "TR" && chromeBreakX >= xLo && chromeBreakX <= xHi {
		candXs = append(candXs, edgePeak{pos: chromeBreakX, score: 1.0})
	}

	var hPeaks []edgePeak
	hX1, hX2 := fp.w-fp.sx(380), fp.w-1
	if quad == "TL" || quad == "BL" {
		hX1, hX2 = 0, fp.sx(380)
	}
	inwardSignY := -1
	if quad == "BL" || quad == "BR" {
		inwardSignY = 1
	}
	for y := yLo; y <= yHi; y += 2 {
		sc := fp.horizontalStepScore(y, hX1, hX2, inwardSignY)
		hPeaks = append(hPeaks, edgePeak{pos: y, score: sc})
	}
	candYs := topK(hPeaks, 8, 8)

	var best camCandidate
	for _, cx := range candXs {
		for _, cy := range candYs {
			// Fine 1px refinement around (cx.pos, cy.pos).
			bestX := cx.pos
			bestY := cy.pos
			var rect db.PixelRect
			switch quad {
			case "TR":
				rect = db.PixelRect{X: bestX, Y: 0, W: fp.w - bestX, H: bestY}
			case "TL":
				rect = db.PixelRect{X: 0, Y: 0, W: bestX, H: bestY}
			case "BL":
				rect = db.PixelRect{X: 0, Y: bestY, W: bestX, H: fp.h - bestY}
			case "BR":
				rect = db.PixelRect{X: bestX, Y: bestY, W: fp.w - bestX, H: fp.h - bestY}
			}

			// Refine x and y by +-3px for exact OBS boundary snapping.
			bestX = fp.refineVerticalEdge(bestX, rect.Y, rect.Y+rect.H-1, inwardSignX, 3)
			bestY = fp.refineHorizontalEdge(bestY, rect.X, rect.X+rect.W-1, inwardSignY, 3)
			switch quad {
			case "TR":
				rect = db.PixelRect{X: bestX, Y: 0, W: fp.w - bestX, H: bestY}
			case "TL":
				rect = db.PixelRect{X: 0, Y: 0, W: bestX, H: bestY}
			case "BL":
				rect = db.PixelRect{X: 0, Y: bestY, W: bestX, H: fp.h - bestY}
			case "BR":
				rect = db.PixelRect{X: bestX, Y: bestY, W: fp.w - bestX, H: fp.h - bestY}
			}

			if rect.W < minW || rect.W > maxW || rect.H < minH || rect.H > maxH {
				continue
			}
			aspect := float64(rect.W) / float64(rect.H)
			if aspect < 1.12 || aspect > 1.85 {
				continue
			}

			vScore := fp.verticalStepScore(bestX, rect.Y, rect.Y+rect.H-1, inwardSignX)
			hScore := fp.horizontalStepScore(bestY, rect.X, rect.X+rect.W-1, inwardSignY)
			// Allow one edge to be partially occluded (e.g. LoL chat/top-donator text over BR cam top)
			// as long as the other edge is razor-sharp and combined strength is strong.
			if min(vScore, hScore) < 0.24 || (vScore+hScore) < 0.80 {
				continue
			}

			// L-junction termination check: an OBS cam edge stops cleanly at the corner,
			// whereas a full-screen divider/letterbox/UI bar continues straight past it.
			// Measure continuation over a 220px exterior span so small adjacent game HUD
			// panels (like League of Legends chat right next to a BR cam) don't false-reject.
			vCont := 0.0
			if quad == "TR" || quad == "TL" {
				vCont = fp.verticalStepScore(bestX, min(fp.h-1, bestY+16), min(fp.h-1, bestY+fp.sy(200)), inwardSignX)
			} else {
				vCont = fp.verticalStepScore(bestX, max(0, bestY-fp.sy(200)), max(0, bestY-16), inwardSignX)
			}
			hCont := 0.0
			if quad == "TR" || quad == "BR" {
				hCont = fp.horizontalStepScore(bestY, max(0, bestX-fp.sx(220)), max(0, bestX-16), inwardSignY)
			} else {
				hCont = fp.horizontalStepScore(bestY, min(fp.w-1, bestX+16), min(fp.w-1, bestX+fp.sx(220)), inwardSignY)
			}
			chromeConfirmedX := quad == "TR" && chromeBreakX > 0 && absInt(bestX-chromeBreakX) <= 6
			if !chromeConfirmedX && vCont > vScore*0.85 && vCont > 0.50 {
				continue
			}
			if hCont > hScore*0.85 && hCont > 0.50 {
				continue
			}

			// Interior webcam plausibility check (reject blank screens, synthetic gradients, pure UI).
			if !fp.isPlausibleCamInterior(rect) {
				continue
			}

			score := 0.50*vScore + 0.50*hScore - 0.18*vCont - 0.18*hCont
			// Mild aspect-ratio prior centered around standard 4:3 / 1.38 OBS cam crop.
			if aspect >= 1.25 && aspect <= 1.62 {
				score += 0.06
			}
			if quad == "TR" && chromeBreakX > 0 && absInt(bestX-chromeBreakX) <= 5 {
				score += 0.25
			}
			if isYT && quad == "TR" {
				score += 0.08
			}
			if score > best.score {
				best = camCandidate{rect: rect, score: score, quad: quad}
			}
		}
	}

	if best.score <= 0 {
		return camCandidate{}, false
	}
	return best, true
}

// findSideAnchoredCam detects left-edge or right-edge anchored webcams
// (such as Terraria at x=0, y=585..978 or offset TR cams shifted below Chrome's top bar)
// requiring all 3 straight OBS boundaries (top, bottom, inner vertical) to score cleanly.
func (fp *framePixels) findSideAnchoredCam(leftSide bool, yTopLo, yTopHi int) (camCandidate, bool) {
	minW, maxW := fp.sx(380), fp.sx(680)
	minH, maxH := fp.sy(290), fp.sy(520)

	xLo, xHi := minW, maxW
	inwardSignX := -1
	hX1, hX2 := 0, fp.sx(360)
	if !leftSide {
		xLo, xHi = fp.w-maxW, fp.w-minW
		inwardSignX = 1
		hX1, hX2 = fp.w-fp.sx(360), fp.w-1
	}

	// Scan horizontal edges in [yTopLo..yTopHi] for top and [yTopLo+minH..h-25] for bottom.
	type peak struct {
		pos   int
		score float64
	}
	var topPeaks, botPeaks []peak
	for y := yTopLo; y <= yTopHi; y += 3 {
		sc := fp.horizontalStepScore(y, hX1, hX2, 1) // inward is down (+1)
		if sc >= 0.42 {
			topPeaks = append(topPeaks, peak{y, sc})
		}
	}
	botLo := max(fp.sy(310), yTopLo+minH)
	for y := botLo; y <= fp.h-fp.sy(25); y += 3 {
		sc := fp.horizontalStepScore(y, hX1, hX2, -1) // inward is up (-1)
		if sc >= 0.42 {
			botPeaks = append(botPeaks, peak{y, sc})
		}
	}
	// Keep top 5 peaks separated by >= 16px.
	pickTop := func(ps []peak) []peak {
		var out []peak
		for len(out) < 5 {
			bi := -1
			for i, p := range ps {
				skip := false
				for _, o := range out {
					if absInt(o.pos-p.pos) < 16 {
						skip = true
						break
					}
				}
				if skip {
					continue
				}
				if bi == -1 || p.score > ps[bi].score {
					bi = i
				}
			}
			if bi == -1 {
				break
			}
			out = append(out, ps[bi])
		}
		return out
	}
	tops := pickTop(topPeaks)
	bots := pickTop(botPeaks)
	if len(tops) == 0 || len(bots) == 0 {
		return camCandidate{}, false
	}

	var best camCandidate
	for _, tp := range tops {
		for _, bp := range bots {
			h := bp.pos - tp.pos
			if h < minH || h > maxH {
				continue
			}
			// Find best vertical edge between tp.pos and bp.pos.
			bestX, bestVS := -1, 0.0
			for x := xLo; x <= xHi; x += 2 {
				sc := fp.verticalStepScore(x, tp.pos, bp.pos, inwardSignX)
				if sc > bestVS {
					bestVS = sc
					bestX = x
				}
			}
			if bestX < 0 || bestVS < 0.48 {
				continue
			}
			bestX = fp.refineVerticalEdge(bestX, tp.pos, bp.pos, inwardSignX, 3)
			y1 := fp.refineHorizontalEdge(tp.pos, hX1, hX2, 1, 3)
			y2 := fp.refineHorizontalEdge(bp.pos, hX1, hX2, -1, 3)

			var rect db.PixelRect
			if leftSide {
				rect = db.PixelRect{X: 0, Y: y1, W: bestX, H: y2 - y1}
			} else {
				rect = db.PixelRect{X: bestX, Y: y1, W: fp.w - bestX, H: y2 - y1}
			}
			if rect.W < minW || rect.W > maxW || rect.H < minH || rect.H > maxH {
				continue
			}
			aspect := float64(rect.W) / float64(rect.H)
			if aspect < 1.15 || aspect > 1.75 {
				continue
			}
			tSc := fp.horizontalStepScore(y1, rect.X, rect.X+rect.W-1, 1)
			bSc := fp.horizontalStepScore(y2, rect.X, rect.X+rect.W-1, -1)
			vSc := fp.verticalStepScore(bestX, y1, y2, inwardSignX)
			if tSc < 0.45 || bSc < 0.45 || vSc < 0.45 {
				continue
			}
			// Ensure top & bottom edges terminate cleanly at bestX (don't continue across screen).
			var tCont, bCont float64
			if leftSide {
				tCont = fp.horizontalStepScore(y1, min(fp.w-1, bestX+14), min(fp.w-1, bestX+fp.sx(90)), 1)
				bCont = fp.horizontalStepScore(y2, min(fp.w-1, bestX+14), min(fp.w-1, bestX+fp.sx(90)), -1)
			} else {
				tCont = fp.horizontalStepScore(y1, max(0, bestX-fp.sx(90)), max(0, bestX-14), 1)
				bCont = fp.horizontalStepScore(y2, max(0, bestX-fp.sx(90)), max(0, bestX-14), -1)
			}
			if tCont > tSc*0.80 || bCont > bSc*0.80 {
				continue
			}
			if !fp.isPlausibleCamInterior(rect) {
				continue
			}
			// Require strong 3-edge consensus since side-mid is rarer than corners.
			score := (tSc+bSc+vSc)/3.0 - 0.15*(tCont+bCont)
			if aspect >= 1.20 && aspect <= 1.65 {
				score += 0.06
			}
			if score > best.score {
				q := "LM"
				if !leftSide {
					q = "RM"
				}
				best = camCandidate{rect: rect, score: score, quad: q}
			}
		}
	}
	if best.score <= 0 {
		return camCandidate{}, false
	}
	return best, true
}

// verticalStepScore measures how strongly column x forms a razor-sharp OBS step boundary
// over y in [y1..y2]. inwardSignX is +1 if the webcam interior is to the right of x, -1 if left.
func (fp *framePixels) verticalStepScore(x, y1, y2, inwardSignX int) float64 {
	if x < 4 || x >= fp.w-4 || y2 <= y1+16 {
		return 0
	}
	y1 = clampInt(y1, 0, fp.h-1)
	y2 = clampInt(y2, 0, fp.h-1)
	strong := 0
	total := 0
	jumpAcc := 0.0
	for y := y1; y <= y2; y += 2 {
		row := y * fp.w
		// Cross-boundary jump between 1px outside and 1px inside.
		outX := x - inwardSignX
		inX := x + inwardSignX
		outX2 := x - 2*inwardSignX
		inX2 := x + 2*inwardSignX
		jump := max(fp.rgbDiff(row+outX, row+inX), fp.rgbDiff(row+outX2, row+inX2))
		// Compare against interior smoothness just inside the webcam (avoids noisy textures).
		inX3 := clampInt(x+3*inwardSignX, 0, fp.w-1)
		inX5 := clampInt(x+5*inwardSignX, 0, fp.w-1)
		innerNoise := fp.rgbDiff(row+inX3, row+inX5)
		if jump >= 14 && float64(jump) >= float64(innerNoise)*1.35+6.0 {
			strong++
			jumpAcc += math.Min(float64(jump), 70.0) / 70.0
		}
		total++
	}
	if total == 0 {
		return 0
	}
	cov := float64(strong) / float64(total)
	mag := jumpAcc / float64(total)
	return 0.65*cov + 0.35*mag
}

// horizontalStepScore measures how strongly row y forms a razor-sharp OBS step boundary
// over x in [x1..x2]. inwardSignY is +1 if webcam interior is below y, -1 if above.
func (fp *framePixels) horizontalStepScore(y, x1, x2, inwardSignY int) float64 {
	if y < 4 || y >= fp.h-4 || x2 <= x1+16 {
		return 0
	}
	x1 = clampInt(x1, 0, fp.w-1)
	x2 = clampInt(x2, 0, fp.w-1)
	strong := 0
	total := 0
	jumpAcc := 0.0
	outY := y - inwardSignY
	inY := y + inwardSignY
	outY2 := y - 2*inwardSignY
	inY2 := y + 2*inwardSignY
	inY3 := clampInt(y+3*inwardSignY, 0, fp.h-1)
	inY5 := clampInt(y+5*inwardSignY, 0, fp.h-1)
	for x := x1; x <= x2; x += 2 {
		jump := max(fp.rgbDiff(outY*fp.w+x, inY*fp.w+x), fp.rgbDiff(outY2*fp.w+x, inY2*fp.w+x))
		innerNoise := fp.rgbDiff(inY3*fp.w+x, inY5*fp.w+x)
		if jump >= 14 && float64(jump) >= float64(innerNoise)*1.35+6.0 {
			strong++
			jumpAcc += math.Min(float64(jump), 70.0) / 70.0
		}
		total++
	}
	if total == 0 {
		return 0
	}
	cov := float64(strong) / float64(total)
	mag := jumpAcc / float64(total)
	return 0.65*cov + 0.35*mag
}

func (fp *framePixels) refineVerticalEdge(x0, y1, y2, inwardSignX, radius int) int {
	bestX, bestSc := x0, -1.0
	for x := max(4, x0-radius); x <= min(fp.w-5, x0+radius); x++ {
		sc := fp.verticalStepScore(x, y1, y2, inwardSignX)
		if sc > bestSc {
			bestSc = sc
			bestX = x
		}
	}
	return bestX
}

func (fp *framePixels) refineHorizontalEdge(y0, x1, x2, inwardSignY, radius int) int {
	bestY, bestSc := y0, -1.0
	for y := max(4, y0-radius); y <= min(fp.h-5, y0+radius); y++ {
		sc := fp.horizontalStepScore(y, x1, x2, inwardSignY)
		if sc > bestSc {
			bestSc = sc
			bestY = y
		}
	}
	return bestY
}

// isPlausibleCamInterior rejects blank screens, flat UI panels, and smooth synthetic
// gradients (like Twitch's commercial break slate).
func (fp *framePixels) isPlausibleCamInterior(r db.PixelRect) bool {
	if r.W < 64 || r.H < 64 {
		return false
	}
	x1 := clampInt(r.X+10, 0, fp.w-1)
	x2 := clampInt(r.X+r.W-10, 0, fp.w-1)
	y1 := clampInt(r.Y+10, 0, fp.h-1)
	y2 := clampInt(r.Y+r.H-10, 0, fp.h-1)

	var sumL, sumL2 float64
	var highSat, pureWhite, pureBlack, edgePixels, total int
	for y := y1; y <= y2; y += 6 {
		row := y * fp.w
		for x := x1; x <= x2; x += 6 {
			idx := row + x
			rv, gv, bv := int(fp.r[idx]), int(fp.g[idx]), int(fp.b[idx])
			lv := float64(fp.luma[idx])
			sumL += lv
			sumL2 += lv * lv
			if max(rv, max(gv, bv))-min(rv, min(gv, bv)) > 95 {
				highSat++
			}
			if rv >= 245 && gv >= 245 && bv >= 245 {
				pureWhite++
			}
			if rv <= 10 && gv <= 10 && bv <= 10 {
				pureBlack++
			}
			if x+6 <= x2 && y+6 <= y2 {
				if fp.rgbDiff(idx, idx+6) >= 12 || fp.rgbDiff(idx, idx+6*fp.w) >= 12 {
					edgePixels++
				}
			}
			total++
		}
	}
	if total < 40 {
		return false
	}
	mean := sumL / float64(total)
	variance := sumL2/float64(total) - mean*mean
	if variance < 64.0 { // stddev < 8 -> flat/solid region
		return false
	}
	// Reject pure synthetic smooth gradients (Twitch commercial slate has almost 0 local edges).
	if float64(edgePixels)/float64(total) < 0.04 {
		return false
	}
	// Reject overly saturated cartoon/UI panels or pure white/black page regions.
	if float64(highSat)/float64(total) > 0.55 {
		return false
	}
	if float64(pureWhite)/float64(total) > 0.80 || float64(pureBlack)/float64(total) > 0.85 {
		return false
	}
	return true
}

// detectYouTubeLinkBox identifies the YouTube video player viewport and layout
// (theater, shorts, or default — including wide 16:9, ultrawide, and pillarboxed videos).
func (fp *framePixels) detectYouTubeLinkBox(
	ytLogo ytLogoDetection,
	cam db.PixelRect,
	camVis bool,
) (db.PixelRect, string, bool) {
	bgR, bgG, bgB := ytLogo.bgR, ytLogo.bgG, ytLogo.bgB
	isBG := func(x, y int) bool {
		return fp.distFromRGB(y*fp.w+x, bgR, bgG, bgB) <= 24
	}
	inCam := func(x, y int) bool {
		return camVis && x >= cam.X-2 && x < cam.X+cam.W+2 && y >= cam.Y-2 && y < cam.Y+cam.H+2
	}

	yStart := ytLogo.rect.Y + ytLogo.rect.H + fp.sy(14)
	if yStart < fp.sy(125) {
		yStart = fp.sy(125)
	}
	camBottom := 0
	if camVis && cam.Y < fp.h/2 {
		camBottom = cam.Y + cam.H
	}

	// --- 1. Check Theater Mode ---
	// Theater player spans full width x=0..w (black stage or video directly below masthead)
	// with NO left pageBG margin and NO right sidebar alongside the upper-middle player.
	if rect, ok := fp.tryDetectTheater(yStart, camBottom, isBG, inCam, ytLogo.darkMode); ok {
		return rect, db.LinkBoxLayoutTheater, true
	}

	// --- 2. Check Shorts Layout ---
	// Shorts has wide empty pageBG on BOTH left [270..600] and right [1400..1880] (below cam),
	// framing a tall ~9:16 video card centered around x ~ 650..1350.
	if rect, ok := fp.tryDetectShorts(yStart, camBottom, isBG, inCam); ok {
		return rect, db.LinkBoxLayoutShorts, true
	}

	// --- 3. Default Layout (16:9, ultrawide, zoomed, or pillarboxed 4:3/vertical) ---
	if rect, ok := fp.tryDetectDefaultPlayer(yStart, cam, camVis, isBG, inCam); ok {
		return rect, db.LinkBoxLayoutDefault, true
	}

	return db.PixelRect{}, db.LinkBoxLayoutNone, false
}

func (fp *framePixels) tryDetectTheater(
	yStart, camBottom int,
	isBG func(int, int) bool,
	inCam func(int, int) bool,
	darkMode bool,
) (db.PixelRect, bool) {
	// Check left edge x in [0..10] over y in [yStart+40 .. sy(620)].
	leftNonBG, leftTot := 0, 0
	for y := yStart + fp.sy(40); y <= fp.sy(620) && y < fp.h; y += 4 {
		for x := 1; x <= fp.sx(10); x += 2 {
			if inCam(x, y) {
				continue
			}
			leftTot++
			if !isBG(x, y) {
				leftNonBG++
			}
		}
	}
	// In light mode, theater's black stage differs sharply from white pageBG at x=0..10.
	// In dark mode, check pure black stage (luma <= 4) vs #0f0f0f pageBG (luma >= 12) or video content.
	if leftTot == 0 || float64(leftNonBG)/float64(leftTot) < 0.85 {
		if !darkMode {
			return db.PixelRect{}, false
		}
		// Dark mode fallback check: pure black stage at x=2..10 AND right side x=1850..1910.
		blackCnt, tot := 0, 0
		for y := max(yStart+fp.sy(40), camBottom+fp.sy(30)); y <= fp.sy(650) && y < fp.h; y += 6 {
			for _, x := range []int{4, 8, fp.w - 12, fp.w - 6} {
				if inCam(x, y) {
					continue
				}
				tot++
				if fp.luma[y*fp.w+x] <= 5 {
					blackCnt++
				}
			}
		}
		if tot == 0 || float64(blackCnt)/float64(tot) < 0.85 {
			return db.PixelRect{}, false
		}
	}

	// Verify right side (below cam) ALSO extends full-width without a vertical pageBG sidebar gutter!
	rightEdgeNonBG, rightTot := 0, 0
	for y := max(yStart+fp.sy(40), camBottom+fp.sy(30)); y <= fp.sy(650) && y < fp.h; y += 4 {
		for x := fp.w - fp.sx(12); x < fp.w-1; x += 2 {
			if inCam(x, y) {
				continue
			}
			rightTot++
			if !isBG(x, y) {
				rightEdgeNonBG++
			}
		}
	}
	if rightTot > 0 && float64(rightEdgeNonBG)/float64(rightTot) < 0.70 {
		return db.PixelRect{}, false
	}

	// Find top y1 (first non-BG row >= yStart across x in [20..1200]).
	y1 := yStart
	for y := yStart; y <= fp.sy(230); y++ {
		nonBG, tot := 0, 0
		for x := fp.sx(20); x <= fp.sx(1200); x += 8 {
			tot++
			if !isBG(x, y) {
				nonBG++
			}
		}
		if float64(nonBG)/float64(max(1, tot)) >= 0.70 {
			y1 = y
			break
		}
	}

	// Find bottom y2: first horizontal band returning to pageBG across [20..1200] in [y1+420..h-50].
	y2 := -1
	for y := y1 + fp.sy(420); y < fp.h-fp.sy(50); y++ {
		bgCnt, tot := 0, 0
		for x := fp.sx(20); x <= fp.sx(1200); x += 8 {
			tot++
			if isBG(x, y) {
				bgCnt++
			}
		}
		if float64(bgCnt)/float64(max(1, tot)) >= 0.90 {
			// Confirm next 6 rows also stay mostly pageBG (header/title margin).
			okBand := true
			for dy := 1; dy <= 5 && y+dy < fp.h; dy++ {
				b2, t2 := 0, 0
				for x := fp.sx(20); x <= fp.sx(1200); x += 12 {
					t2++
					if isBG(x, y+dy) {
						b2++
					}
				}
				if float64(b2)/float64(max(1, t2)) < 0.85 {
					okBand = false
					break
				}
			}
			if okBand {
				y2 = y
				break
			}
		}
	}
	if y2 < 0 || y2-y1 < fp.sy(420) {
		return db.PixelRect{}, false
	}
	return db.PixelRect{X: 0, Y: y1, W: fp.w, H: y2 - y1}, true
}

func (fp *framePixels) tryDetectShorts(
	yStart, camBottom int,
	isBG func(int, int) bool,
	inCam func(int, int) bool,
) (db.PixelRect, bool) {
	// Measure open pageBG on left gap [270..590] and right area [1420..1860] (below cam).
	leftBG, leftTot := 0, 0
	for y := yStart + fp.sy(40); y <= fp.h-fp.sy(200); y += 8 {
		for x := fp.sx(270); x <= fp.sx(590); x += 8 {
			leftTot++
			if isBG(x, y) {
				leftBG++
			}
		}
	}
	if leftTot == 0 || float64(leftBG)/float64(leftTot) < 0.90 {
		return db.PixelRect{}, false
	}

	rY1 := max(yStart+fp.sy(40), camBottom+fp.sy(45))
	rightBG, rightTot := 0, 0
	for y := rY1; y <= fp.h-fp.sy(80); y += 8 {
		for x := fp.sx(1420); x <= fp.sx(1860); x += 8 {
			if inCam(x, y) {
				continue
			}
			rightTot++
			if isBG(x, y) {
				rightBG++
			}
		}
	}
	if rightTot == 0 || float64(rightBG)/float64(rightTot) < 0.88 {
		return db.PixelRect{}, false
	}

	// Find tall centered vertical card in x in [580..1380], y in [yStart..h-10].
	xSearchLo, xSearchHi := fp.sx(580), fp.sx(1380)
	colOcc := make([]float64, xSearchHi-xSearchLo+1)
	for x := xSearchLo; x <= xSearchHi; x++ {
		nonBG, tot := 0, 0
		for y := yStart + fp.sy(30); y <= fp.h-fp.sy(60); y += 4 {
			if inCam(x, y) {
				continue
			}
			tot++
			if !isBG(x, y) {
				nonBG++
			}
		}
		colOcc[x-xSearchLo] = float64(nonBG) / float64(max(1, tot))
	}

	// Find longest contiguous run of columns with occupancy >= 0.45.
	bestStart, bestLen := -1, 0
	curStart := -1
	for i, occ := range colOcc {
		if occ >= 0.45 {
			if curStart == -1 {
				curStart = i
			}
		} else {
			if curStart != -1 && i-curStart > bestLen {
				bestStart = curStart
				bestLen = i - curStart
			}
			curStart = -1
		}
	}
	if curStart != -1 && len(colOcc)-curStart > bestLen {
		bestStart = curStart
		bestLen = len(colOcc) - curStart
	}
	if bestLen < fp.sx(350) || bestLen > fp.sx(660) {
		return db.PixelRect{}, false
	}
	x1 := xSearchLo + bestStart
	x2 := x1 + bestLen

	// Find top y1 and bottom y2 of the Shorts card inside [x1+16..x2-16].
	y1 := yStart
	for y := yStart; y <= fp.sy(260); y++ {
		nonBG, tot := 0, 0
		for x := x1 + fp.sx(16); x <= x2-fp.sx(16); x += 4 {
			tot++
			if !isBG(x, y) {
				nonBG++
			}
		}
		if float64(nonBG)/float64(max(1, tot)) >= 0.40 {
			y1 = y
			break
		}
	}
	y2 := fp.h - 1
	for y := fp.h - fp.sy(12); y >= y1+fp.sy(600); y-- {
		nonBG, tot := 0, 0
		for x := x1 + fp.sx(16); x <= x2-fp.sx(16); x += 4 {
			tot++
			if !isBG(x, y) {
				nonBG++
			}
		}
		if float64(nonBG)/float64(max(1, tot)) >= 0.40 {
			y2 = y
			break
		}
	}

	w := x2 - x1
	h := y2 - y1
	if h < fp.sy(650) || h > fp.sy(970) {
		return db.PixelRect{}, false
	}
	aspect := float64(w) / float64(h)
	if aspect < 0.42 || aspect > 0.74 {
		return db.PixelRect{}, false
	}
	return db.PixelRect{X: x1, Y: y1, W: w, H: h}, true
}

func (fp *framePixels) tryDetectDefaultPlayer(
	yStart int,
	cam db.PixelRect,
	camVis bool,
	isBG func(int, int) bool,
	inCam func(int, int) bool,
) (db.PixelRect, bool) {
	camBottom := 0
	if camVis && cam.Y < fp.h/2 {
		camBottom = cam.Y + cam.H
	}

	// 1. Locate the clean vertical pageBG gutter separating the video player from the
	// right-hand recommended videos sidebar (typically x in [1250..1530]).
	gutterY1 := max(yStart+fp.sy(40), camBottom+fp.sy(25))
	gutterY2 := min(fp.h-fp.sy(60), fp.sy(940))
	maxRightX := fp.findRightSidebarGutter(gutterY1, gutterY2, isBG, inCam)
	if maxRightX <= 0 {
		if camVis && cam.X > fp.w/2 {
			maxRightX = min(cam.X, fp.sx(1475))
		} else {
			maxRightX = fp.sx(1475)
		}
	}

	// 2. Find outer container top y1: first row >= yStart with active video content across [40..maxRightX-40].
	y1 := -1
	for y := yStart; y <= fp.sy(240); y++ {
		nonBG, tot := 0, 0
		for x := fp.sx(40); x <= maxRightX-fp.sx(40); x += 4 {
			if inCam(x, y) {
				continue
			}
			tot++
			if !isBG(x, y) {
				nonBG++
			}
		}
		if float64(nonBG)/float64(max(1, tot)) >= 0.08 {
			// Verify persistence for next 4 rows (skip stray 1px lines or tooltips).
			persist := true
			for dy := 1; dy <= 4 && y+dy < fp.h; dy++ {
				nb, tt := 0, 0
				for x := fp.sx(40); x <= maxRightX-fp.sx(40); x += 8 {
					if inCam(x, y+dy) {
						continue
					}
					tt++
					if !isBG(x, y+dy) {
						nb++
					}
				}
				if float64(nb)/float64(max(1, tt)) < 0.06 {
					persist = false
					break
				}
			}
			if persist {
				y1 = y
				break
			}
		}
	}
	if y1 < 0 {
		return db.PixelRect{}, false
	}

	// 3. Find horizontal bounds [x1, x2] of video content within [0..maxRightX] over core vertical band
	// [y1+30 .. min(h-180, y1+560)] (stays strictly above the title/channel area!).
	bandY1 := y1 + fp.sy(30)
	bandY2 := min(fp.h-fp.sy(180), y1+fp.sy(560))
	colOcc := make([]float64, maxRightX+1)
	for x := 0; x <= maxRightX; x++ {
		nonBG, tot := 0, 0
		for y := bandY1; y <= bandY2; y += 3 {
			if inCam(x, y) {
				continue
			}
			tot++
			if !isBG(x, y) {
				nonBG++
			}
		}
		colOcc[x] = float64(nonBG) / float64(max(1, tot))
	}

	x1 := -1
	for x := 0; x <= maxRightX-fp.sx(200); x++ {
		if colOcc[x] >= 0.10 {
			// Require a few consecutive active columns (skip 1px window border or tiny corner watermarks).
			if x+4 <= maxRightX && colOcc[x+2] >= 0.10 && colOcc[x+4] >= 0.10 {
				x1 = x
				break
			}
		}
	}
	x2 := -1
	for x := maxRightX; x >= fp.sx(300); x-- {
		if colOcc[x] >= 0.10 {
			if x-4 >= 0 && colOcc[x-2] >= 0.10 && colOcc[x-4] >= 0.10 {
				x2 = x
				break
			}
		}
	}
	if x1 < 0 || x2 <= x1+fp.sx(320) {
		return db.PixelRect{}, false
	}

	// 4. Refine y1 using the exact [x1+16..x2-16] horizontal span (sharpens top edge for pillarboxed videos).
	for y := yStart; y <= y1+fp.sy(20) && y < fp.h; y++ {
		nonBG, tot := 0, 0
		for x := x1 + fp.sx(16); x <= x2-fp.sx(16); x += 4 {
			if inCam(x, y) {
				continue
			}
			tot++
			if !isBG(x, y) {
				nonBG++
			}
		}
		if float64(nonBG)/float64(max(1, tot)) >= 0.25 {
			y1 = y
			break
		}
	}

	// 5. Find bottom y2: look for clean horizontal pageBG gap separating the player from the
	// YouTube title / channel row below!
	y2 := fp.findDefaultPlayerBottom(x1, x2, y1, maxRightX, isBG, inCam)
	if y2 <= y1+fp.sy(340) {
		return db.PixelRect{}, false
	}

	// 6. Re-verify x1/x2 across the FULL height [y1+20..y2-20] so dark/white upper scenes
	// don't accidentally clip the left or right edge of a standard 16:9 player, while still
	// ignoring tiny bottom-right channel watermarks (<10% height).
	fullX1, fullX2 := x1, x2
	for x := 0; x < x1; x++ {
		nonBG, tot := 0, 0
		for y := y1 + fp.sy(20); y <= y2-fp.sy(20); y += 4 {
			if inCam(x, y) {
				continue
			}
			tot++
			if !isBG(x, y) {
				nonBG++
			}
		}
		if float64(nonBG)/float64(max(1, tot)) >= 0.10 {
			fullX1 = x
			break
		}
	}
	for x := maxRightX; x > x2; x-- {
		nonBG, tot := 0, 0
		for y := y1 + fp.sy(20); y <= y2-fp.sy(20); y += 4 {
			if inCam(x, y) {
				continue
			}
			tot++
			if !isBG(x, y) {
				nonBG++
			}
		}
		if float64(nonBG)/float64(max(1, tot)) >= 0.10 {
			fullX2 = x
			break
		}
	}
	x1, x2 = fullX1, fullX2

	w := x2 - x1
	h := y2 - y1
	if w < fp.sx(320) || h < fp.sy(340) {
		return db.PixelRect{}, false
	}
	return db.PixelRect{X: x1, Y: y1, W: w, H: h}, true
}

func (fp *framePixels) findRightSidebarGutter(
	y1, y2 int,
	isBG func(int, int) bool,
	inCam func(int, int) bool,
) int {
	if y2 <= y1+fp.sy(120) {
		return -1
	}
	// Search down to x=860 to catch wide-sidebar layouts on vertical/tall default videos!
	xLo := fp.sx(860)
	xHi := min(fp.w-fp.sx(280), fp.sx(1540))
	if xHi <= xLo {
		return -1
	}

	colIsPureBG := make([]bool, xHi-xLo+1)
	for x := xLo; x <= xHi; x++ {
		bgCnt, tot := 0, 0
		for y := y1; y <= y2; y += 4 {
			if inCam(x, y) {
				continue
			}
			tot++
			if isBG(x, y) {
				bgCnt++
			}
		}
		colIsPureBG[x-xLo] = tot > 0 && float64(bgCnt)/float64(tot) >= 0.96
	}

	// Find runs of >= 12px consecutive pure-BG columns that have active sidebar thumbnails to their right.
	minRun := max(10, fp.sx(12))
	bestLeftX := -1
	bestScore := -1.0

	runStart := -1
	for i := 0; i <= len(colIsPureBG); i++ {
		if i < len(colIsPureBG) && colIsPureBG[i] {
			if runStart == -1 {
				runStart = i
			}
			continue
		}
		if runStart != -1 {
			runLen := i - runStart
			if runLen >= minRun {
				gutterLeft := xLo + runStart
				gutterRight := xLo + i - 1
				// Confirm sidebar content exists immediately to the right of gutterRight.
				sbNonBG, sbTot := 0, 0
				for y := y1; y <= y2; y += 6 {
					for x := gutterRight + fp.sx(4); x <= min(fp.w-fp.sx(20), gutterRight+fp.sx(160)); x += 8 {
						if inCam(x, y) {
							continue
						}
						sbTot++
						if !isBG(x, y) {
							sbNonBG++
						}
					}
				}
				sbFrac := float64(sbNonBG) / float64(max(1, sbTot))
				// Also verify there is actual video content to the LEFT of gutterLeft (don't pick a gap inside the sidebar!).
				if sbFrac >= 0.25 {
					containerRight := max(gutterLeft, gutterRight-fp.sx(18))
					// Prefer gutters with sidebar starting at typical positions (~1130..1490) and wider clean margins.
					sc := sbFrac*100.0 + float64(min(runLen, 45))
					if gutterRight >= fp.sx(1300) {
						sc += 12.0
					}
					if sc > bestScore {
						bestScore = sc
						bestLeftX = containerRight
					}
				}
			}
			runStart = -1
		}
	}
	return bestLeftX
}

func (fp *framePixels) findDefaultPlayerBottom(
	x1, x2, y1, maxRightX int,
	isBG func(int, int) bool,
	inCam func(int, int) bool,
) int {
	// Measure row non-BG occupancy across [x1+14..x2-14] from y1+380 down to h-20.
	yLo := y1 + fp.sy(380)
	yHi := fp.h - fp.sy(20)
	if yHi <= yLo {
		return fp.h - fp.sy(100)
	}

	rowOcc := make([]float64, fp.h)
	for y := yLo; y < fp.h; y++ {
		nonBG, tot := 0, 0
		for x := x1 + fp.sx(14); x <= x2-fp.sx(14); x += 4 {
			if inCam(x, y) {
				continue
			}
			tot++
			if !isBG(x, y) {
				nonBG++
			}
		}
		rowOcc[y] = float64(nonBG) / float64(max(1, tot))
	}

	// Expected 16:9 height based on outer container width [18..maxRightX].
	containerW := max(x2-x1, maxRightX-fp.sx(18))
	expectedY2 := y1 + int(math.Round(float64(containerW)*9.0/16.0))

	// Find clean horizontal pageBG separator gaps (consecutive rows with rowOcc < 0.015).
	minGap := max(6, fp.sy(8))
	bestY2 := -1
	bestScore := -1e9

	gapStart := -1
	for y := yLo; y <= yHi; y++ {
		if rowOcc[y] < 0.015 {
			if gapStart == -1 {
				gapStart = y
			}
			continue
		}
		if gapStart != -1 {
			gapLen := y - gapStart
			if gapLen >= minGap && gapStart <= fp.h-fp.sy(45) {
				candY2 := gapStart - 1
				// Check that actual video content sits immediately ABOVE candY2.
				aboveOcc := 0.0
				for dy := 2; dy <= 14 && candY2-dy >= y1; dy += 2 {
					aboveOcc += rowOcc[candY2-dy]
				}
				aboveOcc /= 7.0

				// Check that YouTube title/channel content sits below the gap (within y..y+90),
				// specifically on the left half [0..700] where the title & Subscribe button live!
				belowTitleHits := 0
				for by := y; by <= min(fp.h-4, y+fp.sy(90)); by += 3 {
					nonBG := 0
					for x := fp.sx(16); x <= fp.sx(550); x += 4 {
						if !isBG(x, by) {
							nonBG++
						}
					}
					if nonBG >= 12 {
						belowTitleHits++
					}
				}

				// Ensure the title+channel band immediately below candY2 (y..y+80, staying
				// above YouTube's grey description card on ultrawide videos!) is predominantly
				// pageBG (>= 62%), NOT the bottom half of a video with a white horizontal stripe!
				belowBG, belowTot := 0, 0
				for by := y; by <= min(fp.h-4, y+fp.sy(80)); by += 4 {
					for x := x1 + fp.sx(20); x <= x2-fp.sx(20); x += 8 {
						belowTot++
						if isBG(x, by) {
							belowBG++
						}
					}
				}
				belowBGFrac := float64(belowBG) / float64(max(1, belowTot))

				if aboveOcc >= 0.08 && belowTitleHits >= 3 && belowBGFrac >= 0.62 {
					// Verify title-row signature: in YouTube's title row (y..y+32), the right side
					// [max(x1+700, maxRightX-420)..maxRightX-20] is predominantly clean pageBG (>88%),
					// whereas a solid video or description box fills across the right side!
					titleRightBG, titleRightTot := 0, 0
					rxLo := max(fp.sx(750), maxRightX-fp.sx(400))
					for by := y; by <= min(fp.h-4, y+fp.sy(32)); by += 3 {
						for x := rxLo; x <= maxRightX-fp.sx(20); x += 8 {
							titleRightTot++
							if isBG(x, by) {
								titleRightBG++
							}
						}
					}
					titleRightBGFrac := float64(titleRightBG) / float64(max(1, titleRightTot))

					// Also verify that the region between candY2 and h-40 does NOT contain another
					// dense video block (which would mean candY2 was a white stripe inside the video!).
					dist169 := math.Abs(float64(candY2 - expectedY2))
					sc := belowBGFrac*55.0 + titleRightBGFrac*35.0 + math.Min(float64(gapLen), 24.0)*1.0 - dist169*0.10
					if aboveOcc >= 0.55 {
						sc += 25.0
					}
					if sc > bestScore {
						bestScore = sc
						bestY2 = candY2
					}
					// If we hit a crisp video-to-title transition (dense video right above,
					// clean white gap, left-aligned title with open right side, and high belowBG),
					// stop scanning downward so we never overshoot into the description box!
					if aboveOcc >= 0.65 && titleRightBGFrac >= 0.88 && belowBGFrac >= 0.72 {
						return candY2
					}
				}
			}
			gapStart = -1
		}
	}

	// Also check if the bottom of the screen ends inside a gap (e.g. scrolled slightly up,
	// video ends at gapStart and pure BG runs to h-20).
	if gapStart != -1 && fp.h-gapStart >= minGap && gapStart > yLo+fp.sy(60) {
		candY2 := gapStart - 1
		if bestY2 < 0 {
			bestY2 = candY2
		}
	}

	if bestY2 > 0 {
		return bestY2
	}
	// Fallback: 16:9 aspect ratio clamped safely above the title bar.
	return clampInt(expectedY2, y1+fp.sy(450), fp.h-fp.sy(75))
}

// detectFullscreenYouTube detects fullscreen YouTube playback (no browser chrome)
// via YouTube's distinctive red scrubber bar near the bottom of the 1080p frame.
func (fp *framePixels) detectFullscreenYouTube(cam db.PixelRect, camVis bool) ([]db.GiveawayBox, bool) {
	yLo := fp.h - fp.sy(95)
	yHi := fp.h - fp.sy(38)
	minRun := fp.sx(60)

	bestBarY := -1
	bestRun := 0
	for y := yLo; y <= yHi; y++ {
		row := y * fp.w
		run := 0
		maxRun := 0
		for x := fp.sx(10); x < fp.w-fp.sx(10); x++ {
			if camVis && x >= cam.X && x < cam.X+cam.W && y >= cam.Y && y < cam.Y+cam.H {
				run = 0
				continue
			}
			idx := row + x
			r, g, b := int(fp.r[idx]), int(fp.g[idx]), int(fp.b[idx])
			if r >= 185 && g <= 55 && b <= 55 && (r-g) >= 135 && (r-b) >= 130 {
				run++
				if run > maxRun {
					maxRun = run
				}
			} else {
				run = 0
			}
		}
		if maxRun > bestRun {
			bestRun = maxRun
			bestBarY = y
		}
	}
	if bestRun < minRun || bestBarY < 0 {
		return nil, false
	}

	// Verify the bar is thin (<= 8px tall, not a red wall/car in a game!).
	redRows := 0
	for dy := -6; dy <= 6; dy++ {
		y := bestBarY + dy
		if y < 0 || y >= fp.h {
			continue
		}
		row := y * fp.w
		cnt := 0
		for x := fp.sx(10); x < fp.w-fp.sx(10); x += 4 {
			idx := row + x
			r, g, b := int(fp.r[idx]), int(fp.g[idx]), int(fp.b[idx])
			if r >= 185 && g <= 55 && b <= 55 && (r-g) >= 135 {
				cnt++
			}
		}
		if cnt >= minRun/4 {
			redRows++
		}
	}
	if redRows < 1 || redRows > 7 {
		return nil, false
	}

	// Mask bottom scrubber + controls bar; also mask top title bar if dark top vignette exists.
	var giveaways []db.GiveawayBox
	barTop := max(0, bestBarY-fp.sy(10))
	giveaways = append(giveaways, db.GiveawayBox{
		Kind:   "other",
		X:      0,
		Y:      barTop,
		W:      fp.w,
		H:      fp.h - barTop,
		Reason: "YouTube fullscreen player controls",
	})

	// Check if fullscreen top title gradient is visible (very dark top 55px with bright white text).
	darkTop, brightText, tot := 0, 0, 0
	for y := fp.sy(12); y <= fp.sy(56); y += 3 {
		for x := fp.sx(24); x <= fp.sx(700); x += 4 {
			lv := fp.luma[y*fp.w+x]
			tot++
			if lv <= 35 {
				darkTop++
			} else if lv >= 200 {
				brightText++
			}
		}
	}
	if tot > 0 && float64(darkTop)/float64(tot) >= 0.55 && float64(brightText)/float64(tot) >= 0.015 {
		giveaways = append(giveaways, db.GiveawayBox{
			Kind:   "yt_title",
			X:      0,
			Y:      0,
			W:      min(fp.w, fp.sx(1200)),
			H:      fp.sy(72),
			Reason: "YouTube fullscreen title overlay",
		})
	}
	return giveaways, true
}

// detectWindowsTaskbarClock detects a Windows desktop taskbar anchored along the bottom
// ~40-48px edge and returns a tight clock_text giveaway box covering the bottom-right system clock/date.
func (fp *framePixels) detectWindowsTaskbarClock(cam db.PixelRect, camVis bool) (db.GiveawayBox, bool) {
	// Skip if webcam occupies bottom-right corner.
	if camVis && cam.X+cam.W >= fp.w-fp.sx(160) && cam.Y+cam.H >= fp.h-fp.sy(48) {
		return db.GiveawayBox{}, false
	}

	// Sample a clean uniform taskbar strip along y = h-22 across x in [900..1650].
	yMid := fp.h - fp.sy(22)
	refIdx := yMid*fp.w + fp.sx(1300)
	rr, rg, rb := fp.r[refIdx], fp.g[refIdx], fp.b[refIdx]
	sat := max(int(rr), max(int(rg), int(rb))) - min(int(rr), min(int(rg), int(rb)))
	if sat > 28 {
		return db.GiveawayBox{}, false
	}
	// Taskbar is uniform dark (#181818..#303030) or light (#e5e5e5..#f5f5f5), not pure white YouTube page.
	luma := rgbLuma(rr, rg, rb)
	if luma >= 248 || (luma > 70 && luma < 200) {
		return db.GiveawayBox{}, false
	}

	match, tot := 0, 0
	for y := fp.h - fp.sy(36); y <= fp.h-fp.sy(6); y += 5 {
		for x := fp.sx(950); x <= fp.sx(1650); x += 8 {
			tot++
			if fp.distFromRGB(y*fp.w+x, rr, rg, rb) <= 18 {
				match++
			}
		}
	}
	if tot == 0 || float64(match)/float64(tot) < 0.92 {
		return db.GiveawayBox{}, false
	}

	// Verify crisp horizontal top border of the taskbar in y in [h-48..h-34].
	bestStep := 0
	barTop := fp.h - fp.sy(42)
	for y := fp.h - fp.sy(48); y <= fp.h-fp.sy(34); y++ {
		if y < 2 || y >= fp.h-2 {
			continue
		}
		sum, cnt := 0, 0
		for x := fp.sx(950); x <= fp.sx(1650); x += 16 {
			sum += fp.rgbDiff((y-2)*fp.w+x, (y+2)*fp.w+x)
			cnt++
		}
		avg := sum / max(1, cnt)
		if avg > bestStep {
			bestStep = avg
			barTop = y
		}
	}
	if bestStep < 14 {
		return db.GiveawayBox{}, false
	}

	// Confirm clock/date text pixels exist inside the bottom-right clock region.
	textPixels := 0
	for y := barTop + 4; y < fp.h-4; y += 2 {
		for x := fp.w - fp.sx(130); x < fp.w-fp.sx(20); x += 2 {
			if absInt(int(fp.luma[y*fp.w+x])-int(luma)) >= 65 {
				textPixels++
			}
		}
	}
	if textPixels < 25 {
		return db.GiveawayBox{}, false
	}

	w := fp.sx(150)
	return db.GiveawayBox{
		Kind:   "clock_text",
		X:      fp.w - w,
		Y:      barTop,
		W:      w,
		H:      fp.h - barTop,
		Reason: "Windows taskbar clock and date",
	}, true
}
