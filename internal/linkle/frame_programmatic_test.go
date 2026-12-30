package linkle

import (
	"image"
	"image/color"
	"math"
	"testing"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// --- Synthetic 1920x1080 frame builders (100% offline, deterministic) ---

func synthFillRect(img *image.RGBA, x, y, w, h int, c color.RGBA) {
	b := img.Bounds()
	x1 := max(b.Min.X, x)
	y1 := max(b.Min.Y, y)
	x2 := min(b.Max.X, x+w)
	y2 := min(b.Max.Y, y+h)
	for py := y1; py < y2; py++ {
		for px := x1; px < x2; px++ {
			img.SetRGBA(px, py, c)
		}
	}
}

// synthDrawWebcam renders a realistic textured webcam room + silhouette with crisp OBS edges.
func synthDrawWebcam(img *image.RGBA, x, y, w, h int) {
	for py := y; py < y+h; py++ {
		for px := x; px < x+w; px++ {
			lx, ly := px-x, py-y
			// Soft grey room wall gradient with slight natural texture
			wall := uint8(clampInt(135+(lx*30)/max(1, w)-(ly*20)/max(1, h)+((lx*7+ly*13)%9-4), 80, 195))
			c := color.RGBA{R: wall, G: wall, B: uint8(min(255, int(wall)+4)), A: 255}
			// Head/shoulders silhouette (skin + dark shirt + mic arm) for realistic variance & edges
			cx, cy := w*42/100, h*48/100
			dx, dy := lx-cx, ly-cy
			if dx*dx*2+dy*dy < (w/6)*(w/6) {
				// Face region (warm skin tone)
				c = color.RGBA{R: 192, G: 148, B: 124, A: 255}
			} else if ly > h*65/100 && lx > w*12/100 && lx < w*72/100 {
				// Dark shirt
				c = color.RGBA{R: 38, G: 42, B: 48, A: 255}
			} else if ly > h*60/100 && absInt(lx-(w*75/100+(ly-h*60/100)/2)) < 8 {
				// Boom mic arm
				c = color.RGBA{R: 28, G: 28, B: 30, A: 255}
			}
			img.SetRGBA(px, py, c)
		}
	}
}

// synthDrawVideoContent fills a rectangle with varied non-uniform video scene content.
func synthDrawVideoContent(img *image.RGBA, x, y, w, h int, darkScene bool) {
	for py := y; py < y+h; py++ {
		for px := x; px < x+w; px++ {
			lx, ly := px-x, py-y
			if darkScene {
				// Dark horror game / moody scene (organic curved contours, no synthetic straight grid lines)
				wave := int(16.0 * math.Sin(float64(lx)*0.017+float64(ly)*0.011))
				r := uint8(clampInt(30+wave+(lx*17+ly*31)%11, 10, 95))
				g := uint8(clampInt(36-wave/2+(lx*13+ly*23)%13, 12, 95))
				b := uint8(clampInt(54+wave+(lx*19+ly*7)%15, 18, 120))
				img.SetRGBA(px, py, color.RGBA{R: r, G: g, B: b, A: 255})
			} else {
				// Rich textured scene (sky + landscape + organic waves)
				wave := int(18.0 * math.Sin(float64(lx)*0.023-float64(ly)*0.015))
				r := uint8(clampInt(60+(lx*130)/max(1, w)+wave, 0, 235))
				g := uint8(clampInt(85+(ly*115)/max(1, h)-wave/2, 0, 235))
				b := uint8(clampInt(165-(ly*85)/max(1, h)+wave/3, 30, 225))
				img.SetRGBA(px, py, color.RGBA{R: r, G: g, B: b, A: 255})
			}
		}
	}
}

// synthDrawChrome renders realistic Chrome tab bar + address toolbar (Light or Dark mode, optional bookmarks bar).
func synthDrawChrome(img *image.RGBA, dark, bookmarksBar bool) {
	var tabC, barC, pillC, divC, txtC color.RGBA
	if dark {
		tabC = color.RGBA{32, 33, 36, 255}
		barC = color.RGBA{53, 54, 58, 255}
		pillC = color.RGBA{32, 33, 36, 255}
		divC = color.RGBA{70, 72, 76, 255}
		txtC = color.RGBA{220, 220, 220, 255}
	} else {
		tabC = color.RGBA{211, 227, 253, 255}
		barC = color.RGBA{255, 255, 255, 255}
		pillC = color.RGBA{237, 242, 250, 255}
		divC = color.RGBA{218, 220, 224, 255}
		txtC = color.RGBA{50, 50, 55, 255}
	}
	w := img.Bounds().Dx()
	synthFillRect(img, 0, 0, w, 40, tabC)
	synthFillRect(img, 0, 40, w, 2, divC)
	synthFillRect(img, 0, 42, w, 42, barC)
	// Address pill
	synthFillRect(img, 120, 48, 1200, 30, pillC)
	// URL text glyphs inside pill
	for x := 150; x < 380; x += 6 {
		synthFillRect(img, x, 58, 3, 10, txtC)
	}
	if bookmarksBar {
		synthFillRect(img, 0, 84, w, 34, barC)
		synthFillRect(img, 0, 118, w, 2, divC)
		// Bookmark icon
		synthFillRect(img, 16, 94, 14, 14, color.RGBA{120, 120, 120, 255})
	} else {
		synthFillRect(img, 0, 84, w, 2, divC)
	}
}

// synthDrawYTLogo draws the red YouTube play button (28x18 with white play triangle)
// and either "YouTube" (tall 'Y', 'T', 'b' ascenders -> ascRatio ~0.18) or
// "Premium" (tall 'P' + lowercase 'r e m i u m' -> ascRatio ~0.08).
func synthDrawYTLogo(img *image.RGBA, rx, ry int, dark, isPremium bool) {
	// Red rounded play icon 28x18
	synthFillRect(img, rx, ry, 28, 18, color.RGBA{255, 0, 0, 255})
	// White play triangle in center
	for dy := 4; dy <= 13; dy++ {
		half := 5 - absInt(dy-8)
		for dx := 11; dx <= 11+half*2; dx++ {
			img.SetRGBA(rx+dx, ry+dy, color.RGBA{255, 255, 255, 255})
		}
	}
	ink := color.RGBA{15, 15, 15, 255}
	if dark {
		ink = color.RGBA{245, 245, 245, 255}
	}

	wmX := rx + 31
	if !isPremium {
		// "YouTube" (~76px wide): tall 'Y' at left, tall 'T' at middle, tall 'b' at right.
		// Lowercase x-height body rows: ry+7..ry+16
		// Ascender rows: ry+1..ry+6
		drawStroke := func(x, yTop, yBot, w int) {
			synthFillRect(img, wmX+x, ry+yTop, w, yBot-yTop+1, ink)
		}
		drawStroke(2, 1, 16, 6)   // Y (tall)
		drawStroke(12, 7, 16, 7)  // o
		drawStroke(22, 7, 16, 7)  // u
		drawStroke(32, 1, 16, 10) // T (tall!)
		drawStroke(45, 7, 16, 7)  // u
		drawStroke(55, 1, 16, 8)  // b (tall!)
		drawStroke(66, 7, 16, 7)  // e
	} else {
		// "Premium" (~84px wide): tall 'P' at left ONLY, lowercase 'r e m i u m' after!
		drawStroke := func(x, yTop, yBot, w int) {
			synthFillRect(img, wmX+x, ry+yTop, w, yBot-yTop+1, ink)
		}
		drawStroke(2, 1, 16, 8)  // P (tall)
		drawStroke(13, 7, 16, 6) // r
		drawStroke(22, 7, 16, 8) // e
		drawStroke(33, 7, 16, 12) // m
		drawStroke(48, 7, 16, 4) // i stem
		drawStroke(48, 3, 4, 4)  // tiny i dot
		drawStroke(55, 7, 16, 9) // u
		drawStroke(67, 7, 16, 14) // m
	}
}

// synthDrawYTSidebar renders realistic stacked 168x94 recommended video cards on the right sidebar.
func synthDrawYTSidebar(img *image.RGBA, sidebarX, startY int, dark bool) {
	txtC := color.RGBA{30, 30, 30, 255}
	if dark {
		txtC = color.RGBA{225, 225, 225, 255}
	}
	for y := startY; y+94 < img.Bounds().Dy(); y += 106 {
		synthDrawVideoContent(img, sidebarX, y, 168, 94, false)
		// Title lines to the right of thumbnail
		synthFillRect(img, sidebarX+176, y+6, 180, 12, txtC)
		synthFillRect(img, sidebarX+176, y+24, 140, 10, txtC)
		synthFillRect(img, sidebarX+176, y+44, 100, 9, color.RGBA{120, 120, 120, 255})
	}
}

// synthDrawYTTitleRow draws the video title + channel avatar + Subscribe pill below the player.
func synthDrawYTTitleRow(img *image.RGBA, x, y int, dark bool) {
	txtC := color.RGBA{15, 15, 15, 255}
	pillC := color.RGBA{15, 15, 15, 255}
	if dark {
		txtC = color.RGBA{242, 242, 242, 255}
		pillC = color.RGBA{242, 242, 242, 255}
	}
	// Bold title text on left
	synthFillRect(img, x, y+16, 460, 18, txtC)
	// Channel avatar + name + Subscribe pill
	synthFillRect(img, x, y+48, 36, 36, color.RGBA{200, 50, 90, 255})
	synthFillRect(img, x+46, y+52, 110, 14, txtC)
	synthFillRect(img, x+180, y+50, 96, 32, pillC)
}

func synthRectIoU(a, b db.PixelRect) float64 {
	ra := image.Rect(a.X, a.Y, a.X+a.W, a.Y+a.H)
	rb := image.Rect(b.X, b.Y, b.X+b.W, b.Y+b.H)
	inter := ra.Intersect(rb)
	ia := inter.Dx() * inter.Dy()
	if ia <= 0 {
		return 0
	}
	ua := ra.Dx()*ra.Dy() + rb.Dx()*rb.Dy() - ia
	return float64(ia) / float64(ua)
}

func assertProgrammaticRendersClean(t *testing.T, img image.Image, fl *db.FrameLayout) {
	t.Helper()
	if _, err := RenderPlayerFrame(img, fl, LayoutRequirement{NeedLinkBox: fl.LinkBoxVisible, HideCamInFrame: true}); err != nil {
		t.Fatalf("RenderPlayerFrame failed on programmatic layout %+v: %v", fl, err)
	}
	if fl.CamVisible {
		if _, err := RenderCamCrop(img, fl); err != nil {
			t.Fatalf("RenderCamCrop failed on programmatic layout %+v: %v", fl, err)
		}
	}
	if fl.YTLogoVisible {
		if _, err := RenderYTLogoCrop(img, fl); err != nil {
			t.Fatalf("RenderYTLogoCrop failed on programmatic layout %+v: %v", fl, err)
		}
	}
}

func TestProgrammaticYouTubeDefaultLightAndDark(t *testing.T) {
	cases := []struct {
		name         string
		dark         bool
		bookmarksBar bool
		isPremium    bool
		playerRect   db.PixelRect
		sidebarX     int
		camRect      db.PixelRect
	}{
		{
			name:         "light_default_standard",
			dark:         false,
			bookmarksBar: false,
			isPremium:    false,
			playerRect:   db.PixelRect{X: 18, Y: 155, W: 1338, H: 752},
			sidebarX:     1380,
			camRect:      db.PixelRect{X: 1410, Y: 0, W: 510, H: 365},
		},
		{
			name:         "dark_default_premium",
			dark:         true,
			bookmarksBar: false,
			isPremium:    true,
			playerRect:   db.PixelRect{X: 18, Y: 155, W: 1338, H: 752},
			sidebarX:     1380,
			camRect:      db.PixelRect{X: 1410, Y: 0, W: 510, H: 365},
		},
		{
			name:         "light_bookmarks_bar",
			dark:         false,
			bookmarksBar: true,
			isPremium:    false,
			playerRect:   db.PixelRect{X: 32, Y: 190, W: 1410, H: 793},
			sidebarX:     1468,
			camRect:      db.PixelRect{X: 1440, Y: 0, W: 480, H: 346},
		},
		{
			name:         "light_pillarboxed_vertical",
			dark:         false,
			bookmarksBar: false,
			isPremium:    true,
			playerRect:   db.PixelRect{X: 380, Y: 156, W: 520, H: 820},
			sidebarX:     1380,
			camRect:      db.PixelRect{X: 1408, Y: 0, W: 512, H: 366},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bg := color.RGBA{255, 255, 255, 255}
			if tc.dark {
				bg = color.RGBA{15, 15, 15, 255}
			}
			img := coreSolidImage(1920, 1080, bg)
			synthDrawChrome(img, tc.dark, tc.bookmarksBar)
			logoY := 106
			if tc.bookmarksBar {
				logoY = 140
			}
			synthDrawYTLogo(img, 73, logoY, tc.dark, tc.isPremium)
			synthDrawVideoContent(img, tc.playerRect.X, tc.playerRect.Y, tc.playerRect.W, tc.playerRect.H, false)
			synthDrawYTTitleRow(img, 18, tc.playerRect.Y+tc.playerRect.H, tc.dark)
			synthDrawYTSidebar(img, tc.sidebarX, 370, tc.dark)
			synthDrawWebcam(img, tc.camRect.X, tc.camRect.Y, tc.camRect.W, tc.camRect.H)

			fl := AnalyzeFrameProgrammatic(img)
			if !IsProgrammaticLayout(fl) {
				t.Fatalf("expected IsProgrammaticLayout=true, got model=%q", fl.Model)
			}
			if !fl.YTLogoVisible || fl.YTLogoIsPremium != tc.isPremium {
				t.Fatalf("yt_logo=(vis=%t prem=%t), want (true, %t)", fl.YTLogoVisible, fl.YTLogoIsPremium, tc.isPremium)
			}
			if !fl.CamVisible {
				t.Fatalf("expected cam_visible=true")
			}
			if iou := synthRectIoU(fl.Cam, tc.camRect); iou < 0.90 {
				t.Fatalf("cam IoU = %.3f (%+v vs %+v), want >= 0.90", iou, fl.Cam, tc.camRect)
			}
			if !fl.LinkBoxVisible || fl.LinkBoxLayout != db.LinkBoxLayoutDefault {
				t.Fatalf("link_box=(vis=%t lay=%q), want (true, default)", fl.LinkBoxVisible, fl.LinkBoxLayout)
			}
			if iou := synthRectIoU(fl.LinkBox, tc.playerRect); iou < 0.90 {
				t.Fatalf("link_box IoU = %.3f (%+v vs %+v), want >= 0.90", iou, fl.LinkBox, tc.playerRect)
			}
			hasURLBar := false
			for _, g := range fl.Giveaways {
				if g.Kind == "url_bar" {
					hasURLBar = true
				}
			}
			if !hasURLBar {
				t.Fatalf("expected url_bar giveaway, got %+v", fl.Giveaways)
			}
			assertProgrammaticRendersClean(t, img, fl)
		})
	}
}

func TestProgrammaticYouTubeShortsAndTheater(t *testing.T) {
	// 1. Shorts layout
	t.Run("shorts_light", func(t *testing.T) {
		img := coreSolidImage(1920, 1080, color.RGBA{255, 255, 255, 255})
		synthDrawChrome(img, false, false)
		synthDrawYTLogo(img, 73, 106, false, true)
		// Left YouTube navigation rail x=0..220
		for y := 160; y < 900; y += 52 {
			synthFillRect(img, 24, y, 160, 18, color.RGBA{60, 60, 60, 255})
		}
		wantShorts := db.PixelRect{X: 740, Y: 152, W: 506, H: 892}
		synthDrawVideoContent(img, wantShorts.X, wantShorts.Y, wantShorts.W, wantShorts.H, false)
		wantCam := db.PixelRect{X: 1380, Y: 0, W: 540, H: 386}
		synthDrawWebcam(img, wantCam.X, wantCam.Y, wantCam.W, wantCam.H)

		fl := AnalyzeFrameProgrammatic(img)
		if !fl.LinkBoxVisible || fl.LinkBoxLayout != db.LinkBoxLayoutShorts {
			t.Fatalf("expected shorts layout, got vis=%t lay=%q box=%+v", fl.LinkBoxVisible, fl.LinkBoxLayout, fl.LinkBox)
		}
		if iou := synthRectIoU(fl.LinkBox, wantShorts); iou < 0.90 {
			t.Fatalf("shorts IoU = %.3f (%+v vs %+v), want >= 0.90", iou, fl.LinkBox, wantShorts)
		}
		if !fl.CamVisible || synthRectIoU(fl.Cam, wantCam) < 0.90 {
			t.Fatalf("shorts cam mismatch: %+v vs %+v", fl.Cam, wantCam)
		}
		assertProgrammaticRendersClean(t, img, fl)
	})

	// 2. Theater layout (Light & Dark mode)
	for _, dark := range []bool{false, true} {
		name := "theater_light"
		bg := color.RGBA{255, 255, 255, 255}
		if dark {
			name = "theater_dark"
			bg = color.RGBA{15, 15, 15, 255}
		}
		t.Run(name, func(t *testing.T) {
			img := coreSolidImage(1920, 1080, bg)
			synthDrawChrome(img, dark, false)
			synthDrawYTLogo(img, 73, 106, dark, false)
			// Full-width black theater stage y=150..870 with centered 16:9 video inside
			wantTheater := db.PixelRect{X: 0, Y: 150, W: 1920, H: 720}
			synthFillRect(img, wantTheater.X, wantTheater.Y, wantTheater.W, wantTheater.H, color.RGBA{0, 0, 0, 255})
			synthDrawVideoContent(img, 320, 150, 1280, 720, false)
			synthDrawYTTitleRow(img, 32, 872, dark)
			wantCam := db.PixelRect{X: 1410, Y: 0, W: 510, H: 365}
			synthDrawWebcam(img, wantCam.X, wantCam.Y, wantCam.W, wantCam.H)

			fl := AnalyzeFrameProgrammatic(img)
			if !fl.LinkBoxVisible || fl.LinkBoxLayout != db.LinkBoxLayoutTheater {
				t.Fatalf("expected theater layout, got vis=%t lay=%q box=%+v", fl.LinkBoxVisible, fl.LinkBoxLayout, fl.LinkBox)
			}
			if iou := synthRectIoU(fl.LinkBox, wantTheater); iou < 0.94 {
				t.Fatalf("theater IoU = %.3f (%+v vs %+v), want >= 0.94", iou, fl.LinkBox, wantTheater)
			}
			assertProgrammaticRendersClean(t, img, fl)
		})
	}
}

func TestProgrammaticFullscreenYouTubeAndTaskbar(t *testing.T) {
	// 1. Fullscreen YouTube with red progress bar + dark top title gradient
	t.Run("fullscreen_youtube", func(t *testing.T) {
		img := coreSolidImage(1920, 1080, color.RGBA{20, 25, 35, 255})
		synthDrawVideoContent(img, 0, 0, 1920, 1080, false)
		// Dark top gradient + white title
		synthFillRect(img, 0, 0, 1920, 68, color.RGBA{12, 12, 14, 255})
		for x := 40; x < 500; x += 10 {
			synthFillRect(img, x, 24, 6, 18, color.RGBA{240, 240, 240, 255})
		}
		// Bottom dark controls + YouTube red scrubber bar at y=1016..1020
		synthFillRect(img, 0, 1005, 1920, 75, color.RGBA{15, 15, 15, 255})
		synthFillRect(img, 24, 1016, 780, 4, color.RGBA{255, 0, 0, 255})
		synthFillRect(img, 804, 1016, 1090, 4, color.RGBA{110, 110, 110, 255})
		synthDrawWebcam(img, 1410, 0, 510, 365)

		fl := AnalyzeFrameProgrammatic(img)
		if !fl.LinkBoxVisible || fl.LinkBoxLayout != db.LinkBoxLayoutFullscreen {
			t.Fatalf("expected fullscreen YT layout, got vis=%t lay=%q", fl.LinkBoxVisible, fl.LinkBoxLayout)
		}
		if fl.LinkBox != (db.PixelRect{X: 0, Y: 0, W: 1920, H: 1080}) {
			t.Fatalf("unexpected fullscreen box: %+v", fl.LinkBox)
		}
		hasTitle := false
		for _, g := range fl.Giveaways {
			if g.Kind == "yt_title" {
				hasTitle = true
			}
		}
		if !hasTitle {
			t.Fatalf("expected fullscreen yt_title giveaway, got %+v", fl.Giveaways)
		}
		assertProgrammaticRendersClean(t, img, fl)
	})

	// 2. Gameplay with Windows taskbar at bottom -> detects clock_text giveaway
	t.Run("windows_taskbar_clock", func(t *testing.T) {
		img := coreSolidImage(1920, 1080, color.RGBA{30, 35, 45, 255})
		synthDrawVideoContent(img, 0, 0, 1920, 1038, false)
		// Dark Windows 11 taskbar y=1038..1080
		synthFillRect(img, 0, 1038, 1920, 42, color.RGBA{28, 30, 34, 255})
		// Clock/date white text at bottom-right x=1800..1890
		for x := 1805; x < 1885; x += 6 {
			synthFillRect(img, x, 1046, 3, 10, color.RGBA{235, 235, 235, 255})
			synthFillRect(img, x, 1060, 3, 10, color.RGBA{235, 235, 235, 255})
		}
		synthDrawWebcam(img, 1410, 0, 510, 365)

		fl := AnalyzeFrameProgrammatic(img)
		hasClock := false
		for _, g := range fl.Giveaways {
			if g.Kind == "clock_text" {
				hasClock = true
			}
		}
		if !hasClock {
			t.Fatalf("expected clock_text giveaway for Windows taskbar, got %+v", fl.Giveaways)
		}
		assertProgrammaticRendersClean(t, img, fl)
	})
}

func TestProgrammaticGameplayAllCamPositionsAndNoCam(t *testing.T) {
	positions := []struct {
		name string
		cam  db.PixelRect
	}{
		{"TR", db.PixelRect{X: 1410, Y: 0, W: 510, H: 365}},
		{"TL", db.PixelRect{X: 0, Y: 0, W: 520, H: 350}},
		{"BL", db.PixelRect{X: 0, Y: 734, W: 480, H: 346}},
		{"BR", db.PixelRect{X: 1440, Y: 730, W: 480, H: 350}},
		{"left_mid_terraria", db.PixelRect{X: 0, Y: 585, W: 500, H: 390}},
	}
	for _, tc := range positions {
		t.Run("gameplay_"+tc.name, func(t *testing.T) {
			img := coreSolidImage(1920, 1080, color.RGBA{18, 22, 30, 255})
			synthDrawVideoContent(img, 0, 0, 1920, 1080, true)
			synthDrawWebcam(img, tc.cam.X, tc.cam.Y, tc.cam.W, tc.cam.H)

			fl := AnalyzeFrameProgrammatic(img)
			if fl.LinkBoxVisible || fl.LinkBoxLayout != db.LinkBoxLayoutNone || fl.YTLogoVisible {
				t.Fatalf("gameplay frame falsely detected YouTube: lb=%t/%s yt=%t", fl.LinkBoxVisible, fl.LinkBoxLayout, fl.YTLogoVisible)
			}
			if !fl.CamVisible {
				t.Fatalf("expected cam_visible=true for %s", tc.name)
			}
			if iou := synthRectIoU(fl.Cam, tc.cam); iou < 0.90 {
				t.Fatalf("cam %s IoU = %.3f (%+v vs %+v), want >= 0.90", tc.name, iou, fl.Cam, tc.cam)
			}
			assertProgrammaticRendersClean(t, img, fl)
		})
	}

	// No-cam Twitch commercial break smooth purple-cyan gradient
	t.Run("no_cam_commercial_slate", func(t *testing.T) {
		img := image.NewRGBA(image.Rect(0, 0, 1920, 1080))
		for y := 0; y < 1080; y++ {
			for x := 0; x < 1920; x++ {
				u := float64(x) / 1920.0
				v := float64(y) / 1080.0
				r := uint8(math.Round(120*(1-u) + 30*u))
				g := uint8(math.Round(20 + 160*u*(1-v)))
				b := uint8(math.Round(180 + 60*v))
				img.SetRGBA(x, y, color.RGBA{R: r, G: g, B: b, A: 255})
			}
		}
		fl := AnalyzeFrameProgrammatic(img)
		if fl.CamVisible || fl.LinkBoxVisible || fl.YTLogoVisible {
			t.Fatalf("commercial slate should detect nothing, got cam=%t lb=%t yt=%t", fl.CamVisible, fl.LinkBoxVisible, fl.YTLogoVisible)
		}
	})
}

func TestProgrammaticScaled720pFrame(t *testing.T) {
	// Verify proportional scaling works cleanly at 1280x720 too.
	img := coreSolidImage(1280, 720, color.RGBA{255, 255, 255, 255})
	// Draw scaled Chrome + YT logo + video + TR cam
	synthFillRect(img, 0, 0, 1280, 27, color.RGBA{211, 227, 253, 255})
	synthFillRect(img, 0, 27, 1280, 2, color.RGBA{218, 220, 224, 255})
	synthFillRect(img, 0, 29, 1280, 28, color.RGBA{255, 255, 255, 255})
	synthFillRect(img, 80, 32, 800, 20, color.RGBA{237, 242, 250, 255})
	synthFillRect(img, 0, 57, 1280, 2, color.RGBA{218, 220, 224, 255})
	// Scaled YT logo at (49, 71): red 19x12 + white triangle + dark wordmark
	synthFillRect(img, 49, 71, 19, 12, color.RGBA{255, 0, 0, 255})
	synthFillRect(img, 56, 74, 5, 6, color.RGBA{255, 255, 255, 255})
	synthFillRect(img, 71, 72, 50, 10, color.RGBA{15, 15, 15, 255})
	// Video player [12, 104, 892, 502] + title + sidebar + cam [940, 0, 340, 244]
	wantPlayer := db.PixelRect{X: 12, Y: 104, W: 892, H: 502}
	synthDrawVideoContent(img, wantPlayer.X, wantPlayer.Y, wantPlayer.W, wantPlayer.H, false)
	synthFillRect(img, 12, 616, 300, 12, color.RGBA{20, 20, 20, 255})
	synthFillRect(img, 12, 636, 80, 20, color.RGBA{20, 20, 20, 255})
	for y := 260; y+60 < 720; y += 72 {
		synthDrawVideoContent(img, 920, y, 112, 60, false)
	}
	wantCam := db.PixelRect{X: 940, Y: 0, W: 340, H: 244}
	synthDrawWebcam(img, wantCam.X, wantCam.Y, wantCam.W, wantCam.H)

	fl := AnalyzeFrameProgrammatic(img)
	if !fl.YTLogoVisible || !fl.CamVisible || !fl.LinkBoxVisible || fl.LinkBoxLayout != db.LinkBoxLayoutDefault {
		t.Fatalf("720p detection incomplete: yt=%t cam=%t lb=%t/%s", fl.YTLogoVisible, fl.CamVisible, fl.LinkBoxVisible, fl.LinkBoxLayout)
	}
	if iou := synthRectIoU(fl.LinkBox, wantPlayer); iou < 0.85 {
		t.Fatalf("720p link_box IoU = %.3f (%+v vs %+v)", iou, fl.LinkBox, wantPlayer)
	}
	if iou := synthRectIoU(fl.Cam, wantCam); iou < 0.85 {
		t.Fatalf("720p cam IoU = %.3f (%+v vs %+v)", iou, fl.Cam, wantCam)
	}
}
