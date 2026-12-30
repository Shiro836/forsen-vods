package linkle

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

// VisionPriority controls admission order in VisionGate. Interactive player
// requests preempt background round pre-warming.
type VisionPriority int

const (
	VisionPriorityLow  VisionPriority = 0
	VisionPriorityHigh VisionPriority = 1
)

type visionPriorityCtxKey struct{}

// ContextWithVisionPriority annotates ctx with the desired VisionGate priority.
func ContextWithVisionPriority(ctx context.Context, p VisionPriority) context.Context {
	return context.WithValue(ctx, visionPriorityCtxKey{}, p)
}

// VisionPriorityFromContext returns the VisionGate priority stored in ctx (defaults to high).
func VisionPriorityFromContext(ctx context.Context) VisionPriority {
	if ctx == nil {
		return VisionPriorityHigh
	}
	if p, ok := ctx.Value(visionPriorityCtxKey{}).(VisionPriority); ok {
		return p
	}
	return VisionPriorityHigh
}

// VisionGate is a 2-priority dynamic concurrency gate protecting the local Vision LLM.
// Capacity is 1 while a live stream is recording and 2 offline; high-priority waiters
// always preempt low-priority waiters.
type VisionGate struct {
	mu              sync.Mutex
	inFlight        int
	offlineCap      int
	isLiveRecording func() bool
	highWaiters     []chan struct{}
	lowWaiters      []chan struct{}
}

// NewVisionGate constructs a VisionGate with dynamic live (1) vs offline (2) capacity.
func NewVisionGate(isLiveRecording func() bool) *VisionGate {
	return &VisionGate{
		offlineCap:      2,
		isLiveRecording: isLiveRecording,
	}
}

func (g *VisionGate) currentCapLocked() int {
	if g.isLiveRecording != nil && g.isLiveRecording() {
		return 1
	}
	if g.offlineCap <= 0 {
		return 2
	}
	return g.offlineCap
}

// IsBusy reports whether all VisionGate slots are currently occupied.
func (g *VisionGate) IsBusy() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.inFlight >= g.currentCapLocked()
}

// Acquire waits for a Vision slot honoring priority and timeout. Returns ErrVisionBusy
// when the wait timeout elapses before a slot becomes available.
func (g *VisionGate) Acquire(ctx context.Context, priority VisionPriority, timeout time.Duration) (func(), error) {
	if g == nil {
		return func() {}, nil
	}
	if timeout <= 0 {
		timeout = 25 * time.Second
	}

	g.mu.Lock()
	capNow := g.currentCapLocked()
	canTake := g.inFlight < capNow && (priority == VisionPriorityHigh || len(g.highWaiters) == 0)
	if canTake {
		g.inFlight++
		g.mu.Unlock()
		return g.releaseOnce(), nil
	}

	waiter := make(chan struct{})
	if priority == VisionPriorityHigh {
		g.highWaiters = append(g.highWaiters, waiter)
	} else {
		g.lowWaiters = append(g.lowWaiters, waiter)
	}
	g.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-waiter:
		return g.releaseOnce(), nil
	case <-timer.C:
		if g.cancelWaiter(waiter, priority) {
			return nil, ErrVisionBusy
		}
		// Granted concurrently right before lock; release immediately to avoid leaking the slot.
		g.release()
		return nil, ErrVisionBusy
	case <-ctx.Done():
		if g.cancelWaiter(waiter, priority) {
			return nil, ctx.Err()
		}
		g.release()
		return nil, ctx.Err()
	}
}

func (g *VisionGate) cancelWaiter(target chan struct{}, priority VisionPriority) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	list := &g.lowWaiters
	if priority == VisionPriorityHigh {
		list = &g.highWaiters
	}
	for i, ch := range *list {
		if ch == target {
			*list = append((*list)[:i], (*list)[i+1:]...)
			return true
		}
	}
	return false
}

func (g *VisionGate) releaseOnce() func() {
	var once sync.Once
	return func() {
		once.Do(g.release)
	}
}

func (g *VisionGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.inFlight > 0 {
		g.inFlight--
	}
	capNow := g.currentCapLocked()
	for g.inFlight < capNow {
		var next chan struct{}
		if len(g.highWaiters) > 0 {
			next = g.highWaiters[0]
			g.highWaiters = g.highWaiters[1:]
		} else if len(g.lowWaiters) > 0 {
			next = g.lowWaiters[0]
			g.lowWaiters = g.lowWaiters[1:]
		} else {
			break
		}
		g.inFlight++
		close(next)
	}
}

// VisionFrameConfig configures VisionFrameAnalyzer.
type VisionFrameConfig struct {
	BaseURL         string
	Model           string
	APIKey          string
	DisableThinking bool
	HTTPClient      *http.Client
	AcquireTimeout  time.Duration
	IsLiveRecording func() bool
	Gate            *VisionGate
	Logger          *slog.Logger
}

// VisionFrameAnalyzer implements FrameAnalyzer against an OpenAI-compatible Vision LLM
// (llama-server / Qwen3.5-VL) using strict json_schema output on native 1080p JPEGs.
type VisionFrameAnalyzer struct {
	baseURL         string
	model           string
	apiKey          string
	disableThinking bool
	httpClient      *http.Client
	acquireTimeout  time.Duration
	gate            *VisionGate
	logger          *slog.Logger
}

var _ FrameAnalyzer = (*VisionFrameAnalyzer)(nil)

// NewVisionFrameAnalyzer constructs a VisionFrameAnalyzer.
func NewVisionFrameAnalyzer(cfg VisionFrameConfig) *VisionFrameAnalyzer {
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 60 * time.Second}
	}
	timeout := cfg.AcquireTimeout
	if timeout <= 0 {
		timeout = 25 * time.Second
	}
	gate := cfg.Gate
	if gate == nil {
		gate = NewVisionGate(cfg.IsLiveRecording)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &VisionFrameAnalyzer{
		baseURL:         strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/"),
		model:           strings.TrimSpace(cfg.Model),
		apiKey:          strings.TrimSpace(cfg.APIKey),
		disableThinking: cfg.DisableThinking,
		httpClient:      hc,
		acquireTimeout:  timeout,
		gate:            gate,
		logger:          logger,
	}
}

// Gate returns the underlying VisionGate for shared coordination or inspection.
func (v *VisionFrameAnalyzer) Gate() *VisionGate {
	if v == nil {
		return nil
	}
	return v.gate
}

type frameVisionRequest struct {
	Model              string                  `json:"model"`
	Temperature        float64                 `json:"temperature"`
	ChatTemplateKwargs map[string]any          `json:"chat_template_kwargs,omitempty"`
	ResponseFormat     frameVisionRespFormat   `json:"response_format"`
	Messages           []frameVisionMessage    `json:"messages"`
}

type frameVisionRespFormat struct {
	Type       string                `json:"type"`
	JSONSchema frameVisionJSONSchema `json:"json_schema"`
}

type frameVisionJSONSchema struct {
	Name   string         `json:"name"`
	Strict bool           `json:"strict"`
	Schema map[string]any `json:"schema"`
}

type frameVisionMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

type frameVisionContentPart struct {
	Type     string               `json:"type"`
	Text     string               `json:"text,omitempty"`
	ImageURL *frameVisionImageURL `json:"image_url,omitempty"`
}

type frameVisionImageURL struct {
	URL string `json:"url"`
}

type frameVisionResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
}

type frameLayoutWire struct {
	CamVisible      bool               `json:"cam_visible"`
	CamBox1000      []int              `json:"cam_box_1000"`
	LinkBoxVisible  bool               `json:"link_box_visible"`
	LinkBoxLayout   string             `json:"link_box_layout"`
	LinkBox1000     []int              `json:"link_box_1000"`
	YTLogoVisible   bool               `json:"yt_logo_visible"`
	YTLogoIsPremium bool               `json:"yt_logo_is_premium"`
	YTLogoBox1000   []int              `json:"yt_logo_box_1000"`
	Giveaways       []giveawayBoxWire  `json:"giveaways"`
}

type giveawayBoxWire struct {
	Kind    string `json:"kind"`
	Box1000 []int  `json:"box_1000"`
	Reason  string `json:"reason"`
}

func box1000Schema() map[string]any {
	return map[string]any{
		"type":     "array",
		"minItems": 4,
		"maxItems": 4,
		"items": map[string]any{
			"type":    "integer",
			"minimum": 0,
			"maximum": 1000,
		},
	}
}

var frameLayoutResponseFormat = frameVisionRespFormat{
	Type: "json_schema",
	JSONSchema: frameVisionJSONSchema{
		Name:   "linkle_frame_layout",
		Strict: true,
		Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"cam_visible":        map[string]any{"type": "boolean"},
				"cam_box_1000":       box1000Schema(),
				"link_box_visible":   map[string]any{"type": "boolean"},
				"link_box_layout":    map[string]any{"type": "string", "enum": []string{db.LinkBoxLayoutNone, db.LinkBoxLayoutDefault, db.LinkBoxLayoutShorts, db.LinkBoxLayoutTheater, db.LinkBoxLayoutFullscreen}},
				"link_box_1000":      box1000Schema(),
				"yt_logo_visible":    map[string]any{"type": "boolean"},
				"yt_logo_is_premium": map[string]any{"type": "boolean"},
				"yt_logo_box_1000":   box1000Schema(),
				"giveaways": map[string]any{
					"type": "array",
					"items": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"kind":     map[string]any{"type": "string", "enum": []string{"date_text", "clock_text", "url_bar", "yt_title", "yt_channel", "alert_overlay", "game_hud", "other"}},
							"box_1000": box1000Schema(),
							"reason":   map[string]any{"type": "string"},
						},
						"required":             []string{"kind", "box_1000", "reason"},
						"additionalProperties": false,
					},
				},
			},
			"required": []string{
				"cam_visible", "cam_box_1000",
				"link_box_visible", "link_box_layout", "link_box_1000",
				"yt_logo_visible", "yt_logo_is_premium", "yt_logo_box_1000",
				"giveaways",
			},
			"additionalProperties": false,
		},
	},
}

const frameLayoutSystemPrompt = `Analyze this 1920x1080 Twitch stream frame and return tight bounding boxes using normalized 0..1000 [x1, y1, x2, y2] coordinates.
1. cam_visible / cam_box_1000: Forsen's webcam overlay rectangle (tight around the camera feed). Return [0,0,0,0] if hidden.
2. link_box_visible / link_box_layout / link_box_1000: The active YouTube video player viewport ONLY (exclude YouTube title, channel, comments, sidebar, and browser chrome). Layout is one of none, default, shorts, theater, fullscreen. Return link_box_visible=false, link_box_layout="none", [0,0,0,0] if not watching a YouTube video.
3. yt_logo_visible / yt_logo_is_premium / yt_logo_box_1000: The YouTube masthead logo inside the web page header (below the browser address bar, y around 80..260px, x <= 400px — NEVER the tiny Chrome browser tab favicon at the very top). Set yt_logo_is_premium=true if it says "Premium" or "SE" Premium wordmark.
4. giveaways: Every visible element that leaks the broadcast date, exact year, game build date (e.g. CS2 bottom-left build date), desktop/game clock, browser address bar (kind="url_bar"), YouTube video title/channel text (kind="yt_title"/"yt_channel"), or TTS/sub/follow alert overlay (kind="alert_overlay"). Keep every box tight around the text or overlay.`

// AnalyzeFrame sends the native-resolution JPEG directly to the Vision LLM and returns
// a normalized FrameLayout with degenerate boxes dropped and Chrome tab favicons rejected.
func (v *VisionFrameAnalyzer) AnalyzeFrame(ctx context.Context, jpegBytes []byte, width, height int) (*db.FrameLayout, error) {
	if v == nil || v.baseURL == "" {
		return nil, ErrVisionUnavailable
	}
	if len(jpegBytes) == 0 {
		return nil, fmt.Errorf("linkle: vision frame jpeg is empty")
	}
	if width <= 0 {
		width = 1920
	}
	if height <= 0 {
		height = 1080
	}

	release, err := v.gate.Acquire(ctx, VisionPriorityFromContext(ctx), v.acquireTimeout)
	if err != nil {
		return nil, err
	}
	defer release()

	dataURL := "data:image/jpeg;base64," + base64.StdEncoding.EncodeToString(jpegBytes)
	reqBody := frameVisionRequest{
		Model:          v.model,
		Temperature:    0,
		ResponseFormat: frameLayoutResponseFormat,
		Messages: []frameVisionMessage{
			{
				Role: "user",
				Content: []frameVisionContentPart{
					{Type: "text", Text: frameLayoutSystemPrompt},
					{Type: "image_url", ImageURL: &frameVisionImageURL{URL: dataURL}},
				},
			},
		},
	}
	if v.disableThinking {
		reqBody.ChatTemplateKwargs = map[string]any{"enable_thinking": false}
	}

	payload, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("linkle: marshal vision frame request: %w", err)
	}

	reqStart := time.Now()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, v.baseURL+"/chat/completions", bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("linkle: build vision frame request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if v.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+v.apiKey)
	}

	resp, err := v.httpClient.Do(httpReq)
	metrics.VisionRequestDurationSeconds.WithLabelValues("frame_layout").Observe(time.Since(reqStart).Seconds())
	if err != nil {
		metrics.VisionRequestsTotal.WithLabelValues("frame_layout", "error").Inc()
		return nil, fmt.Errorf("linkle: vision frame request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		metrics.VisionRequestsTotal.WithLabelValues("frame_layout", "error").Inc()
		return nil, fmt.Errorf("linkle: read vision frame response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		metrics.VisionRequestsTotal.WithLabelValues("frame_layout", "error").Inc()
		snippet := strings.TrimSpace(string(body))
		if len(snippet) > 200 {
			snippet = snippet[:200]
		}
		return nil, fmt.Errorf("linkle: vision frame endpoint status %d: %s", resp.StatusCode, snippet)
	}

	var chatResp frameVisionResponse
	if err := json.Unmarshal(body, &chatResp); err != nil {
		metrics.VisionRequestsTotal.WithLabelValues("frame_layout", "error").Inc()
		return nil, fmt.Errorf("linkle: decode vision frame envelope: %w", err)
	}
	if len(chatResp.Choices) == 0 || strings.TrimSpace(chatResp.Choices[0].Message.Content) == "" {
		metrics.VisionRequestsTotal.WithLabelValues("frame_layout", "error").Inc()
		return nil, fmt.Errorf("linkle: vision frame response empty")
	}

	var wire frameLayoutWire
	if err := json.Unmarshal([]byte(strings.TrimSpace(chatResp.Choices[0].Message.Content)), &wire); err != nil {
		metrics.VisionRequestsTotal.WithLabelValues("frame_layout", "error").Inc()
		return nil, fmt.Errorf("linkle: decode vision frame json: %w", err)
	}
	metrics.VisionRequestsTotal.WithLabelValues("frame_layout", "ok").Inc()

	return normalizeFrameLayoutWire(wire, width, height, v.model), nil
}

// NormalizeBox1000 clamps [x1, y1, x2, y2] to [0, 1000], rejects degenerate boxes
// (width or height < 4 in normalized or pixel space), and scales to frameW x frameH pixels.
func NormalizeBox1000(box []int, frameW, frameH int) (db.PixelRect, bool) {
	if len(box) != 4 || frameW <= 0 || frameH <= 0 {
		return db.PixelRect{}, false
	}
	clamp1000 := func(v int) int {
		if v < 0 {
			return 0
		}
		if v > 1000 {
			return 1000
		}
		return v
	}
	x1 := clamp1000(box[0])
	y1 := clamp1000(box[1])
	x2 := clamp1000(box[2])
	y2 := clamp1000(box[3])
	if x2-x1 < 4 || y2-y1 < 4 {
		return db.PixelRect{}, false
	}

	px1 := int(math.Round(float64(x1) * float64(frameW) / 1000.0))
	py1 := int(math.Round(float64(y1) * float64(frameH) / 1000.0))
	px2 := int(math.Round(float64(x2) * float64(frameW) / 1000.0))
	py2 := int(math.Round(float64(y2) * float64(frameH) / 1000.0))

	if px1 < 0 {
		px1 = 0
	}
	if py1 < 0 {
		py1 = 0
	}
	if px2 > frameW {
		px2 = frameW
	}
	if py2 > frameH {
		py2 = frameH
	}
	w := px2 - px1
	h := py2 - py1
	if w < 4 || h < 4 {
		return db.PixelRect{}, false
	}
	return db.PixelRect{X: px1, Y: py1, W: w, H: h}, true
}

// IsValidYTLogoRect enforces the Chrome tab favicon trap guard: the YouTube masthead
// logo must sit inside the web page header band (80 <= y <= 260, x <= 400 at 1080p).
func IsValidYTLogoRect(r db.PixelRect, frameW, frameH int) bool {
	if r.W < 4 || r.H < 4 || frameW <= 0 || frameH <= 0 {
		return false
	}
	minY := int(math.Round(80.0 * float64(frameH) / 1080.0))
	maxY := int(math.Round(260.0 * float64(frameH) / 1080.0))
	maxX := int(math.Round(400.0 * float64(frameW) / 1920.0))
	return r.Y >= minY && r.Y <= maxY && r.X <= maxX
}

func normalizeFrameLayoutWire(wire frameLayoutWire, width, height int, model string) *db.FrameLayout {
	fl := &db.FrameLayout{
		FrameWidth:    width,
		FrameHeight:   height,
		LinkBoxLayout: db.LinkBoxLayoutNone,
		Giveaways:     []db.GiveawayBox{},
		Model:         model,
		AnalyzedAt:    time.Now().UTC(),
	}

	if wire.CamVisible {
		if r, ok := NormalizeBox1000(wire.CamBox1000, width, height); ok {
			fl.CamVisible = true
			fl.Cam = r
		}
	}

	if wire.LinkBoxVisible {
		if r, ok := NormalizeBox1000(wire.LinkBox1000, width, height); ok {
			fl.LinkBoxVisible = true
			fl.LinkBox = r
			switch strings.ToLower(strings.TrimSpace(wire.LinkBoxLayout)) {
			case db.LinkBoxLayoutDefault, db.LinkBoxLayoutShorts, db.LinkBoxLayoutTheater, db.LinkBoxLayoutFullscreen:
				fl.LinkBoxLayout = strings.ToLower(strings.TrimSpace(wire.LinkBoxLayout))
			default:
				fl.LinkBoxLayout = db.LinkBoxLayoutDefault
			}
		}
	}

	if wire.YTLogoVisible {
		if r, ok := NormalizeBox1000(wire.YTLogoBox1000, width, height); ok && IsValidYTLogoRect(r, width, height) {
			fl.YTLogoVisible = true
			fl.YTLogoIsPremium = wire.YTLogoIsPremium
			fl.YTLogo = r
		}
	}

	for _, g := range wire.Giveaways {
		r, ok := NormalizeBox1000(g.Box1000, width, height)
		if !ok {
			continue
		}
		kind := strings.TrimSpace(g.Kind)
		if kind == "" {
			kind = "other"
		}
		fl.Giveaways = append(fl.Giveaways, db.GiveawayBox{
			Kind:   kind,
			X:      r.X,
			Y:      r.Y,
			W:      r.W,
			H:      r.H,
			Reason: strings.TrimSpace(g.Reason),
		})
	}

	return fl
}
