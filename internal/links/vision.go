package links

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

// VisionStripRow holds structured YouTube address-bar and tab-title data extracted
// by an OpenAI-compatible Vision LLM for one row of a browser top-chrome contact sheet.
type VisionStripRow struct {
	Idx        int    `json:"idx"`
	IsYouTube  bool   `json:"is_youtube"`
	Obstructed bool   `json:"obstructed"`
	YouTubeID  string `json:"youtube_id"`
	StartSec   int    `json:"start_sec"`
	TabTitle   string `json:"tab_title"`
	// invalidID is set by normalizeVisionStripRow when the model reported
	// is_youtube=true with a non-11-char ID, signaling multi-row batch callers
	// to re-inspect that single strip at full 1-row resolution.
	invalidID bool
}

// VisionFrameMeta holds structured YouTube watch-page metadata extracted from a VOD frame
// by an OpenAI-compatible Vision LLM.
type VisionFrameMeta struct {
	YouTubeID      string `json:"youtube_id"`
	TitlePresent   bool   `json:"title_present"`
	Title          string `json:"title"`
	ChannelName    string `json:"channel_name"`
	NotYouTubePage bool   `json:"-"`
}

// VisionExtractor reads browser top-chrome contact sheets and unavailable-video frames
// via an OpenAI-compatible Vision LLM. Defined as a narrow consumer-side interface so
// tests can provide clean hand-written fakes.
type VisionExtractor interface {
	ExtractYouTubeStrips(ctx context.Context, contactSheetPNG []byte, rowCount int) ([]VisionStripRow, error)
	ExtractYouTubeFrameMeta(ctx context.Context, frameJPEG []byte, tabTitleHint string) (*VisionFrameMeta, error)
}

// VisionClientConfig configures an OpenAI-compatible Vision LLM client (e.g. llama-server).
type VisionClientConfig struct {
	BaseURL         string
	Model           string
	APIKey          string
	DisableThinking bool
	HTTPClient      *http.Client
}

// VisionClient calls an OpenAI-compatible /chat/completions endpoint with strict json_schema
// structured output to extract YouTube watch-page metadata from frames.
type VisionClient struct {
	baseURL         string
	model           string
	apiKey          string
	disableThinking bool
	httpClient      *http.Client
}

// NewVisionClient constructs a VisionClient for an OpenAI-compatible Vision LLM server.
func NewVisionClient(cfg VisionClientConfig) *VisionClient {
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 60 * time.Second}
	}
	return &VisionClient{
		baseURL:         strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/"),
		model:           strings.TrimSpace(cfg.Model),
		apiKey:          strings.TrimSpace(cfg.APIKey),
		disableThinking: cfg.DisableThinking,
		httpClient:      hc,
	}
}

type visionChatRequest struct {
	Model              string           `json:"model"`
	Temperature        float64          `json:"temperature"`
	ChatTemplateKwargs map[string]any   `json:"chat_template_kwargs,omitempty"`
	ResponseFormat     visionRespFormat `json:"response_format"`
	Messages           []visionChatMsg  `json:"messages"`
}

type visionRespFormat struct {
	Type       string           `json:"type"`
	JSONSchema visionJSONSchema `json:"json_schema"`
}

type visionJSONSchema struct {
	Name   string         `json:"name"`
	Strict bool           `json:"strict"`
	Schema map[string]any `json:"schema"`
}

type visionChatMsg struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

type visionContentPart struct {
	Type     string          `json:"type"`
	Text     string          `json:"text,omitempty"`
	ImageURL *visionImageURL `json:"image_url,omitempty"`
}

type visionImageURL struct {
	URL string `json:"url"`
}

type visionChatResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
}

type visionStripRowWire struct {
	Idx            int      `json:"idx"`
	IsYouTube      bool     `json:"is_youtube"`
	Obstructed     bool     `json:"obstructed"`
	YouTubeIDChars []string `json:"youtube_id_chars"`
	YouTubeID      string   `json:"youtube_id"`
	StartSec       int      `json:"start_sec"`
	TabTitle       string   `json:"tab_title"`
}

type visionStripsResponse struct {
	Rows []visionStripRowWire `json:"rows"`
}

type visionFrameMetaWire struct {
	IsYouTubePage  *bool    `json:"is_youtube_page"`
	YouTubeIDChars []string `json:"youtube_id_chars"`
	YouTubeID      string   `json:"youtube_id"`
	TitlePresent   bool     `json:"title_present"`
	Title          string   `json:"title"`
	ChannelName    string   `json:"channel_name"`
}

// One Base64URL character per array element forces character-by-character decoding,
// preventing BPE multi-character chunking from dropping or spacing random YouTube ID characters.
const youtubeIDCharSchemaPattern = `^[A-Za-z0-9_-]$`

func youtubeIDCharsSchema() map[string]any {
	return map[string]any{
		"type":     "array",
		"maxItems": 11,
		"items": map[string]any{
			"type":    "string",
			"pattern": youtubeIDCharSchemaPattern,
		},
	}
}

func buildBatchYouTubeStripsResponseFormat(rowCount int) visionRespFormat {
	return visionRespFormat{
		Type: "json_schema",
		JSONSchema: visionJSONSchema{
			Name:   "batch_youtube_strips",
			Strict: true,
			Schema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"rows": map[string]any{
						"type":     "array",
						"minItems": rowCount,
						"maxItems": rowCount,
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"idx":              map[string]any{"type": "integer", "minimum": 0, "maximum": rowCount - 1},
								"is_youtube":       map[string]any{"type": "boolean"},
								"obstructed":       map[string]any{"type": "boolean"},
								"youtube_id_chars": youtubeIDCharsSchema(),
								"start_sec":        map[string]any{"type": "integer", "minimum": 0},
								"tab_title":        map[string]any{"type": "string"},
							},
							"required":             []string{"idx", "is_youtube", "obstructed", "youtube_id_chars", "start_sec", "tab_title"},
							"additionalProperties": false,
						},
					},
				},
				"required":             []string{"rows"},
				"additionalProperties": false,
			},
		},
	}
}

var youtubeFrameMetadataResponseFormat = visionRespFormat{
	Type: "json_schema",
	JSONSchema: visionJSONSchema{
		Name:   "youtube_frame_metadata",
		Strict: true,
		Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"is_youtube_page":  map[string]any{"type": "boolean"},
				"youtube_id_chars": youtubeIDCharsSchema(),
				"title_present":    map[string]any{"type": "boolean"},
				"title":            map[string]any{"type": "string"},
				"channel_name":     map[string]any{"type": "string"},
			},
			"required":             []string{"is_youtube_page", "youtube_id_chars", "title_present", "title", "channel_name"},
			"additionalProperties": false,
		},
	},
}

// ExtractYouTubeStrips sends a raw-1x contact-sheet PNG (1..8 vertically stacked browser
// top-chrome strips) as an inline base64 data URL to <BaseURL>/chat/completions and returns
// normalized per-row YouTube detections.
func (c *VisionClient) ExtractYouTubeStrips(ctx context.Context, contactSheetPNG []byte, rowCount int) ([]VisionStripRow, error) {
	if c == nil || c.baseURL == "" {
		return nil, fmt.Errorf("links: vision client base URL is empty")
	}
	if len(contactSheetPNG) == 0 {
		return nil, fmt.Errorf("links: vision contact sheet PNG is empty")
	}
	if rowCount < 1 {
		return nil, fmt.Errorf("links: vision strip rowCount must be >= 1, got %d", rowCount)
	}

	var prompt string
	if rowCount == 1 {
		prompt = `Read this single browser top-chrome strip (labeled 0 in yellow on the left). Read its browser address bar and active tab title and return 1 row with idx=0. If it shows a YouTube video page (youtube.com/watch?v=<id>, youtu.be/<id>, or youtube.com/shorts/<id>), set is_youtube=true, obstructed=false, youtube_id_chars to the exact 11 case-sensitive characters of the video ID (one character per array element), start_sec to the integer seconds from the t= or start= query parameter (or 0 if absent), and tab_title to the visible browser tab title. If a browser window is visible on YouTube but the address bar is partially covered, cut off, or too blurry to read reliably, set is_youtube=false, obstructed=true, youtube_id_chars=[], start_sec=0, and tab_title="". Otherwise (desktop, game, non-YouTube page, or no browser visible), set is_youtube=false, obstructed=false, youtube_id_chars=[], start_sec=0, and tab_title="".`
	} else {
		prompt = fmt.Sprintf(`This image stacks %d browser top-chrome rows labeled 0..%d in yellow on the left. For EVERY row 0..%d, read its browser address bar and active tab title. If a row shows a YouTube video page (youtube.com/watch?v=<id>, youtu.be/<id>, or youtube.com/shorts/<id>), set is_youtube=true, obstructed=false, youtube_id_chars to the exact 11 case-sensitive characters of the video ID (one character per array element), start_sec to the integer seconds from the t= or start= query parameter (or 0 if absent), and tab_title to the visible browser tab title. If a browser window is visible on YouTube but the address bar is partially covered, cut off, or too blurry to read reliably, set is_youtube=false, obstructed=true, youtube_id_chars=[], start_sec=0, and tab_title="". Otherwise (desktop, game, non-YouTube page, or no browser visible), set is_youtube=false, obstructed=false, youtube_id_chars=[], start_sec=0, and tab_title="".`, rowCount, rowCount-1, rowCount-1)
	}

	reqStart := time.Now()
	content, err := c.postChatCompletion(ctx, prompt, "image/png", contactSheetPNG, buildBatchYouTubeStripsResponseFormat(rowCount))
	metrics.VisionRequestDurationSeconds.WithLabelValues("strips").Observe(time.Since(reqStart).Seconds())
	if err != nil {
		metrics.VisionRequestsTotal.WithLabelValues("strips", "error").Inc()
		return nil, err
	}
	metrics.VisionRequestsTotal.WithLabelValues("strips", "ok").Inc()

	var decoded visionStripsResponse
	if err := json.Unmarshal([]byte(content), &decoded); err != nil {
		return nil, fmt.Errorf("links: decode vision strip rows json: %w", err)
	}

	out := make([]VisionStripRow, len(decoded.Rows))
	for i, w := range decoded.Rows {
		ytID := w.YouTubeID
		if len(w.YouTubeIDChars) > 0 {
			ytID = strings.Join(w.YouTubeIDChars, "")
		}
		out[i] = normalizeVisionStripRow(VisionStripRow{
			Idx:        w.Idx,
			IsYouTube:  w.IsYouTube,
			Obstructed: w.Obstructed,
			YouTubeID:  ytID,
			StartSec:   w.StartSec,
			TabTitle:   w.TabTitle,
		})
	}
	return out, nil
}

// ExtractYouTubeFrameMeta sends frameJPEG as an inline base64 data URL to <BaseURL>/chat/completions
// and parses the strict JSON response describing the currently open YouTube video's ID, title, and channel.
func (c *VisionClient) ExtractYouTubeFrameMeta(ctx context.Context, frameJPEG []byte, tabTitleHint string) (*VisionFrameMeta, error) {
	if c == nil || c.baseURL == "" {
		return nil, fmt.Errorf("links: vision client base URL is empty")
	}
	if len(frameJPEG) == 0 {
		return nil, fmt.Errorf("links: vision frame JPEG is empty")
	}

	prompt := "Inspect this screenshot. First set is_youtube_page=true if a YouTube video page is open on screen (false if desktop, game, or non-YouTube page). If is_youtube_page=true, read: (1) youtube_id_chars: the exact 11 case-sensitive characters of the video ID from v=<id> in the browser address bar, one character per array element (empty array [] if not visible), and (2) title and channel_name of the currently playing video shown below the video player (ignore recommended sidebar videos and overlays; set title_present=false and leave title/channel_name empty if fullscreen or not visible). If is_youtube_page=false, set youtube_id_chars=[], title_present=false, title=\"\", channel_name=\"\"."
	if cleanHint := cleanTabTitleHint(tabTitleHint); cleanHint != "" {
		prompt += fmt.Sprintf(" The browser tab shows %q (note: on playlist transitions this may lag by 1-2s).", cleanHint)
	}

	reqStart := time.Now()
	content, err := c.postChatCompletion(ctx, prompt, "image/jpeg", frameJPEG, youtubeFrameMetadataResponseFormat)
	metrics.VisionRequestDurationSeconds.WithLabelValues("frame_meta").Observe(time.Since(reqStart).Seconds())
	if err != nil {
		metrics.VisionRequestsTotal.WithLabelValues("frame_meta", "error").Inc()
		return nil, err
	}
	metrics.VisionRequestsTotal.WithLabelValues("frame_meta", "ok").Inc()

	var wire visionFrameMetaWire
	if err := json.Unmarshal([]byte(content), &wire); err != nil {
		return nil, fmt.Errorf("links: decode vision metadata json: %w", err)
	}
	ytID := wire.YouTubeID
	if len(wire.YouTubeIDChars) > 0 {
		ytID = strings.Join(wire.YouTubeIDChars, "")
	}
	meta := VisionFrameMeta{
		YouTubeID:    strings.TrimSpace(ytID),
		TitlePresent: wire.TitlePresent,
		Title:        strings.TrimSpace(wire.Title),
		ChannelName:  strings.TrimSpace(wire.ChannelName),
	}
	if wire.IsYouTubePage != nil && !*wire.IsYouTubePage {
		meta.NotYouTubePage = true
		meta.YouTubeID = ""
		meta.TitlePresent = false
		meta.Title = ""
		meta.ChannelName = ""
		return &meta, nil
	}
	if meta.YouTubeID != "" && !IsValidYouTubeID(meta.YouTubeID) {
		if parsedID, _, ok := ParseYouTubeURL(meta.YouTubeID); ok {
			meta.YouTubeID = parsedID
		} else if collapsed, ok := normalizeYouTubeCandidateID(meta.YouTubeID); ok {
			meta.YouTubeID = collapsed
		}
	}
	if !meta.TitlePresent {
		meta.Title = ""
		meta.ChannelName = ""
	}
	return &meta, nil
}

func (c *VisionClient) postChatCompletion(
	ctx context.Context,
	prompt string,
	mimeType string,
	imageBytes []byte,
	respFormat visionRespFormat,
) (string, error) {
	dataURL := "data:" + mimeType + ";base64," + base64.StdEncoding.EncodeToString(imageBytes)
	reqBody := visionChatRequest{
		Model:          c.model,
		Temperature:    0,
		ResponseFormat: respFormat,
		Messages: []visionChatMsg{
			{
				Role: "user",
				Content: []visionContentPart{
					{Type: "text", Text: prompt},
					{Type: "image_url", ImageURL: &visionImageURL{URL: dataURL}},
				},
			},
		},
	}
	if c.disableThinking {
		reqBody.ChatTemplateKwargs = map[string]any{
			"enable_thinking": false,
		}
	}

	payload, err := json.Marshal(reqBody)
	if err != nil {
		return "", fmt.Errorf("links: marshal vision request: %w", err)
	}

	endpoint := c.baseURL + "/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return "", fmt.Errorf("links: build vision request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("links: vision request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return "", fmt.Errorf("links: read vision response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		snippet := strings.TrimSpace(string(body))
		if len(snippet) > 200 {
			snippet = snippet[:200]
		}
		return "", fmt.Errorf("links: vision endpoint returned status %d: %s", resp.StatusCode, snippet)
	}

	var decoded visionChatResponse
	if err := json.Unmarshal(body, &decoded); err != nil {
		return "", fmt.Errorf("links: decode vision response: %w", err)
	}
	if len(decoded.Choices) == 0 {
		return "", fmt.Errorf("links: vision response contained no choices")
	}

	content := strings.TrimSpace(decoded.Choices[0].Message.Content)
	if content == "" {
		return "", fmt.Errorf("links: vision response contained empty content")
	}
	return content, nil
}

func normalizeVisionStripRow(row VisionStripRow) VisionStripRow {
	row.YouTubeID = strings.TrimSpace(row.YouTubeID)
	row.TabTitle = strings.TrimSpace(row.TabTitle)
	if row.StartSec < 0 {
		row.StartSec = 0
	}
	if row.Obstructed {
		row.IsYouTube = false
		row.YouTubeID = ""
		row.StartSec = 0
		row.TabTitle = ""
		row.invalidID = false
		return row
	}
	if !row.IsYouTube {
		row.YouTubeID = ""
		row.StartSec = 0
		row.TabTitle = ""
		return row
	}
	row.invalidID = false
	if !IsValidYouTubeID(row.YouTubeID) {
		if parsedID, parsedStart, ok := ParseYouTubeURL(row.YouTubeID); ok {
			row.YouTubeID = parsedID
			if row.StartSec == 0 && parsedStart > 0 {
				row.StartSec = parsedStart
			}
		} else if collapsed, ok := normalizeYouTubeCandidateID(row.YouTubeID); ok {
			row.YouTubeID = collapsed
		} else {
			row.IsYouTube = false
			row.YouTubeID = ""
			row.StartSec = 0
			row.TabTitle = ""
			row.invalidID = true
			return row
		}
	}
	return row
}
