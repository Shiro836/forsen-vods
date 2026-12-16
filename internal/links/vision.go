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
)

// VisionFrameMeta holds structured YouTube watch-page metadata extracted from a VOD frame
// by an OpenAI-compatible Vision LLM.
type VisionFrameMeta struct {
	YouTubeID    string `json:"youtube_id"`
	TitlePresent bool   `json:"title_present"`
	Title        string `json:"title"`
	ChannelName  string `json:"channel_name"`
}

// VisionExtractor extracts YouTube title and channel metadata from a captured JPEG frame.
// Defined as a narrow consumer-side interface so tests can provide clean fakes.
type VisionExtractor interface {
	ExtractYouTubeFrameMeta(ctx context.Context, frameJPEG []byte, tabTitleHint string) (*VisionFrameMeta, error)
}

// VisionClientConfig configures an OpenAI-compatible Vision LLM client (e.g. llama-server).
type VisionClientConfig struct {
	BaseURL    string
	Model      string
	APIKey     string
	HTTPClient *http.Client
}

// VisionClient calls an OpenAI-compatible /chat/completions endpoint with strict json_schema
// structured output and thinking disabled to extract YouTube watch-page metadata from frames.
type VisionClient struct {
	baseURL    string
	model      string
	apiKey     string
	httpClient *http.Client
}

// NewVisionClient constructs a VisionClient for an OpenAI-compatible Vision LLM server.
func NewVisionClient(cfg VisionClientConfig) *VisionClient {
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	return &VisionClient{
		baseURL:    strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/"),
		model:      strings.TrimSpace(cfg.Model),
		apiKey:     strings.TrimSpace(cfg.APIKey),
		httpClient: hc,
	}
}

type visionChatRequest struct {
	Model              string             `json:"model"`
	Temperature        float64            `json:"temperature"`
	ChatTemplateKwargs map[string]any     `json:"chat_template_kwargs"`
	ResponseFormat     visionRespFormat   `json:"response_format"`
	Messages           []visionChatMsg    `json:"messages"`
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

var youtubeFrameMetadataResponseFormat = visionRespFormat{
	Type: "json_schema",
	JSONSchema: visionJSONSchema{
		Name:   "youtube_frame_metadata",
		Strict: true,
		Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"youtube_id":    map[string]any{"type": "string"},
				"title_present": map[string]any{"type": "boolean"},
				"title":         map[string]any{"type": "string"},
				"channel_name":  map[string]any{"type": "string"},
			},
			"required":             []string{"youtube_id", "title_present", "title", "channel_name"},
			"additionalProperties": false,
		},
	},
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

	prompt := "Inspect this browser screenshot of YouTube. Read: (1) youtube_id: the exact 11-character case-sensitive video ID from v=<id> in the browser address bar (empty string if not visible), and (2) title and channel_name of the currently playing video shown below the video player (ignore recommended sidebar videos and overlays; set title_present to false and leave title/channel_name empty if fullscreen or not visible)."
	if cleanHint := cleanTabTitleHint(tabTitleHint); cleanHint != "" {
		prompt += fmt.Sprintf(" The browser tab shows %q (note: on playlist transitions this may lag by 1-2s).", cleanHint)
	}

	dataURL := "data:image/jpeg;base64," + base64.StdEncoding.EncodeToString(frameJPEG)
	reqBody := visionChatRequest{
		Model:       c.model,
		Temperature: 0,
		ChatTemplateKwargs: map[string]any{
			"enable_thinking": false,
		},
		ResponseFormat: youtubeFrameMetadataResponseFormat,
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

	payload, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("links: marshal vision request: %w", err)
	}

	endpoint := c.baseURL + "/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("links: build vision request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("links: vision request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return nil, fmt.Errorf("links: read vision response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		snippet := strings.TrimSpace(string(body))
		if len(snippet) > 200 {
			snippet = snippet[:200]
		}
		return nil, fmt.Errorf("links: vision endpoint returned status %d: %s", resp.StatusCode, snippet)
	}

	var decoded visionChatResponse
	if err := json.Unmarshal(body, &decoded); err != nil {
		return nil, fmt.Errorf("links: decode vision response: %w", err)
	}
	if len(decoded.Choices) == 0 {
		return nil, fmt.Errorf("links: vision response contained no choices")
	}

	content := strings.TrimSpace(decoded.Choices[0].Message.Content)
	if content == "" {
		return nil, fmt.Errorf("links: vision response contained empty content")
	}

	var meta VisionFrameMeta
	if err := json.Unmarshal([]byte(content), &meta); err != nil {
		return nil, fmt.Errorf("links: decode vision metadata json: %w", err)
	}
	meta.YouTubeID = strings.TrimSpace(meta.YouTubeID)
	meta.Title = strings.TrimSpace(meta.Title)
	meta.ChannelName = strings.TrimSpace(meta.ChannelName)
	if !meta.TitlePresent {
		meta.Title = ""
		meta.ChannelName = ""
	}
	return &meta, nil
}
