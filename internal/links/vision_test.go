package links

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestVisionClientExtractYouTubeFrameMeta(t *testing.T) {
	sampleJPEG := []byte{0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01, 0xff, 0xd9}

	t.Run("verifies exact json_schema payload, enable_thinking=false, and title_present=true", func(t *testing.T) {
		var gotAuth string
		var gotPath string
		var rawPayload map[string]any

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			gotPath = r.URL.Path
			if r.Method != http.MethodPost {
				t.Errorf("method = %s, want POST", r.Method)
			}
			if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
				t.Errorf("Content-Type = %q, want application/json", ct)
			}
			if err := json.NewDecoder(r.Body).Decode(&rawPayload); err != nil {
				t.Errorf("decode request body: %v", err)
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}

			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{
						"message": map[string]any{
							"content": `{"youtube_id": "  cUupEFjmHA0  ", "title_present": true, "title": "  Creeping Out the Cheesecake Factory  ", "channel_name": "  CoolCreator  "}`,
						},
					},
				},
			})
		}))
		defer srv.Close()

		client := NewVisionClient(VisionClientConfig{
			BaseURL:    srv.URL + "/v1/",
			Model:      "qwen36-hauhau",
			APIKey:     "secret-token",
			HTTPClient: srv.Client(),
		})

		meta, err := client.ExtractYouTubeFrameMeta(context.Background(), sampleJPEG, "Creeping Out the Cheeseca - YouTube")
		if err != nil {
			t.Fatalf("ExtractYouTubeFrameMeta failed: %v", err)
		}
		if gotPath != "/v1/chat/completions" {
			t.Errorf("request path = %q, want /v1/chat/completions", gotPath)
		}
		if gotAuth != "Bearer secret-token" {
			t.Errorf("Authorization = %q, want Bearer secret-token", gotAuth)
		}

		// Verify model and explicit temperature: 0.
		if rawPayload["model"] != "qwen36-hauhau" {
			t.Errorf("model = %v, want qwen36-hauhau", rawPayload["model"])
		}
		temp, hasTemp := rawPayload["temperature"].(float64)
		if !hasTemp || temp != 0 {
			t.Errorf("temperature = %v (present=%v), want 0", rawPayload["temperature"], hasTemp)
		}

		// Verify chat_template_kwargs.enable_thinking = false.
		ctk, ok := rawPayload["chat_template_kwargs"].(map[string]any)
		if !ok {
			t.Fatalf("missing chat_template_kwargs in payload: %v", rawPayload)
		}
		et, hasET := ctk["enable_thinking"].(bool)
		if !hasET || et != false {
			t.Errorf("chat_template_kwargs.enable_thinking = %v (present=%v), want false", ctk["enable_thinking"], hasET)
		}

		// Verify exact response_format json_schema structure.
		rf, ok := rawPayload["response_format"].(map[string]any)
		if !ok || rf["type"] != "json_schema" {
			t.Fatalf("unexpected response_format: %v", rawPayload["response_format"])
		}
		js, ok := rf["json_schema"].(map[string]any)
		if !ok || js["name"] != "youtube_frame_metadata" || js["strict"] != true {
			t.Fatalf("unexpected json_schema: %v", rf["json_schema"])
		}
		schema, ok := js["schema"].(map[string]any)
		if !ok || schema["type"] != "object" || schema["additionalProperties"] != false {
			t.Fatalf("unexpected schema: %v", js["schema"])
		}
		props, ok := schema["properties"].(map[string]any)
		if !ok {
			t.Fatalf("missing schema.properties: %v", schema)
		}
		for _, field := range []string{"youtube_id", "title_present", "title", "channel_name"} {
			if _, exists := props[field]; !exists {
				t.Errorf("schema.properties missing %q", field)
			}
		}

		// Verify inline base64 JPEG data URL and tab hint in prompt.
		msgs, ok := rawPayload["messages"].([]any)
		if !ok || len(msgs) != 1 {
			t.Fatalf("expected 1 message, got %v", rawPayload["messages"])
		}
		content, ok := msgs[0].(map[string]any)["content"].([]any)
		if !ok || len(content) != 2 {
			t.Fatalf("expected 2 content parts, got %v", msgs[0])
		}
		promptText, _ := content[0].(map[string]any)["text"].(string)
		if !strings.Contains(promptText, "Creeping Out the Cheeseca") {
			t.Errorf("expected cleaned tab hint in prompt, got %q", promptText)
		}
		imgURLObj, _ := content[1].(map[string]any)["image_url"].(map[string]any)
		imgURL, _ := imgURLObj["url"].(string)
		const prefix = "data:image/jpeg;base64,"
		if !strings.HasPrefix(imgURL, prefix) {
			t.Fatalf("image_url = %q, want %s prefix", imgURL, prefix)
		}
		decodedImg, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(imgURL, prefix))
		if err != nil || string(decodedImg) != string(sampleJPEG) {
			t.Errorf("base64 image round-trip mismatch: err=%v len=%d", err, len(decodedImg))
		}

		// Verify parsed result.
		if meta.YouTubeID != "cUupEFjmHA0" || !meta.TitlePresent || meta.Title != "Creeping Out the Cheesecake Factory" || meta.ChannelName != "CoolCreator" {
			t.Errorf("unexpected meta: %+v", meta)
		}
	})

	t.Run("title_present=false returns empty title and channel", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "" {
				t.Errorf("expected no Authorization header when APIKey is empty, got %q", r.Header.Get("Authorization"))
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{
						"message": map[string]any{
							"content": `{"title_present": false, "title": "ignored", "channel_name": "ignored"}`,
						},
					},
				},
			})
		}))
		defer srv.Close()

		client := NewVisionClient(VisionClientConfig{
			BaseURL:    srv.URL,
			Model:      "qwen36-hauhau",
			HTTPClient: srv.Client(),
		})
		meta, err := client.ExtractYouTubeFrameMeta(context.Background(), sampleJPEG, "")
		if err != nil {
			t.Fatalf("ExtractYouTubeFrameMeta failed: %v", err)
		}
		if meta.TitlePresent || meta.Title != "" || meta.ChannelName != "" {
			t.Errorf("expected title_present=false with cleared fields, got %+v", meta)
		}
	})

	t.Run("error handling on HTTP 500, malformed JSON, empty choices, and invalid inputs", func(t *testing.T) {
		srv500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "upstream overloaded", http.StatusServiceUnavailable)
		}))
		defer srv500.Close()

		c500 := NewVisionClient(VisionClientConfig{BaseURL: srv500.URL, Model: "m", HTTPClient: srv500.Client()})
		if _, err := c500.ExtractYouTubeFrameMeta(context.Background(), sampleJPEG, ""); err == nil {
			t.Error("expected error on HTTP 503")
		}

		srvBadJSON := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"content": "not json"}},
				},
			})
		}))
		defer srvBadJSON.Close()

		cBad := NewVisionClient(VisionClientConfig{BaseURL: srvBadJSON.URL, Model: "m", HTTPClient: srvBadJSON.Client()})
		if _, err := cBad.ExtractYouTubeFrameMeta(context.Background(), sampleJPEG, ""); err == nil {
			t.Error("expected error on non-JSON message content")
		}

		srvEmpty := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{}})
		}))
		defer srvEmpty.Close()

		cEmpty := NewVisionClient(VisionClientConfig{BaseURL: srvEmpty.URL, Model: "m", HTTPClient: srvEmpty.Client()})
		if _, err := cEmpty.ExtractYouTubeFrameMeta(context.Background(), sampleJPEG, ""); err == nil {
			t.Error("expected error on empty choices")
		}

		if _, err := cEmpty.ExtractYouTubeFrameMeta(context.Background(), nil, ""); err == nil {
			t.Error("expected error on empty frameJPEG")
		}

		cNoURL := NewVisionClient(VisionClientConfig{Model: "m"})
		if _, err := cNoURL.ExtractYouTubeFrameMeta(context.Background(), sampleJPEG, ""); err == nil {
			t.Error("expected error on empty BaseURL")
		}
	})
}
