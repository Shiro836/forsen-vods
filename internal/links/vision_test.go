package links

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestComposeContactSheetPNG(t *testing.T) {
	t.Run("1 row and 8 rows exact dimensions, yellow gutter digits, black separators, verbatim 1x RGB pixels", func(t *testing.T) {
		const (
			stripW = 740
			stripH = 76
		)
		for _, rowCount := range []int{1, 8} {
			strips := make([][]byte, rowCount)
			for r := 0; r < rowCount; r++ {
				buf := make([]byte, stripW*stripH*3)
				for y := 0; y < stripH; y++ {
					for x := 0; x < stripW; x++ {
						off := (y*stripW + x) * 3
						buf[off] = uint8((r*31 + x) & 0xff)
						buf[off+1] = uint8((r*17 + y*3) & 0xff)
						buf[off+2] = uint8((r*53 + x + y) & 0xff)
					}
				}
				strips[r] = buf
			}

			pngBytes, err := composeContactSheetPNG(strips, stripW, stripH)
			if err != nil {
				t.Fatalf("composeContactSheetPNG(%d rows) failed: %v", rowCount, err)
			}

			decoded, err := png.Decode(bytes.NewReader(pngBytes))
			if err != nil {
				t.Fatalf("png.Decode(%d rows) failed: %v", rowCount, err)
			}
			rgba, ok := decoded.(*image.RGBA)
			if !ok {
				// Handle NRGBA/other decode representations uniformly via At().
				b := decoded.Bounds()
				if b.Dx() != stripW+contactSheetGutterW || b.Dy() != rowCount*(stripH+contactSheetRowSepH) {
					t.Fatalf("dims = %dx%d, want %dx%d", b.Dx(), b.Dy(), stripW+contactSheetGutterW, rowCount*(stripH+contactSheetRowSepH))
				}
			}

			wantW := stripW + contactSheetGutterW
			wantH := rowCount * (stripH + contactSheetRowSepH)
			if decoded.Bounds().Dx() != wantW || decoded.Bounds().Dy() != wantH {
				t.Fatalf("rows=%d: dims = %dx%d, want %dx%d", rowCount, decoded.Bounds().Dx(), decoded.Bounds().Dy(), wantW, wantH)
			}

			rowStride := stripH + contactSheetRowSepH
			for r := 0; r < rowCount; r++ {
				rowTop := r * rowStride

				// Check raw 1x RGB pixels copied verbatim (corners + interior samples).
				samplePts := [][2]int{{0, 0}, {stripW - 1, 0}, {0, stripH - 1}, {stripW - 1, stripH - 1}, {154, 44}, {420, 60}}
				for _, pt := range samplePts {
					sx, sy := pt[0], pt[1]
					wantOff := (sy*stripW + sx) * 3
					wantR := strips[r][wantOff]
					wantG := strips[r][wantOff+1]
					wantB := strips[r][wantOff+2]

					pr, pg, pb, pa := decoded.At(contactSheetGutterW+sx, rowTop+sy).RGBA()
					gotR, gotG, gotB, gotA := uint8(pr>>8), uint8(pg>>8), uint8(pb>>8), uint8(pa>>8)
					if gotR != wantR || gotG != wantG || gotB != wantB || gotA != 0xff {
						t.Fatalf("rows=%d row=%d pixel(%d,%d) = (%d,%d,%d,%d), want (%d,%d,%d,255)",
							rowCount, r, sx, sy, gotR, gotG, gotB, gotA, wantR, wantG, wantB)
					}
				}

				// Verify bright yellow #FFD400 digit pixels exist in the left 40px gutter.
				yellowPixels := 0
				for y := rowTop; y < rowTop+stripH; y++ {
					for x := 0; x < contactSheetGutterW; x++ {
						pr, pg, pb, pa := decoded.At(x, y).RGBA()
						cr, cg, cb, ca := uint8(pr>>8), uint8(pg>>8), uint8(pb>>8), uint8(pa>>8)
						if ca != 0xff {
							t.Fatalf("gutter pixel(%d,%d) alpha=%d, want 255", x, y, ca)
						}
						if cr == 0xff && cg == 0xd4 && cb == 0x00 {
							yellowPixels++
						} else if cr != 0 || cg != 0 || cb != 0 {
							t.Fatalf("unexpected non-black/non-yellow gutter pixel(%d,%d) = (%d,%d,%d)", x, y, cr, cg, cb)
						}
					}
				}
				if yellowPixels < 30 {
					t.Errorf("rows=%d row=%d yellow digit pixels = %d, want >= 30", rowCount, r, yellowPixels)
				}

				// Verify 4px solid opaque black separator below each row.
				for y := rowTop + stripH; y < rowTop+rowStride; y++ {
					for _, x := range []int{0, 20, contactSheetGutterW, wantW - 1} {
						pr, pg, pb, pa := decoded.At(x, y).RGBA()
						if pr != 0 || pg != 0 || pb != 0 || uint8(pa>>8) != 0xff {
							t.Fatalf("separator pixel(%d,%d) = (%d,%d,%d,%d), want solid black", x, y, pr>>8, pg>>8, pb>>8, pa>>8)
						}
					}
				}
			}
			_ = rgba
		}
	})

	t.Run("rejects invalid strip counts and dimensions", func(t *testing.T) {
		validStrip := make([]byte, 10*10*3)
		if _, err := composeContactSheetPNG(nil, 10, 10); err == nil {
			t.Error("expected error for 0 strips")
		}
		nine := make([][]byte, 9)
		for i := range nine {
			nine[i] = validStrip
		}
		if _, err := composeContactSheetPNG(nine, 10, 10); err == nil {
			t.Error("expected error for 9 strips (> 8)")
		}
		if _, err := composeContactSheetPNG([][]byte{validStrip}, 0, 10); err == nil {
			t.Error("expected error for stripW=0")
		}
		if _, err := composeContactSheetPNG([][]byte{validStrip[:12]}, 10, 10); err == nil {
			t.Error("expected error for mismatched strip length")
		}
	})
}

func TestVisionClientExtractYouTubeStrips(t *testing.T) {
	samplePNG := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0x00, 0x01}

	t.Run("1-row request sends strict batch_youtube_strips json_schema, enable_thinking=false, and PNG data URL", func(t *testing.T) {
		var gotAuth, gotPath string
		var rawPayload map[string]any

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			gotPath = r.URL.Path
			if err := json.NewDecoder(r.Body).Decode(&rawPayload); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{
						"message": map[string]any{
							"content": `{"rows":[{"idx":0,"is_youtube":true,"youtube_id":"  dQw4w9WgXcQ  ","start_sec":42,"tab_title":"  Rick Astley - YouTube  "}]}`,
						},
					},
				},
			})
		}))
		defer srv.Close()

		client := NewVisionClient(VisionClientConfig{
			BaseURL:         srv.URL + "/v1/",
			Model:           "qwen36-hauhau",
			APIKey:          "token-123",
			DisableThinking: true,
			HTTPClient:      srv.Client(),
		})

		rows, err := client.ExtractYouTubeStrips(context.Background(), samplePNG, 1)
		if err != nil {
			t.Fatalf("ExtractYouTubeStrips(1) failed: %v", err)
		}
		if gotPath != "/v1/chat/completions" || gotAuth != "Bearer token-123" {
			t.Errorf("unexpected path=%q auth=%q", gotPath, gotAuth)
		}
		if rawPayload["model"] != "qwen36-hauhau" {
			t.Errorf("model = %v", rawPayload["model"])
		}
		if temp, ok := rawPayload["temperature"].(float64); !ok || temp != 0 {
			t.Errorf("temperature = %v", rawPayload["temperature"])
		}
		ctk, _ := rawPayload["chat_template_kwargs"].(map[string]any)
		if et, ok := ctk["enable_thinking"].(bool); !ok || et != false {
			t.Errorf("chat_template_kwargs.enable_thinking = %v", ctk)
		}
		rf, _ := rawPayload["response_format"].(map[string]any)
		js, _ := rf["json_schema"].(map[string]any)
		if rf["type"] != "json_schema" || js["name"] != "batch_youtube_strips" || js["strict"] != true {
			t.Fatalf("unexpected response_format: %v", rf)
		}
		schema, _ := js["schema"].(map[string]any)
		props, _ := schema["properties"].(map[string]any)
		rowsSchema, _ := props["rows"].(map[string]any)
		if rowsSchema["minItems"] != float64(1) || rowsSchema["maxItems"] != float64(1) {
			t.Errorf("rows minItems/maxItems = %v/%v, want 1/1", rowsSchema["minItems"], rowsSchema["maxItems"])
		}
		itemProps, _ := rowsSchema["items"].(map[string]any)["properties"].(map[string]any)
		ytIDSchema, _ := itemProps["youtube_id_chars"].(map[string]any)
		ytIDItems, _ := ytIDSchema["items"].(map[string]any)
		if ytIDSchema["type"] != "array" || ytIDSchema["maxItems"] != float64(11) || ytIDItems["pattern"] != youtubeIDCharSchemaPattern {
			t.Errorf("youtube_id_chars schema = %v, want array maxItems=11 pattern=%q", ytIDSchema, youtubeIDCharSchemaPattern)
		}
		if _, ok := itemProps["obstructed"]; !ok {
			t.Errorf("expected obstructed boolean property in batch_youtube_strips schema")
		}

		msgs, _ := rawPayload["messages"].([]any)
		content, _ := msgs[0].(map[string]any)["content"].([]any)
		imgURLObj, _ := content[1].(map[string]any)["image_url"].(map[string]any)
		imgURL, _ := imgURLObj["url"].(string)
		const prefix = "data:image/png;base64,"
		if !strings.HasPrefix(imgURL, prefix) {
			t.Fatalf("image_url = %q, want %s prefix", imgURL, prefix)
		}
		decodedImg, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(imgURL, prefix))
		if err != nil || !bytes.Equal(decodedImg, samplePNG) {
			t.Errorf("PNG base64 round-trip mismatch")
		}

		if len(rows) != 1 || !rows[0].IsYouTube || rows[0].YouTubeID != "dQw4w9WgXcQ" || rows[0].StartSec != 42 || rows[0].TabTitle != "Rick Astley - YouTube" {
			t.Fatalf("unexpected rows: %+v", rows)
		}
	})

	t.Run("8-row batch prompt and URL-in-id / negative-start / invalid-id normalization", func(t *testing.T) {
		var gotPrompt string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var payload map[string]any
			_ = json.NewDecoder(r.Body).Decode(&payload)
			msgs, _ := payload["messages"].([]any)
			content, _ := msgs[0].(map[string]any)["content"].([]any)
			gotPrompt, _ = content[0].(map[string]any)["text"].(string)

			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{
						"message": map[string]any{
							"content": `{"rows":[
								{"idx":0,"is_youtube":true,"youtube_id":"https://www.youtube.com/watch?v=r-OLXiI9y8s&t=519s","start_sec":0,"tab_title":"Watch URL"},
								{"idx":1,"is_youtube":false,"youtube_id":"shouldClear","start_sec":10,"tab_title":"Twitch"},
								{"idx":2,"is_youtube":true,"youtube_id":"dQw4w9WgXcQ","start_sec":-5,"tab_title":"Clamped Start"},
								{"idx":3,"is_youtube":true,"youtube_id":"not-valid","start_sec":0,"tab_title":"Bad ID"},
								{"idx":4,"is_youtube":true,"youtube_id":"https://youtu.be/tE6EiUN6YmQ?t=12","start_sec":0,"tab_title":"Short URL"},
								{"idx":5,"is_youtube":true,"youtube_id":"cUupEFjmHA0","start_sec":99,"tab_title":"Normal"},
								{"idx":6,"is_youtube":false,"youtube_id":"","start_sec":0,"tab_title":""},
								{"idx":7,"is_youtube":true,"youtube_id":"https://www.youtube.com/shorts/abcdefghijk","start_sec":0,"tab_title":"Shorts"}
							]}`,
						},
					},
				},
			})
		}))
		defer srv.Close()

		client := NewVisionClient(VisionClientConfig{BaseURL: srv.URL, Model: "qwen36-hauhau", HTTPClient: srv.Client()})
		rows, err := client.ExtractYouTubeStrips(context.Background(), samplePNG, 8)
		if err != nil {
			t.Fatalf("ExtractYouTubeStrips(8) failed: %v", err)
		}
		if !strings.Contains(gotPrompt, "0..7") {
			t.Errorf("expected multi-row prompt referencing 0..7, got %q", gotPrompt)
		}
		if len(rows) != 8 {
			t.Fatalf("len(rows) = %d, want 8", len(rows))
		}
		if !rows[0].IsYouTube || rows[0].YouTubeID != "r-OLXiI9y8s" || rows[0].StartSec != 519 {
			t.Errorf("row[0] = %+v, want parsed URL id=r-OLXiI9y8s start=519", rows[0])
		}
		if rows[1].IsYouTube || rows[1].YouTubeID != "" || rows[1].StartSec != 0 || rows[1].TabTitle != "" {
			t.Errorf("row[1] = %+v, want cleared non-YouTube row", rows[1])
		}
		if !rows[2].IsYouTube || rows[2].StartSec != 0 {
			t.Errorf("row[2] = %+v, want StartSec clamped to 0", rows[2])
		}
		if rows[3].IsYouTube || rows[3].YouTubeID != "" {
			t.Errorf("row[3] = %+v, want invalid ID demoted to is_youtube=false", rows[3])
		}
		if !rows[4].IsYouTube || rows[4].YouTubeID != "tE6EiUN6YmQ" || rows[4].StartSec != 12 {
			t.Errorf("row[4] = %+v, want youtu.be parsed id=tE6EiUN6YmQ start=12", rows[4])
		}
		if !rows[7].IsYouTube || rows[7].YouTubeID != "abcdefghijk" {
			t.Errorf("row[7] = %+v, want shorts parsed id=abcdefghijk", rows[7])
		}
	})

	t.Run("joins youtube_id_chars, recovers stray internal whitespace, and normalizes obstructed rows", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{
						"message": map[string]any{
							"content": `{"rows":[
								{"idx":0,"is_youtube":true,"obstructed":false,"youtube_id_chars":["O","2","h","e","G","G","E","B","t","K","A"],"start_sec":0,"tab_title":"Mbappe"},
								{"idx":1,"is_youtube":true,"obstructed":false,"youtube_id":"O7STvvqdv dA","start_sec":0,"tab_title":"Can Jane Doe Stroke You W"},
								{"idx":2,"is_youtube":true,"obstructed":true,"youtube_id_chars":["d","Q","w","4","w","9","W","g","X","c","Q"],"start_sec":10,"tab_title":"Covered"}
							]}`,
						},
					},
				},
			})
		}))
		defer srv.Close()

		client := NewVisionClient(VisionClientConfig{BaseURL: srv.URL, Model: "qwen36-hauhau", HTTPClient: srv.Client()})
		rows, err := client.ExtractYouTubeStrips(context.Background(), samplePNG, 3)
		if err != nil {
			t.Fatalf("ExtractYouTubeStrips failed: %v", err)
		}
		if len(rows) != 3 {
			t.Fatalf("len(rows) = %d, want 3", len(rows))
		}
		if !rows[0].IsYouTube || rows[0].Obstructed || rows[0].YouTubeID != "O2heGGEBtKA" {
			t.Errorf("row[0] = %+v, want joined youtube_id_chars O2heGGEBtKA", rows[0])
		}
		if !rows[1].IsYouTube || rows[1].Obstructed || rows[1].YouTubeID != "O7STvvqdvdA" {
			t.Errorf("row[1] = %+v, want recovered id O7STvvqdvdA", rows[1])
		}
		if rows[2].IsYouTube || !rows[2].Obstructed || rows[2].YouTubeID != "" || rows[2].StartSec != 0 || rows[2].TabTitle != "" {
			t.Errorf("row[2] = %+v, want obstructed=true with cleared youtube fields", rows[2])
		}
	})

	t.Run("error handling on invalid args and server errors", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "busy", http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		c := NewVisionClient(VisionClientConfig{BaseURL: srv.URL, Model: "m", HTTPClient: srv.Client()})
		if _, err := c.ExtractYouTubeStrips(context.Background(), samplePNG, 1); err == nil {
			t.Error("expected error on HTTP 503")
		}
		if _, err := c.ExtractYouTubeStrips(context.Background(), nil, 1); err == nil {
			t.Error("expected error on empty PNG")
		}
		if _, err := c.ExtractYouTubeStrips(context.Background(), samplePNG, 0); err == nil {
			t.Error("expected error on rowCount=0")
		}
		cNoURL := NewVisionClient(VisionClientConfig{Model: "m"})
		if _, err := cNoURL.ExtractYouTubeStrips(context.Background(), samplePNG, 1); err == nil {
			t.Error("expected error on empty BaseURL")
		}
	})
}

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
			BaseURL:         srv.URL + "/v1/",
			Model:           "qwen36-hauhau",
			APIKey:          "secret-token",
			DisableThinking: true,
			HTTPClient:      srv.Client(),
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
		for _, field := range []string{"is_youtube_page", "youtube_id_chars", "title_present", "title", "channel_name"} {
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

	t.Run("omits chat_template_kwargs when DisableThinking is false for OpenAI/Gemini/Anthropic gateways", func(t *testing.T) {
		var rawPayload map[string]any
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := json.NewDecoder(r.Body).Decode(&rawPayload); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{
						"message": map[string]any{
							"content": `{"youtube_id":"dQw4w9WgXcQ","title_present":true,"title":"Test","channel_name":"Chan"}`,
						},
					},
				},
			})
		}))
		defer srv.Close()

		client := NewVisionClient(VisionClientConfig{
			BaseURL:         srv.URL,
			Model:           "gpt-4o",
			DisableThinking: false,
			HTTPClient:      srv.Client(),
		})
		if _, err := client.ExtractYouTubeFrameMeta(context.Background(), sampleJPEG, ""); err != nil {
			t.Fatalf("ExtractYouTubeFrameMeta failed: %v", err)
		}
		if _, exists := rawPayload["chat_template_kwargs"]; exists {
			t.Fatalf("expected chat_template_kwargs to be omitted when DisableThinking=false, got %v", rawPayload["chat_template_kwargs"])
		}
	})
}
