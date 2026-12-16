package web

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/andybalholm/brotli"

	webassets "github.com/Shiro836/forsen-vods/web"
)

const staticCompressMinBytes = 1024

// esRelativeImportRe matches static relative ES module specifiers like
// `from './player_hls.js'` or `import './foo.js'` so embedded JS modules
// resolve to the exact content-hashed URLs emitted by {{asset ...}}.
var esRelativeImportRe = regexp.MustCompile(`(\b(?:from|import)\s+['"])(\./[^'"?]+\.js)(['"])`)

type staticAsset struct {
	hash        string
	contentType string
	raw         []byte
	rawETag     string
	gz          []byte
	gzETag      string
	br          []byte
	brETag      string
}

var prebuiltStaticAssets = sync.OnceValue(func() map[string]*staticAsset {
	return buildStaticAssets(webassets.StaticFS)
})

func buildStaticAssets(fsys fs.FS) map[string]*staticAsset {
	rawFiles := make(map[string][]byte)
	_ = fs.WalkDir(fsys, "static", func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		data, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil
		}
		rawFiles["/"+name] = data
		return nil
	})

	assets := make(map[string]*staticAsset, len(rawFiles))
	visiting := make(map[string]bool)

	var buildOne func(key string) *staticAsset
	buildOne = func(key string) *staticAsset {
		if existing, ok := assets[key]; ok {
			return existing
		}
		data, ok := rawFiles[key]
		if !ok {
			return nil
		}

		visiting[key] = true
		if strings.HasPrefix(key, "/static/js/") && strings.HasSuffix(key, ".js") {
			dir := path.Dir(key)
			data = esRelativeImportRe.ReplaceAllFunc(data, func(match []byte) []byte {
				parts := esRelativeImportRe.FindSubmatch(match)
				if len(parts) != 4 {
					return match
				}
				rel := string(parts[2])
				targetKey := path.Clean(path.Join(dir, rel))
				if _, exists := rawFiles[targetKey]; !exists || visiting[targetKey] {
					return match
				}
				dep := buildOne(targetKey)
				if dep == nil || dep.hash == "" {
					return match
				}
				var out bytes.Buffer
				out.Write(parts[1])
				out.WriteString(rel)
				out.WriteString("?v=")
				out.WriteString(dep.hash)
				out.Write(parts[3])
				return out.Bytes()
			})
		}
		delete(visiting, key)

		sum := sha256.Sum256(data)
		etagBase := hex.EncodeToString(sum[:16])
		ct := mime.TypeByExtension(path.Ext(key))
		if ct == "" {
			ct = http.DetectContentType(data)
		}

		a := &staticAsset{
			hash:        etagBase[:12],
			contentType: ct,
			raw:         data,
			rawETag:     `"` + etagBase + `"`,
		}

		if len(data) >= staticCompressMinBytes && compressibleMediaType(ct) {
			if gz := compressGzipBest(data); len(gz) > 0 && len(gz) < len(data) {
				a.gz = gz
				a.gzETag = `"` + etagBase + `-gz"`
			}
			if br := compressBrotliBest(data); len(br) > 0 && len(br) < len(data) {
				a.br = br
				a.brETag = `"` + etagBase + `-br"`
			}
		}

		assets[key] = a
		return a
	}

	for key := range rawFiles {
		buildOne(key)
	}
	return assets
}

func compressibleMediaType(ct string) bool {
	mt, _, err := mime.ParseMediaType(ct)
	if err != nil {
		return false
	}
	switch {
	case strings.HasPrefix(mt, "text/"),
		mt == "application/javascript",
		mt == "application/json",
		mt == "application/xml",
		mt == "image/svg+xml":
		return true
	}
	return strings.HasSuffix(mt, "+json") || strings.HasSuffix(mt, "+xml")
}

func compressGzipBest(b []byte) []byte {
	var out bytes.Buffer
	zw, err := gzip.NewWriterLevel(&out, gzip.BestCompression)
	if err != nil {
		return nil
	}
	if _, err := zw.Write(b); err != nil {
		return nil
	}
	if err := zw.Close(); err != nil {
		return nil
	}
	return out.Bytes()
}

func compressBrotliBest(b []byte) []byte {
	var out bytes.Buffer
	bw := brotli.NewWriterLevel(&out, brotli.BestCompression)
	if _, err := bw.Write(b); err != nil {
		return nil
	}
	if err := bw.Close(); err != nil {
		return nil
	}
	return out.Bytes()
}

// assetURL appends a per-file content hash query parameter for embedded /static/*
// assets so browsers cache each file immutably without busting unchanged vendor libs.
func assetURL(p string) string {
	if a, ok := prebuiltStaticAssets()[p]; ok {
		return p + "?v=" + a.hash
	}
	return p
}

func acceptsEncoding(r *http.Request, enc string) bool {
	for part := range strings.SplitSeq(r.Header.Get("Accept-Encoding"), ",") {
		part = strings.TrimSpace(part)
		name, params, hasParams := strings.Cut(part, ";")
		if !strings.EqualFold(strings.TrimSpace(name), enc) {
			continue
		}
		if hasParams && isZeroQuality(params) {
			return false
		}
		return true
	}
	return false
}

func isZeroQuality(params string) bool {
	for kv := range strings.SplitSeq(params, ";") {
		k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
		if !ok || !strings.EqualFold(strings.TrimSpace(k), "q") {
			continue
		}
		q, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		return err == nil && q <= 0
	}
	return false
}

func ifNoneMatchMatches(header, etag string) bool {
	if header == "" || etag == "" {
		return false
	}
	for tag := range strings.SplitSeq(header, ",") {
		t := strings.TrimSpace(tag)
		if t == "*" || t == etag || t == "W/"+etag {
			return true
		}
	}
	return false
}

func staticAssetsHandler(assets map[string]*staticAsset) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		cleanPath := path.Clean(r.URL.Path)
		a, ok := assets[cleanPath]
		if !ok {
			http.NotFound(w, r)
			return
		}

		h := w.Header()
		h.Set("Content-Type", a.contentType)
		if strings.HasPrefix(cleanPath, "/static/vendor/") || r.URL.Query().Get("v") != "" {
			h.Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			h.Set("Cache-Control", "public, no-cache")
		}

		body := a.raw
		etag := a.rawETag
		encoding := ""
		if len(a.br) > 0 && acceptsEncoding(r, "br") {
			body = a.br
			etag = a.brETag
			encoding = "br"
		} else if len(a.gz) > 0 && acceptsEncoding(r, "gzip") {
			body = a.gz
			etag = a.gzETag
			encoding = "gzip"
		}

		if len(a.br) > 0 || len(a.gz) > 0 {
			h.Add("Vary", "Accept-Encoding")
		}
		if encoding != "" {
			h.Set("Content-Encoding", encoding)
		}
		h.Set("ETag", etag)

		if ifNoneMatchMatches(r.Header.Get("If-None-Match"), etag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		h.Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(body)
		}
	})
}
