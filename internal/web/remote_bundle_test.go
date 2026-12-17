package web

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/transcode"
)

type fakeRemoteImporter struct {
	gotID   uuid.UUID
	gotBody []byte
	res     *transcode.BundleImportResult
	err     error
}

func (f *fakeRemoteImporter) ImportAV1Bundle(_ context.Context, archiveID uuid.UUID, r io.Reader) (*transcode.BundleImportResult, error) {
	f.gotID = archiveID
	b, _ := io.ReadAll(r)
	f.gotBody = b
	if f.err != nil {
		return nil, f.err
	}
	return f.res, nil
}

func TestHandleUploadAV1BundleAuthAndBypassBodyLimit(t *testing.T) {
	cfg := config.Defaults()
	cfg.SessionSecret = "unit-test-bundle-secret"
	cfg.LinksExtractEnabled = false

	id := uuid.New()
	imp := &fakeRemoteImporter{
		res: &transcode.BundleImportResult{ArchiveID: id, Segments: 10, ArchivedBytes: 2 << 20, HasSprites: true},
	}
	srv, err := NewServer(Deps{
		Config:         cfg,
		BundleImporter: imp,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// Missing token -> 401
	req := httptest.NewRequest(http.MethodPost, "/api/internal/archives/"+id.String()+"/av1-bundle", bytes.NewReader([]byte("x")))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d, want 401", rec.Code)
	}

	// Wrong archive token -> 401
	otherTok, _ := transcode.SignBundleToken(cfg.SessionSecret, uuid.New(), time.Now().Add(time.Hour))
	req = httptest.NewRequest(http.MethodPost, "/api/internal/archives/"+id.String()+"/av1-bundle", bytes.NewReader([]byte("x")))
	req.Header.Set("Authorization", "Bearer "+otherTok)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong archive token status = %d, want 401", rec.Code)
	}

	// Valid token + >1 MiB payload (verifies maxBodyMiddleware bypass) -> 200
	tok, _ := transcode.SignBundleToken(cfg.SessionSecret, id, time.Now().Add(time.Hour))
	bigPayload := bytes.Repeat([]byte("A"), 2<<20)
	req = httptest.NewRequest(http.MethodPost, "/api/internal/archives/"+id.String()+"/av1-bundle", bytes.NewReader(bigPayload))
	req.Header.Set("Authorization", "Bearer "+tok)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid upload status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if imp.gotID != id || len(imp.gotBody) != len(bigPayload) {
		t.Fatalf("importer got id=%s len=%d, want id=%s len=%d", imp.gotID, len(imp.gotBody), id, len(bigPayload))
	}
}
