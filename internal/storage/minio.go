package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const defaultMultipartPartSize uint64 = 16 * 1024 * 1024 // 16 MiB

// ErrNotFound is returned when an object does not exist in storage.
var ErrNotFound = errors.New("storage: object not found")

// IsNotFound reports whether err represents a missing storage object.
func IsNotFound(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrNotFound) || isMinIONotFound(err)
}

func isMinIONotFound(err error) bool {
	if err == nil {
		return false
	}
	var resp minio.ErrorResponse
	if errors.As(err, &resp) {
		return resp.Code == "NoSuchKey" || resp.Code == "NoSuchObject" || resp.StatusCode == http.StatusNotFound
	}
	resp = minio.ToErrorResponse(err)
	return resp.Code == "NoSuchKey" || resp.Code == "NoSuchObject" || resp.StatusCode == http.StatusNotFound
}

func mapMinIOError(op, key string, err error) error {
	if isMinIONotFound(err) {
		return fmt.Errorf("storage: %s %q: %w: %w", op, key, ErrNotFound, err)
	}
	return fmt.Errorf("storage: %s %q: %w", op, key, err)
}

// ObjectInfo holds storage-agnostic metadata for an object in MinIO/S3.
type ObjectInfo struct {
	Key             string
	Size            int64
	ContentType     string
	ContentEncoding string
	ETag            string
	LastModified    time.Time
}

func objectInfoFromMinIO(info minio.ObjectInfo) ObjectInfo {
	return ObjectInfo{
		Key:             info.Key,
		Size:            info.Size,
		ContentType:     info.ContentType,
		ContentEncoding: info.Metadata.Get("Content-Encoding"),
		ETag:            info.ETag,
		LastModified:    info.LastModified,
	}
}

// Client wraps a MinIO S3 client scoped to a single bucket.
type Client struct {
	mc     *minio.Client
	bucket string
	region string
}

// New constructs a MinIO storage Client from application config.
func New(cfg config.Config) (*Client, error) {
	return NewWithParams(
		cfg.MinIOEndpoint,
		cfg.MinIOAccessKey,
		cfg.MinIOSecretKey,
		cfg.MinIOBucket,
		cfg.MinIORegion,
		cfg.MinIOUseSSL,
	)
}

// NewWithParams constructs a MinIO storage Client using explicit connection parameters.
func NewWithParams(endpoint, accessKey, secretKey, bucket, region string, useSSL bool) (*Client, error) {
	if strings.TrimSpace(endpoint) == "" {
		return nil, fmt.Errorf("storage: endpoint is required")
	}
	if strings.TrimSpace(bucket) == "" {
		return nil, fmt.Errorf("storage: bucket is required")
	}
	if strings.TrimSpace(region) == "" {
		region = "us-east-1"
	}

	mc, err := minio.New(endpoint, &minio.Options{
		Creds:        credentials.NewStaticV4(accessKey, secretKey, ""),
		Secure:       useSSL,
		Region:       region,
		BucketLookup: minio.BucketLookupPath,
	})
	if err != nil {
		return nil, fmt.Errorf("storage: init minio client: %w", err)
	}

	return &Client{
		mc:     mc,
		bucket: bucket,
		region: region,
	}, nil
}

// Bucket returns the configured bucket name.
func (c *Client) Bucket() string {
	return c.bucket
}

// EnsureBucket verifies the configured bucket exists, creating it if missing.
func (c *Client) EnsureBucket(ctx context.Context) error {
	exists, err := c.mc.BucketExists(ctx, c.bucket)
	if err != nil {
		return fmt.Errorf("storage: check bucket %q: %w", c.bucket, err)
	}
	if exists {
		return nil
	}
	if err := c.mc.MakeBucket(ctx, c.bucket, minio.MakeBucketOptions{Region: c.region}); err != nil {
		return fmt.Errorf("storage: create bucket %q: %w", c.bucket, err)
	}
	return nil
}

// PutStream uploads an object directly from an io.Reader.
// Pass size = -1 if the total stream size is unknown.
func (c *Client) PutStream(ctx context.Context, key string, r io.Reader, size int64, contentType, contentEncoding string) error {
	_, err := c.PutStreamWithSize(ctx, key, r, size, contentType, contentEncoding)
	return err
}

// PutStreamWithSize uploads an object directly from an io.Reader and returns the
// total bytes uploaded. Pass size = -1 if the total stream size is unknown.
func (c *Client) PutStreamWithSize(ctx context.Context, key string, r io.Reader, size int64, contentType, contentEncoding string) (int64, error) {
	start := time.Now()
	opts := minio.PutObjectOptions{
		ContentType:     contentType,
		ContentEncoding: contentEncoding,
	}
	if size < 0 {
		opts.PartSize = defaultMultipartPartSize
	}
	info, err := c.mc.PutObject(ctx, c.bucket, key, r, size, opts)
	metrics.StorageOpDurationSeconds.WithLabelValues("put").Observe(time.Since(start).Seconds())
	if err != nil {
		metrics.StorageOpsTotal.WithLabelValues("put", "error").Inc()
		return 0, fmt.Errorf("storage: put stream %q: %w", key, err)
	}
	metrics.StorageOpsTotal.WithLabelValues("put", "ok").Inc()
	if info.Size > 0 {
		metrics.StorageBytesTotal.WithLabelValues("upload").Add(float64(info.Size))
	}
	return info.Size, nil
}

// PutBytes uploads an in-memory byte slice to MinIO.
func (c *Client) PutBytes(ctx context.Context, key string, data []byte, contentType, contentEncoding string) error {
	return c.PutStream(ctx, key, bytes.NewReader(data), int64(len(data)), contentType, contentEncoding)
}

// PutFile uploads a local file to MinIO and returns the uploaded byte size.
func (c *Client) PutFile(ctx context.Context, key, filePath, contentType string) (int64, error) {
	start := time.Now()
	info, err := c.mc.FPutObject(ctx, c.bucket, key, filePath, minio.PutObjectOptions{
		ContentType: contentType,
	})
	metrics.StorageOpDurationSeconds.WithLabelValues("put").Observe(time.Since(start).Seconds())
	if err != nil {
		metrics.StorageOpsTotal.WithLabelValues("put", "error").Inc()
		return 0, fmt.Errorf("storage: put file %q -> %q: %w", filePath, key, err)
	}
	metrics.StorageOpsTotal.WithLabelValues("put", "ok").Inc()
	if info.Size > 0 {
		metrics.StorageBytesTotal.WithLabelValues("upload").Add(float64(info.Size))
	}
	return info.Size, nil
}

type countingReadCloser struct {
	io.ReadCloser
	direction string
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	if n > 0 {
		metrics.StorageBytesTotal.WithLabelValues(c.direction).Add(float64(n))
	}
	return n, err
}

// GetStream opens a streaming reader for an object and immediately validates its
// metadata via Stat() so missing-object errors surface before Read.
func (c *Client) GetStream(ctx context.Context, key string) (io.ReadCloser, ObjectInfo, error) {
	start := time.Now()
	obj, err := c.mc.GetObject(ctx, c.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		metrics.StorageOpDurationSeconds.WithLabelValues("get").Observe(time.Since(start).Seconds())
		metrics.StorageOpsTotal.WithLabelValues("get", storageErrLabel(err)).Inc()
		return nil, ObjectInfo{}, mapMinIOError("get object", key, err)
	}
	info, err := obj.Stat()
	metrics.StorageOpDurationSeconds.WithLabelValues("get").Observe(time.Since(start).Seconds())
	if err != nil {
		_ = obj.Close()
		metrics.StorageOpsTotal.WithLabelValues("get", storageErrLabel(err)).Inc()
		return nil, ObjectInfo{}, mapMinIOError("stat object", key, err)
	}
	metrics.StorageOpsTotal.WithLabelValues("get", "ok").Inc()
	return &countingReadCloser{ReadCloser: obj, direction: "download"}, objectInfoFromMinIO(info), nil
}

// GetStreamRange opens a streaming reader for a byte range of an object using
// S3 Range semantics (minio.GetObjectOptions.SetRange) and immediately validates
// metadata via Stat().
func (c *Client) GetStreamRange(ctx context.Context, key string, start, end int64) (io.ReadCloser, ObjectInfo, error) {
	t0 := time.Now()
	var opts minio.GetObjectOptions
	if err := opts.SetRange(start, end); err != nil {
		return nil, ObjectInfo{}, fmt.Errorf("storage: invalid range [%d, %d] for %q: %w", start, end, key, err)
	}
	obj, err := c.mc.GetObject(ctx, c.bucket, key, opts)
	if err != nil {
		metrics.StorageOpDurationSeconds.WithLabelValues("get").Observe(time.Since(t0).Seconds())
		metrics.StorageOpsTotal.WithLabelValues("get", storageErrLabel(err)).Inc()
		return nil, ObjectInfo{}, mapMinIOError("get object range", key, err)
	}
	info, err := obj.Stat()
	metrics.StorageOpDurationSeconds.WithLabelValues("get").Observe(time.Since(t0).Seconds())
	if err != nil {
		_ = obj.Close()
		metrics.StorageOpsTotal.WithLabelValues("get", storageErrLabel(err)).Inc()
		return nil, ObjectInfo{}, mapMinIOError("stat object range", key, err)
	}
	metrics.StorageOpsTotal.WithLabelValues("get", "ok").Inc()
	return &countingReadCloser{ReadCloser: obj, direction: "download"}, objectInfoFromMinIO(info), nil
}

// GetBytes downloads an entire object into memory.
func (c *Client) GetBytes(ctx context.Context, key string) ([]byte, error) {
	rc, info, err := c.GetStream(ctx, key)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	var buf bytes.Buffer
	if info.Size > 0 {
		buf.Grow(int(info.Size))
	}
	if _, err := io.Copy(&buf, rc); err != nil {
		return nil, fmt.Errorf("storage: read object %q: %w", key, err)
	}
	return buf.Bytes(), nil
}

// DownloadToFile streams an object to a local file atomically via a temporary sibling file.
func (c *Client) DownloadToFile(ctx context.Context, key, dstPath string) (int64, error) {
	dir := filepath.Dir(dstPath)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return 0, fmt.Errorf("storage: mkdir %q: %w", dir, err)
	}

	rc, _, err := c.GetStream(ctx, key)
	if err != nil {
		return 0, err
	}
	defer rc.Close()

	tmpFile, err := os.CreateTemp(dir, ".dl-*")
	if err != nil {
		return 0, fmt.Errorf("storage: create temp file in %q: %w", dir, err)
	}
	tmpName := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	n, err := io.Copy(tmpFile, rc)
	if err != nil {
		_ = tmpFile.Close()
		return 0, fmt.Errorf("storage: copy %q to %q: %w", key, dstPath, err)
	}
	if err := tmpFile.Close(); err != nil {
		return 0, fmt.Errorf("storage: close temp file for %q: %w", dstPath, err)
	}
	if err := os.Rename(tmpName, dstPath); err != nil {
		return 0, fmt.Errorf("storage: rename temp file to %q: %w", dstPath, err)
	}
	cleanup = false
	return n, nil
}

// Head returns object metadata without transferring the body.
func (c *Client) Head(ctx context.Context, key string) (ObjectInfo, error) {
	start := time.Now()
	info, err := c.mc.StatObject(ctx, c.bucket, key, minio.StatObjectOptions{})
	metrics.StorageOpDurationSeconds.WithLabelValues("head").Observe(time.Since(start).Seconds())
	if err != nil {
		metrics.StorageOpsTotal.WithLabelValues("head", storageErrLabel(err)).Inc()
		return ObjectInfo{}, mapMinIOError("head", key, err)
	}
	metrics.StorageOpsTotal.WithLabelValues("head", "ok").Inc()
	return objectInfoFromMinIO(info), nil
}

// Exists checks whether an object exists in the bucket.
func (c *Client) Exists(ctx context.Context, key string) (bool, error) {
	start := time.Now()
	_, err := c.mc.StatObject(ctx, c.bucket, key, minio.StatObjectOptions{})
	metrics.StorageOpDurationSeconds.WithLabelValues("head").Observe(time.Since(start).Seconds())
	if err == nil {
		metrics.StorageOpsTotal.WithLabelValues("head", "ok").Inc()
		return true, nil
	}
	if isMinIONotFound(err) {
		metrics.StorageOpsTotal.WithLabelValues("head", "not_found").Inc()
		return false, nil
	}
	metrics.StorageOpsTotal.WithLabelValues("head", "error").Inc()
	return false, fmt.Errorf("storage: exists %q: %w", key, err)
}

// DeleteObject removes a single object from MinIO.
func (c *Client) DeleteObject(ctx context.Context, key string) error {
	start := time.Now()
	err := c.mc.RemoveObject(ctx, c.bucket, key, minio.RemoveObjectOptions{})
	metrics.StorageOpDurationSeconds.WithLabelValues("delete").Observe(time.Since(start).Seconds())
	if err != nil {
		metrics.StorageOpsTotal.WithLabelValues("delete", storageErrLabel(err)).Inc()
		return mapMinIOError("delete", key, err)
	}
	metrics.StorageOpsTotal.WithLabelValues("delete", "ok").Inc()
	return nil
}

func storageErrLabel(err error) string {
	if isMinIONotFound(err) {
		return "not_found"
	}
	return "error"
}

// DeletePrefix recursively deletes all objects matching prefix and returns the count deleted.
func (c *Client) DeletePrefix(ctx context.Context, prefix string) (int, error) {
	if strings.TrimSpace(prefix) == "" {
		return 0, fmt.Errorf("storage: refusing DeletePrefix with empty prefix")
	}

	start := time.Now()
	listCtx, cancelList := context.WithCancel(ctx)
	defer cancelList()

	objectsCh := make(chan minio.ObjectInfo, 64)
	var (
		wg      sync.WaitGroup
		listErr error
		listed  int
	)

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(objectsCh)
		for obj := range c.mc.ListObjects(listCtx, c.bucket, minio.ListObjectsOptions{
			Prefix:    prefix,
			Recursive: true,
		}) {
			if obj.Err != nil {
				listErr = obj.Err
				return
			}
			listed++
			select {
			case objectsCh <- obj:
			case <-listCtx.Done():
				listErr = listCtx.Err()
				return
			}
		}
	}()

	var removeErrs []string
	failedCount := 0
	for rErr := range c.mc.RemoveObjects(ctx, c.bucket, objectsCh, minio.RemoveObjectsOptions{}) {
		if rErr.Err != nil {
			failedCount++
			removeErrs = append(removeErrs, fmt.Sprintf("%s: %v", rErr.ObjectName, rErr.Err))
		}
	}

	cancelList()
	wg.Wait()
	metrics.StorageOpDurationSeconds.WithLabelValues("delete_prefix").Observe(time.Since(start).Seconds())

	deleted := listed - failedCount
	if deleted < 0 {
		deleted = 0
	}
	if listErr != nil {
		metrics.StorageOpsTotal.WithLabelValues("delete_prefix", "error").Inc()
		return deleted, fmt.Errorf("storage: list prefix %q: %w", prefix, listErr)
	}
	if len(removeErrs) > 0 {
		metrics.StorageOpsTotal.WithLabelValues("delete_prefix", "error").Inc()
		return deleted, fmt.Errorf("storage: delete prefix %q errors: %s", prefix, strings.Join(removeErrs, "; "))
	}
	metrics.StorageOpsTotal.WithLabelValues("delete_prefix", "ok").Inc()
	return deleted, nil
}

// PresignGetURI returns a short-lived SigV4 presigned GET URI path+query
// (e.g. "/<bucket>/<key>?X-Amz-Algorithm=...") with scheme and host stripped,
// ready to concatenate directly onto Nginx X-Accel-Redirect prefixes.
func (c *Client) PresignGetURI(ctx context.Context, key string, ttl time.Duration, downloadFilename string) (string, error) {
	key = strings.TrimLeft(key, "/")
	if key == "" {
		return "", fmt.Errorf("storage: presign key is empty")
	}
	if ttl <= 0 {
		ttl = 60 * time.Second
	}

	reqParams := make(url.Values)
	if downloadFilename != "" {
		cleanName := sanitizeDownloadFilename(downloadFilename)
		if cleanName != "" {
			reqParams.Set("response-content-disposition", fmt.Sprintf(`attachment; filename="%s"`, cleanName))
		}
	}

	start := time.Now()
	u, err := c.mc.PresignedGetObject(ctx, c.bucket, key, ttl, reqParams)
	metrics.StorageOpDurationSeconds.WithLabelValues("presign").Observe(time.Since(start).Seconds())
	if err != nil {
		metrics.StorageOpsTotal.WithLabelValues("presign", "error").Inc()
		return "", fmt.Errorf("storage: presign get %q: %w", key, err)
	}
	metrics.StorageOpsTotal.WithLabelValues("presign", "ok").Inc()
	return u.RequestURI(), nil
}

func sanitizeDownloadFilename(name string) string {
	var b strings.Builder
	b.Grow(len(name))
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '.', r == '-', r == '_', r == ' ':
			b.WriteRune(r)
		}
	}
	return strings.TrimSpace(b.String())
}
