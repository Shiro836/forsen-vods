package storage

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/Shiro836/forsen-vods/internal/config"
)

const defaultMultipartPartSize uint64 = 16 * 1024 * 1024 // 16 MiB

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
	opts := minio.PutObjectOptions{
		ContentType:     contentType,
		ContentEncoding: contentEncoding,
	}
	if size < 0 {
		opts.PartSize = defaultMultipartPartSize
	}
	if _, err := c.mc.PutObject(ctx, c.bucket, key, r, size, opts); err != nil {
		return fmt.Errorf("storage: put stream %q: %w", key, err)
	}
	return nil
}

// PutBytes uploads an in-memory byte slice to MinIO.
func (c *Client) PutBytes(ctx context.Context, key string, data []byte, contentType, contentEncoding string) error {
	return c.PutStream(ctx, key, bytes.NewReader(data), int64(len(data)), contentType, contentEncoding)
}

// PutFile uploads a local file to MinIO and returns the uploaded byte size.
func (c *Client) PutFile(ctx context.Context, key, filePath, contentType string) (int64, error) {
	info, err := c.mc.FPutObject(ctx, c.bucket, key, filePath, minio.PutObjectOptions{
		ContentType: contentType,
	})
	if err != nil {
		return 0, fmt.Errorf("storage: put file %q -> %q: %w", filePath, key, err)
	}
	return info.Size, nil
}

// GetStream opens a streaming reader for an object and immediately validates its
// metadata via Stat() so missing-object errors surface before Read.
func (c *Client) GetStream(ctx context.Context, key string) (io.ReadCloser, minio.ObjectInfo, error) {
	obj, err := c.mc.GetObject(ctx, c.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, minio.ObjectInfo{}, fmt.Errorf("storage: get object %q: %w", key, err)
	}
	info, err := obj.Stat()
	if err != nil {
		_ = obj.Close()
		return nil, minio.ObjectInfo{}, fmt.Errorf("storage: stat object %q: %w", key, err)
	}
	return obj, info, nil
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
func (c *Client) Head(ctx context.Context, key string) (minio.ObjectInfo, error) {
	info, err := c.mc.StatObject(ctx, c.bucket, key, minio.StatObjectOptions{})
	if err != nil {
		return minio.ObjectInfo{}, fmt.Errorf("storage: head %q: %w", key, err)
	}
	return info, nil
}

// Exists checks whether an object exists in the bucket.
func (c *Client) Exists(ctx context.Context, key string) (bool, error) {
	_, err := c.mc.StatObject(ctx, c.bucket, key, minio.StatObjectOptions{})
	if err == nil {
		return true, nil
	}
	resp := minio.ToErrorResponse(err)
	if resp.Code == "NoSuchKey" || resp.Code == "NoSuchObject" || resp.StatusCode == http.StatusNotFound {
		return false, nil
	}
	return false, fmt.Errorf("storage: exists %q: %w", key, err)
}

// DeleteObject removes a single object from MinIO.
func (c *Client) DeleteObject(ctx context.Context, key string) error {
	if err := c.mc.RemoveObject(ctx, c.bucket, key, minio.RemoveObjectOptions{}); err != nil {
		return fmt.Errorf("storage: delete %q: %w", key, err)
	}
	return nil
}

// DeletePrefix recursively deletes all objects matching prefix and returns the count deleted.
func (c *Client) DeletePrefix(ctx context.Context, prefix string) (int, error) {
	if strings.TrimSpace(prefix) == "" {
		return 0, fmt.Errorf("storage: refusing DeletePrefix with empty prefix")
	}

	objectsCh := make(chan minio.ObjectInfo, 64)
	var listErr error
	listed := 0

	go func() {
		defer close(objectsCh)
		for obj := range c.mc.ListObjects(ctx, c.bucket, minio.ListObjectsOptions{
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
			case <-ctx.Done():
				listErr = ctx.Err()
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

	deleted := listed - failedCount
	if deleted < 0 {
		deleted = 0
	}
	if listErr != nil {
		return deleted, fmt.Errorf("storage: list prefix %q: %w", prefix, listErr)
	}
	if len(removeErrs) > 0 {
		return deleted, fmt.Errorf("storage: delete prefix %q errors: %s", prefix, strings.Join(removeErrs, "; "))
	}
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

	u, err := c.mc.PresignedGetObject(ctx, c.bucket, key, ttl, reqParams)
	if err != nil {
		return "", fmt.Errorf("storage: presign get %q: %w", key, err)
	}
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
