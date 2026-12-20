package storage

import (
	"context"

	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

// PutSegmentIndex marshals and uploads a SegmentIndex JSON object to MinIO.
func (c *Client) PutSegmentIndex(ctx context.Context, key string, idx *mediautil.SegmentIndex) error {
	data, err := mediautil.MarshalSegmentIndex(idx)
	if err != nil {
		return err
	}
	return c.PutBytes(ctx, key, data, "application/json", "")
}

// GetSegmentIndex downloads and parses a SegmentIndex JSON object from MinIO.
func (c *Client) GetSegmentIndex(ctx context.Context, key string) (*mediautil.SegmentIndex, error) {
	data, err := c.GetBytes(ctx, key)
	if err != nil {
		return nil, err
	}
	return mediautil.UnmarshalSegmentIndex(data)
}
