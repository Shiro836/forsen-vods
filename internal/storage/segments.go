package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
)

// SegmentIndexVersion is the current schema version of segments.json.
const SegmentIndexVersion = 1

// SegmentIndex is the unified segment timeline contract written to both
// archives/{id}/h264/segments.json (mpegts) and archives/{id}/av1/segments.json (fmp4).
type SegmentIndex struct {
	Version         int            `json:"version"`
	ArchiveID       string         `json:"archive_id"`
	Codec           string         `json:"codec"`
	Container       string         `json:"container"`
	Width           int            `json:"width"`
	Height          int            `json:"height"`
	FPS             float64        `json:"fps"`
	InitKey         string         `json:"init_key"`
	TotalDurationMS int64          `json:"total_duration_ms"`
	Segments        []SegmentEntry `json:"segments"`
}

// SegmentEntry describes one media segment in a SegmentIndex.
type SegmentEntry struct {
	Seq           int    `json:"seq"`
	Key           string `json:"key"`
	StartMS       int64  `json:"start_ms"`
	DurationMS    int64  `json:"duration_ms"`
	Bytes         int64  `json:"bytes"`
	Discontinuity bool   `json:"discontinuity"`
	Muted         bool   `json:"muted"`
	PDT           string `json:"pdt,omitempty"`
}

// EndMS returns the exclusive end timestamp (StartMS + DurationMS) of the segment.
func (e SegmentEntry) EndMS() int64 {
	return e.StartMS + e.DurationMS
}

// MarshalSegmentIndex serializes a SegmentIndex to JSON, defaulting Version to SegmentIndexVersion.
func MarshalSegmentIndex(idx *SegmentIndex) ([]byte, error) {
	if idx == nil {
		return nil, fmt.Errorf("storage: cannot marshal nil SegmentIndex")
	}
	cp := *idx
	if cp.Version == 0 {
		cp.Version = SegmentIndexVersion
	}
	if cp.Segments == nil {
		cp.Segments = []SegmentEntry{}
	}
	data, err := json.Marshal(&cp)
	if err != nil {
		return nil, fmt.Errorf("storage: marshal segment index: %w", err)
	}
	return data, nil
}

// UnmarshalSegmentIndex decodes a JSON-encoded SegmentIndex.
func UnmarshalSegmentIndex(data []byte) (*SegmentIndex, error) {
	var idx SegmentIndex
	if err := json.Unmarshal(data, &idx); err != nil {
		return nil, fmt.Errorf("storage: unmarshal segment index: %w", err)
	}
	if idx.Version != SegmentIndexVersion {
		return nil, fmt.Errorf("storage: unsupported segment index version %d", idx.Version)
	}
	if idx.Segments == nil {
		idx.Segments = []SegmentEntry{}
	}
	return &idx, nil
}

// FindOverlappingRange finds the minimal contiguous inclusive slice [firstIdx, lastIdx]
// of segments overlapping the half-open time range [startMS, endMS) using binary search.
// Segments must be ordered by StartMS ascending (non-overlapping).
func (idx *SegmentIndex) FindOverlappingRange(startMS, endMS int64) (firstIdx, lastIdx int, ok bool) {
	if idx == nil || len(idx.Segments) == 0 || endMS <= startMS {
		return 0, 0, false
	}

	n := len(idx.Segments)

	// First segment whose end is strictly after startMS.
	firstIdx = sort.Search(n, func(i int) bool {
		return idx.Segments[i].EndMS() > startMS
	})
	if firstIdx >= n {
		return 0, 0, false
	}
	if idx.Segments[firstIdx].StartMS >= endMS {
		return 0, 0, false
	}

	// First segment whose start is at or after endMS; the previous segment is lastIdx.
	afterLast := sort.Search(n, func(i int) bool {
		return idx.Segments[i].StartMS >= endMS
	})
	lastIdx = afterLast - 1
	if lastIdx < firstIdx {
		return 0, 0, false
	}

	return firstIdx, lastIdx, true
}

// PutSegmentIndex marshals and uploads a SegmentIndex JSON object to MinIO.
func (c *Client) PutSegmentIndex(ctx context.Context, key string, idx *SegmentIndex) error {
	data, err := MarshalSegmentIndex(idx)
	if err != nil {
		return err
	}
	return c.PutBytes(ctx, key, data, "application/json", "")
}

// GetSegmentIndex downloads and parses a SegmentIndex JSON object from MinIO.
func (c *Client) GetSegmentIndex(ctx context.Context, key string) (*SegmentIndex, error) {
	data, err := c.GetBytes(ctx, key)
	if err != nil {
		return nil, err
	}
	return UnmarshalSegmentIndex(data)
}
