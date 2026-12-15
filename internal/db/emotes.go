package db

import (
	"context"
	"fmt"
)

// GetEmoteAsset looks up a single deduplicated emote or badge asset by primary key.
func (s *Store) GetEmoteAsset(ctx context.Context, provider, externalID, scale string) (*EmoteAsset, error) {
	var a EmoteAsset
	err := s.pool.QueryRow(ctx, `
		SELECT provider, external_id, scale, storage_key, width, height, animated, zero_width, content_type, created_at
		FROM emote_assets
		WHERE provider = $1 AND external_id = $2 AND scale = $3
	`, provider, externalID, scale).Scan(
		&a.Provider, &a.ExternalID, &a.Scale, &a.StorageKey,
		&a.Width, &a.Height, &a.Animated, &a.ZeroWidth, &a.ContentType, &a.CreatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("db: get emote asset %s/%s/%s: %w", provider, externalID, scale, mapNotFound(err))
	}
	return &a, nil
}

// UpsertEmoteAsset records a mirrored emote/badge asset in the deduplicated registry.
// Existing entries are preserved via ON CONFLICT DO NOTHING.
func (s *Store) UpsertEmoteAsset(ctx context.Context, asset EmoteAsset) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO emote_assets (
			provider, external_id, scale, storage_key,
			width, height, animated, zero_width, content_type
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (provider, external_id, scale) DO NOTHING
	`,
		asset.Provider, asset.ExternalID, asset.Scale, asset.StorageKey,
		asset.Width, asset.Height, asset.Animated, asset.ZeroWidth, asset.ContentType,
	)
	if err != nil {
		return fmt.Errorf("db: upsert emote asset %s/%s/%s: %w", asset.Provider, asset.ExternalID, asset.Scale, err)
	}
	return nil
}

// ListExistingEmoteKeys performs a batch lookup of already-mirrored emote assets
// for a single provider and scale, returning a map keyed by external_id.
func (s *Store) ListExistingEmoteKeys(ctx context.Context, provider, scale string, externalIDs []string) (map[string]EmoteAsset, error) {
	result := make(map[string]EmoteAsset, len(externalIDs))
	if len(externalIDs) == 0 {
		return result, nil
	}

	rows, err := s.pool.Query(ctx, `
		SELECT provider, external_id, scale, storage_key, width, height, animated, zero_width, content_type, created_at
		FROM emote_assets
		WHERE provider = $1 AND scale = $2 AND external_id = ANY($3)
	`, provider, scale, externalIDs)
	if err != nil {
		return nil, fmt.Errorf("db: list existing emote keys (%s/%s): %w", provider, scale, err)
	}
	defer rows.Close()

	for rows.Next() {
		var a EmoteAsset
		if err := rows.Scan(
			&a.Provider, &a.ExternalID, &a.Scale, &a.StorageKey,
			&a.Width, &a.Height, &a.Animated, &a.ZeroWidth, &a.ContentType, &a.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("db: scan existing emote asset: %w", err)
		}
		result[a.ExternalID] = a
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate existing emote assets: %w", err)
	}
	return result, nil
}
