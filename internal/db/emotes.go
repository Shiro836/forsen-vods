package db

import (
	"context"
	"fmt"

	sq "github.com/Masterminds/squirrel"
)

var emoteAssetColumns = []string{
	"provider", "external_id", "scale", "storage_key",
	"width", "height", "animated", "zero_width", "content_type", "created_at",
}

// GetEmoteAsset looks up a single deduplicated emote or badge asset by primary key.
func (s *Store) GetEmoteAsset(ctx context.Context, provider, externalID, scale string) (*EmoteAsset, error) {
	var a EmoteAsset
	q := psql.Select(emoteAssetColumns...).
		From("emote_assets").
		Where(sq.Eq{"provider": provider, "external_id": externalID, "scale": scale})
	err := queryRowSQL(ctx, s.pool, q).Scan(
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
	q := psql.Insert("emote_assets").
		Columns("provider", "external_id", "scale", "storage_key", "width", "height", "animated", "zero_width", "content_type").
		Values(asset.Provider, asset.ExternalID, asset.Scale, asset.StorageKey, asset.Width, asset.Height, asset.Animated, asset.ZeroWidth, asset.ContentType).
		Suffix("ON CONFLICT (provider, external_id, scale) DO NOTHING")
	if _, err := execSQL(ctx, s.pool, q); err != nil {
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

	q := psql.Select(emoteAssetColumns...).
		From("emote_assets").
		Where(sq.Eq{"provider": provider, "scale": scale}).
		Where(sq.Expr("external_id = ANY(?)", externalIDs))
	rows, err := querySQL(ctx, s.pool, q)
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
