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

func scanEmoteAsset(row Row) (EmoteAsset, error) {
	var a EmoteAsset
	err := row.Scan(
		&a.Provider, &a.ExternalID, &a.Scale, &a.StorageKey,
		&a.Width, &a.Height, &a.Animated, &a.ZeroWidth, &a.ContentType, &a.CreatedAt,
	)
	return a, err
}

func (s *Store) GetEmoteAsset(ctx context.Context, provider, externalID, scale string) (*EmoteAsset, error) {
	q := Psql.Select(emoteAssetColumns...).
		From("emote_assets").
		Where(sq.Eq{"provider": provider, "external_id": externalID, "scale": scale})
	a, err := scanEmoteAsset(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: get emote asset %s/%s/%s: %w", provider, externalID, scale, err)
	}
	return &a, nil
}

func (s *Store) UpsertEmoteAsset(ctx context.Context, asset EmoteAsset) error {
	q := Psql.Insert("emote_assets").
		Columns("provider", "external_id", "scale", "storage_key", "width", "height", "animated", "zero_width", "content_type").
		Values(asset.Provider, asset.ExternalID, asset.Scale, asset.StorageKey, asset.Width, asset.Height, asset.Animated, asset.ZeroWidth, asset.ContentType).
		Suffix(OnConflictDoNothing("provider", "external_id", "scale"))
	if _, err := s.Exec(ctx, q); err != nil {
		return fmt.Errorf("db: upsert emote asset %s/%s/%s: %w", asset.Provider, asset.ExternalID, asset.Scale, err)
	}
	return nil
}

func (s *Store) ListExistingEmoteKeys(ctx context.Context, provider, scale string, externalIDs []string) (map[string]EmoteAsset, error) {
	result := make(map[string]EmoteAsset, len(externalIDs))
	if len(externalIDs) == 0 {
		return result, nil
	}

	q := Psql.Select(emoteAssetColumns...).
		From("emote_assets").
		Where(sq.Eq{"provider": provider, "scale": scale}).
		Where(sq.Expr("external_id = ANY(?)", externalIDs))
	assets, err := CollectRows(ctx, s, q, scanEmoteAsset)
	if err != nil {
		return nil, fmt.Errorf("db: list existing emote keys (%s/%s): %w", provider, scale, err)
	}
	for _, a := range assets {
		result[a.ExternalID] = a
	}
	return result, nil
}
