package chat

import (
	"context"
	"log/slog"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
)

const vodEmoteMirrorWorkers = 8

// ArchiveManifestUpdater is the narrow DB contract for updating chat manifest metadata.
type ArchiveManifestUpdater interface {
	UpdateArchiveEmoteManifest(ctx context.Context, archiveID uuid.UUID, manifestKey string, chunkCount int) error
}

// VODImporter imports historical VOD chat replay from JustLog into the identical
// 5-minute gzipped chunk & manifest.json format used by LiveRecorder.
type VODImporter struct {
	db       ArchiveManifestUpdater
	store    ObjectWriter
	mirror   *EmoteMirror
	bucketMS int64
	logger   *slog.Logger
}

// NewVODImporter constructs a VODImporter from application config and narrow storage/DB interfaces.
func NewVODImporter(
	cfg config.Config,
	database ArchiveManifestUpdater,
	store ObjectWriter,
	mirror *EmoteMirror,
	logger *slog.Logger,
) *VODImporter {
	bucketMS := cfg.ChatChunkDurationMS
	if bucketMS <= 0 {
		bucketMS = DefaultBucketMS
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &VODImporter{
		db:       database,
		store:    store,
		mirror:   mirror,
		bucketMS: bucketMS,
		logger:   logger,
	}
}
