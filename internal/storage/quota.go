package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// ErrInsufficientScratchSpace is returned when available free space on the
// scratch filesystem is below the configured safety floor.
var ErrInsufficientScratchSpace = errors.New("storage: insufficient scratch space")

// QuotaGuard protects ephemeral scratch operations by enforcing path confinement
// under baseDir (never "/") and a strict statfs free-space floor.
type QuotaGuard struct {
	baseDir    string
	minFreeGiB int
}

// NewQuotaGuard validates baseDir, creates it with 0750 permissions if absent,
// and returns a configured QuotaGuard.
func NewQuotaGuard(baseDir string, minFreeGiB int) (*QuotaGuard, error) {
	if strings.TrimSpace(baseDir) == "" {
		return nil, fmt.Errorf("storage: scratch baseDir is required")
	}
	clean := filepath.Clean(baseDir)
	if !filepath.IsAbs(clean) {
		return nil, fmt.Errorf("storage: scratch baseDir must be absolute, got %q", baseDir)
	}
	if clean == "/" {
		return nil, fmt.Errorf("storage: refusing to use '/' as scratch baseDir")
	}
	if minFreeGiB < 1 {
		return nil, fmt.Errorf("storage: minFreeGiB must be >= 1, got %d", minFreeGiB)
	}

	if err := os.MkdirAll(clean, 0o750); err != nil {
		return nil, fmt.Errorf("storage: create scratch dir %q: %w", clean, err)
	}

	return &QuotaGuard{
		baseDir:    clean,
		minFreeGiB: minFreeGiB,
	}, nil
}

// BaseDir returns the cleaned absolute scratch root directory.
func (q *QuotaGuard) BaseDir() string {
	return q.baseDir
}

// MinFreeGiB returns the configured default minimum free GiB floor.
func (q *QuotaGuard) MinFreeGiB() int {
	return q.minFreeGiB
}

// SpaceBytes queries syscall.Statfs on baseDir and returns (freeBytes, totalBytes).
func (q *QuotaGuard) SpaceBytes() (freeBytes, totalBytes uint64, err error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(q.baseDir, &st); err != nil {
		return 0, 0, fmt.Errorf("storage: statfs %q: %w", q.baseDir, err)
	}
	bsize := uint64(st.Bsize)
	return uint64(st.Bavail) * bsize, uint64(st.Blocks) * bsize, nil
}

// FreeGiB queries syscall.Statfs on baseDir and returns the free space
// available to unprivileged users in GiB.
func (q *QuotaGuard) FreeGiB() (float64, error) {
	freeBytes, _, err := q.SpaceBytes()
	if err != nil {
		return 0, err
	}
	return float64(freeBytes) / float64(1<<30), nil
}

// RequireFree checks that baseDir has at least minFreeGiB GiB free.
// If minFreeGiB <= 0, the QuotaGuard's configured default floor is used.
func (q *QuotaGuard) RequireFree(minFreeGiB int) error {
	floor := minFreeGiB
	if floor <= 0 {
		floor = q.minFreeGiB
	}
	free, err := q.FreeGiB()
	if err != nil {
		return err
	}
	if free < float64(floor) {
		return fmt.Errorf("%w: %.2f GiB free in %s, require at least %d GiB",
			ErrInsufficientScratchSpace, free, q.baseDir, floor)
	}
	return nil
}

// EnsureDir validates subpath (blocking traversal, absolute paths, null bytes,
// and backslashes), creates the subdirectory under baseDir, and returns its absolute path.
func (q *QuotaGuard) EnsureDir(subpath string) (string, error) {
	if strings.TrimSpace(subpath) == "" {
		return "", fmt.Errorf("storage: subpath is required")
	}
	if strings.ContainsRune(subpath, 0) || strings.ContainsRune(subpath, '\\') {
		return "", fmt.Errorf("storage: invalid characters in subpath %q", subpath)
	}
	if filepath.IsAbs(subpath) {
		return "", fmt.Errorf("storage: subpath must be relative, got %q", subpath)
	}

	cleanedSub := filepath.Clean(subpath)
	if cleanedSub == "." || cleanedSub == ".." || strings.HasPrefix(cleanedSub, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("storage: subpath %q escapes scratch root", subpath)
	}

	full := filepath.Join(q.baseDir, cleanedSub)
	rel, err := filepath.Rel(q.baseDir, full)
	if err != nil {
		return "", fmt.Errorf("storage: resolve subpath %q: %w", subpath, err)
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("storage: subpath %q escapes scratch root", subpath)
	}

	if err := os.MkdirAll(full, 0o750); err != nil {
		return "", fmt.Errorf("storage: create scratch subdir %q: %w", full, err)
	}
	return full, nil
}
