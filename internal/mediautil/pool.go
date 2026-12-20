package mediautil

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// RunPool processes items across at most workers goroutines, cancelling the
// derived context on the first error and waiting for all workers to finish
// before returning.
func RunPool[T any](ctx context.Context, items []T, workers int, fn func(context.Context, T) error) error {
	if len(items) == 0 {
		return nil
	}
	if workers < 1 {
		workers = 1
	}
	if workers > len(items) {
		workers = len(items)
	}

	poolCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		next     atomic.Int64
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)

	setErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if poolCtx.Err() != nil {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= len(items) {
					return
				}
				if err := fn(poolCtx, items[idx]); err != nil {
					setErr(err)
					return
				}
			}
		}()
	}

	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

// FileDownloader is the narrow consumer-side interface satisfied by object
// storage clients for downloading media objects to local files.
type FileDownloader interface {
	GetFile(ctx context.Context, key, dstPath string) error
}

// DownloadTask pairs an object storage key with its destination local file path.
type DownloadTask struct {
	Key     string
	DstPath string
}

// DownloadFiles fetches all tasks concurrently using at most concurrency workers,
// aborting remaining downloads on the first failure.
func DownloadFiles(ctx context.Context, dl FileDownloader, tasks []DownloadTask, concurrency int) error {
	if len(tasks) == 0 {
		return nil
	}
	if dl == nil {
		return fmt.Errorf("mediautil: file downloader is required")
	}
	return RunPool(ctx, tasks, concurrency, func(ctx context.Context, task DownloadTask) error {
		return dl.GetFile(ctx, task.Key, task.DstPath)
	})
}

// RunSlotPool processes items across len(slots) fixed worker slots (for example,
// GPU NVENC session slots such as [0,0,0,0,1,1]), passing each worker's slot index
// and slot value to fn and cancelling on the first error.
func RunSlotPool[T any, S any](
	ctx context.Context,
	items []T,
	slots []S,
	fn func(ctx context.Context, slotIdx int, slot S, itemIdx int, item T) error,
) error {
	if len(items) == 0 {
		return nil
	}
	if len(slots) == 0 {
		return fmt.Errorf("mediautil: at least one worker slot is required")
	}
	activeSlots := slots
	if len(activeSlots) > len(items) {
		activeSlots = activeSlots[:len(items)]
	}

	poolCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		next     atomic.Int64
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)

	setErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	for slotIdx, slotVal := range activeSlots {
		wg.Add(1)
		go func(sIdx int, sVal S) {
			defer wg.Done()
			for {
				if poolCtx.Err() != nil {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= len(items) {
					return
				}
				if err := fn(poolCtx, sIdx, sVal, idx, items[idx]); err != nil {
					setErr(err)
					return
				}
			}
		}(slotIdx, slotVal)
	}

	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}
