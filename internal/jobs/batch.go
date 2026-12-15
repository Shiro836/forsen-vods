package jobs

import (
	"fmt"

	"github.com/google/uuid"
)

// BatchBuilder constructs a CreateBatchParams DAG using a fluent API.
type BatchBuilder struct {
	name      string
	archiveID *uuid.UUID
	createdBy string
	jobs      []BatchJobParams
}

// JobHandle references a job added to a BatchBuilder so callers can chain
// dependencies and per-job options fluently.
type JobHandle struct {
	builder *BatchBuilder
	index   int
}

// NewBatch starts building a new job batch with the given human-readable name.
func NewBatch(name string) *BatchBuilder {
	return &BatchBuilder{
		name: name,
	}
}

// WithArchiveID associates the batch with an archive ID. Jobs in the batch
// without an explicit ArchiveID inherit this value in Params().
func (b *BatchBuilder) WithArchiveID(id uuid.UUID) *BatchBuilder {
	idCopy := id
	b.archiveID = &idCopy
	return b
}

// WithCreatedBy records the actor (e.g. Twitch login or "system") creating the batch.
func (b *BatchBuilder) WithCreatedBy(login string) *BatchBuilder {
	b.createdBy = login
	return b
}

// Add appends a new job to the batch and returns a JobHandle for chaining options.
func (b *BatchBuilder) Add(jobType, label string, payload any) JobHandle {
	idx := len(b.jobs)
	b.jobs = append(b.jobs, BatchJobParams{
		CreateJobParams: CreateJobParams{
			JobType: jobType,
			Label:   label,
			Payload: payload,
		},
	})
	return JobHandle{builder: b, index: idx}
}

// Index returns the 0-based index of this job within the batch.
func (h JobHandle) Index() int {
	return h.index
}

// After declares that this job depends on all given upstream JobHandles.
func (h JobHandle) After(deps ...JobHandle) JobHandle {
	if h.builder == nil || h.index < 0 || h.index >= len(h.builder.jobs) {
		return h
	}
	existing := make(map[int]struct{}, len(h.builder.jobs[h.index].DependsOn))
	for _, d := range h.builder.jobs[h.index].DependsOn {
		existing[d] = struct{}{}
	}
	for _, dep := range deps {
		if _, dup := existing[dep.index]; dup {
			continue
		}
		existing[dep.index] = struct{}{}
		h.builder.jobs[h.index].DependsOn = append(h.builder.jobs[h.index].DependsOn, dep.index)
	}
	return h
}

// WithPriority sets the scheduling priority for this job (higher runs first).
func (h JobHandle) WithPriority(priority int) JobHandle {
	if h.builder != nil && h.index >= 0 && h.index < len(h.builder.jobs) {
		h.builder.jobs[h.index].Priority = priority
	}
	return h
}

// WithRetries sets the maximum retry attempts for transient failures.
func (h JobHandle) WithRetries(maxRetries int) JobHandle {
	if h.builder != nil && h.index >= 0 && h.index < len(h.builder.jobs) {
		h.builder.jobs[h.index].MaxRetries = maxRetries
	}
	return h
}

// WithTimeout sets the stale-heartbeat timeout in seconds for this job.
func (h JobHandle) WithTimeout(seconds int) JobHandle {
	if h.builder != nil && h.index >= 0 && h.index < len(h.builder.jobs) {
		h.builder.jobs[h.index].TimeoutSeconds = seconds
	}
	return h
}

// WithArchiveID overrides the archive ID for this specific job.
func (h JobHandle) WithArchiveID(id uuid.UUID) JobHandle {
	if h.builder != nil && h.index >= 0 && h.index < len(h.builder.jobs) {
		idCopy := id
		h.builder.jobs[h.index].ArchiveID = &idCopy
	}
	return h
}

// Params materializes the CreateBatchParams snapshot ready for EnqueueBatch.
func (b *BatchBuilder) Params() *CreateBatchParams {
	jobsCopy := make([]BatchJobParams, len(b.jobs))
	for i, j := range b.jobs {
		jobsCopy[i] = j
		if len(j.DependsOn) > 0 {
			jobsCopy[i].DependsOn = append([]int(nil), j.DependsOn...)
		}
		if jobsCopy[i].ArchiveID == nil && b.archiveID != nil {
			idCopy := *b.archiveID
			jobsCopy[i].ArchiveID = &idCopy
		}
	}
	var batchArchiveID *uuid.UUID
	if b.archiveID != nil {
		idCopy := *b.archiveID
		batchArchiveID = &idCopy
	}
	return &CreateBatchParams{
		Name:      b.name,
		ArchiveID: batchArchiveID,
		CreatedBy: b.createdBy,
		Jobs:      jobsCopy,
	}
}

// ValidateDAG verifies that all job dependency indices are in bounds, contain
// no self-dependencies, and form an acyclic graph using Kahn's algorithm.
func ValidateDAG(jobs []BatchJobParams) error {
	n := len(jobs)
	if n == 0 {
		return nil
	}

	inDegree := make([]int, n)
	dependents := make([][]int, n)

	for i, job := range jobs {
		seen := make(map[int]struct{}, len(job.DependsOn))
		for _, dep := range job.DependsOn {
			if dep < 0 || dep >= n {
				return fmt.Errorf("jobs: job %d has out-of-range dependency index %d (batch size %d)", i, dep, n)
			}
			if dep == i {
				return fmt.Errorf("jobs: job %d depends on itself: %w", i, ErrCycleDetected)
			}
			if _, dup := seen[dep]; dup {
				continue
			}
			seen[dep] = struct{}{}
			dependents[dep] = append(dependents[dep], i)
			inDegree[i]++
		}
	}

	queue := make([]int, 0, n)
	for i := 0; i < n; i++ {
		if inDegree[i] == 0 {
			queue = append(queue, i)
		}
	}

	visited := 0
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		visited++

		for _, next := range dependents[curr] {
			inDegree[next]--
			if inDegree[next] == 0 {
				queue = append(queue, next)
			}
		}
	}

	if visited != n {
		return fmt.Errorf("%w: %d of %d jobs are part of or blocked by a cycle", ErrCycleDetected, n-visited, n)
	}
	return nil
}
