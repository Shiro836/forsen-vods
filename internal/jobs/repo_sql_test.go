package jobs

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
)

func TestPGRepoQueryBuildersDollarPlaceholders(t *testing.T) {
	claimSQL, claimArgs, err := buildClaimQuery("host:io:1", []string{TypeReconcileVOD, TypeStitchGaps}).ToSql()
	if err != nil {
		t.Fatalf("buildClaimQuery: %v", err)
	}
	if strings.Contains(claimSQL, "?") {
		t.Fatalf("unexpected '?' in claimSQL:\n%s", claimSQL)
	}
	if len(claimArgs) != 6 {
		t.Fatalf("claimArgs len = %d, want 6 (%v)", len(claimArgs), claimArgs)
	}
	for _, needle := range []string{
		"WITH next_job AS (SELECT j.id AS next_id FROM jobs j",
		"NOT EXISTS (SELECT 1 FROM job_dependencies d JOIN jobs dep ON dep.id = d.depends_on WHERE d.job_id = j.id AND dep.status <> $2)",
		"FOR UPDATE OF j SKIP LOCKED)",
		"UPDATE jobs SET",
		"RETURNING jobs.id,",
	} {
		if !strings.Contains(claimSQL, needle) {
			t.Errorf("claimSQL missing %q:\n%s", needle, claimSQL)
		}
	}

	retrySQL, retryArgs, err := buildRetryJobsUpdate().Where(sq.Eq{"id": uuid.New()}).ToSql()
	if err != nil {
		t.Fatalf("buildRetryJobsUpdate: %v", err)
	}
	if strings.Contains(retrySQL, "?") {
		t.Fatalf("unexpected '?' in retrySQL:\n%s", retrySQL)
	}
	if len(retryArgs) < 4 {
		t.Fatalf("retryArgs len = %d, want >= 4", len(retryArgs))
	}
	if !strings.Contains(retrySQL, "CASE WHEN EXISTS (SELECT 1 FROM job_dependencies d") {
		t.Errorf("retrySQL missing CASE EXISTS subquery:\n%s", retrySQL)
	}

	cascSQL, cascArgs, err := buildCascadeDescendantsUpdate(sq.Eq{"d.depends_on": uuid.New()}, StatusCancelled).ToSql()
	if err != nil {
		t.Fatalf("buildCascadeDescendantsUpdate: %v", err)
	}
	if strings.Contains(cascSQL, "?") {
		t.Fatalf("unexpected '?' in cascSQL:\n%s", cascSQL)
	}
	if len(cascArgs) != 4 {
		t.Fatalf("cascArgs len = %d, want 4", len(cascArgs))
	}
	for _, needle := range []string{
		"WITH RECURSIVE descendants AS (",
		"UNION SELECT d.job_id FROM job_dependencies d INNER JOIN descendants anc ON d.depends_on = anc.job_id)",
		"id IN (SELECT job_id FROM descendants)",
	} {
		if !strings.Contains(cascSQL, needle) {
			t.Errorf("cascSQL missing %q:\n%s", needle, cascSQL)
		}
	}

	sumSQL, sumArgs, err := buildListBatchSummariesQuery(25).ToSql()
	if err != nil {
		t.Fatalf("buildListBatchSummariesQuery: %v", err)
	}
	if strings.Contains(sumSQL, "?") || len(sumArgs) != 0 {
		t.Fatalf("unexpected sumSQL/args: %s (%v)", sumSQL, sumArgs)
	}
	if !strings.Contains(sumSQL, "WITH recent_batches AS (SELECT id, name, archive_id, created_by, created_at FROM job_batches ORDER BY created_at DESC LIMIT 25)") {
		t.Errorf("sumSQL missing recent_batches CTE:\n%s", sumSQL)
	}

	existsSQL, existsArgs, err := buildActiveArchiveJobsExistsQuery(uuid.New(), []string{TypeTranscodeAV1}).ToSql()
	if err != nil {
		t.Fatalf("buildActiveArchiveJobsExistsQuery: %v", err)
	}
	if strings.Contains(existsSQL, "?") || len(existsArgs) != 5 {
		t.Fatalf("unexpected existsSQL/args (%d): %s", len(existsArgs), existsSQL)
	}
	if !strings.HasPrefix(existsSQL, "SELECT EXISTS (") || !strings.HasSuffix(existsSQL, ")") {
		t.Errorf("existsSQL = %s", existsSQL)
	}
}

type fakeWakeupListener struct {
	ready   chan struct{}
	trigger chan string
}

func (f *fakeWakeupListener) Listen(ctx context.Context, channel string, onNotify func(payload string)) error {
	if channel != wakeupChannelName {
		return nil
	}
	select {
	case f.ready <- struct{}{}:
	default:
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case payload := <-f.trigger:
			onNotify(payload)
		}
	}
}

func TestPoolWakeupListenerTriggersLane(t *testing.T) {
	repo := newMemRepo()
	listener := &fakeWakeupListener{
		ready:   make(chan struct{}, 1),
		trigger: make(chan string, 4),
	}

	pool := NewPool(repo, nil, nil, PoolConfig{
		PollInterval:   5 * time.Second,
		ReapInterval:   5 * time.Second,
		WakeupListener: listener,
	})
	pool.AddLane("io", 1, TypeImportChat)

	var handled atomic.Bool
	doneCh := make(chan struct{})
	pool.Handle(TypeImportChat, func(ctx context.Context, job *Job) error {
		handled.Store(true)
		close(doneCh)
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	poolDone := make(chan struct{})
	go func() {
		defer close(poolDone)
		pool.Run(ctx)
	}()

	<-listener.ready
	if _, err := repo.CreateJob(ctx, &CreateJobParams{JobType: TypeImportChat, Label: "wake"}, nil); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	listener.trigger <- TypeImportChat

	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		cancel()
		<-poolDone
		t.Fatal("WakeupListener did not wake lane promptly")
	}

	cancel()
	<-poolDone
	if !handled.Load() {
		t.Fatal("expected job handler to execute")
	}
}
