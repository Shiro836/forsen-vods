-- Additive migration: DAG-based Job Queue & Batch Pipeline Tables
-- Existing transcode_jobs and clip_jobs tables are preserved untouched.

-- 1. Job Batches (logical DAG pipelines, e.g. post-stream ingest / backfill)
CREATE TABLE job_batches (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        TEXT NOT NULL,
    archive_id  UUID REFERENCES archives(id) ON DELETE SET NULL,
    created_by  TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. DAG Jobs Queue
CREATE TABLE jobs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    batch_id        UUID REFERENCES job_batches(id) ON DELETE CASCADE,
    archive_id      UUID REFERENCES archives(id) ON DELETE SET NULL,
    job_type        TEXT NOT NULL,
    label           TEXT NOT NULL DEFAULT '',
    payload         JSONB NOT NULL DEFAULT '{}'::jsonb,
    status          TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'blocked', 'running', 'completed', 'failed', 'cancelled')),
    error_class     TEXT CHECK (error_class IS NULL OR error_class IN ('transient', 'permanent')),
    priority        INT NOT NULL DEFAULT 0,
    progress        JSONB,
    worker_id       TEXT,
    attempts        INT NOT NULL DEFAULT 0,
    max_retries     INT NOT NULL DEFAULT 3,
    timeout_seconds INT NOT NULL DEFAULT 600,
    scheduled_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    claimed_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    error           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Job Dependency Edges (DAG)
CREATE TABLE job_dependencies (
    job_id      UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    depends_on  UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    PRIMARY KEY (job_id, depends_on),
    CHECK (job_id <> depends_on)
);

-- 4. Indexes for claim, promotion, reaping, and dashboard queries
CREATE INDEX idx_jobs_claimable ON jobs (priority DESC, scheduled_at, created_at)
    WHERE status = 'pending';

CREATE INDEX idx_jobs_blocked ON jobs (id)
    WHERE status = 'blocked';

CREATE INDEX idx_jobs_running ON jobs (claimed_at)
    WHERE status = 'running';

CREATE INDEX idx_jobs_batch ON jobs (batch_id)
    WHERE batch_id IS NOT NULL;

CREATE INDEX idx_jobs_archive ON jobs (archive_id)
    WHERE archive_id IS NOT NULL;

CREATE INDEX idx_job_deps_depends_on ON job_dependencies (depends_on);

CREATE INDEX idx_job_batches_created ON job_batches (created_at DESC);
