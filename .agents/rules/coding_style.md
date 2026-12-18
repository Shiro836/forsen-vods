---
trigger: always_on
description: "Go coding style, zero-fallback discipline, error handling, testing, edit hygiene, and commit/secrets rules for forsen-vods"
---

## Go Style & Architecture
- **No fallback logic or parallel legacy paths:** Require explicit config/data and fail loudly with a clear error (`jobs.NewPermanentError` for unrecoverable job errors, transient/unwrapped error for retryable infra failures). When replacing an old system or migrating a feature to PostgreSQL (e.g. legacy `transcode_jobs`, or migrating roles from env vars to DB-backed `permissions`), delete the old config, code, workers, UI, and tests completely — never leave legacy env-var bootstraps, compatibility shims, or dual sources of truth behind (e.g. never keep an `ADMIN_TWITCH_LOGINS` env fallback once DB-backed `permissions` exists; bootstrap via explicit CLI/DB commands instead).
- **Share core pipelines instead of hacking around them:** When two paths do the same work (e.g. live vs. offline link extraction), refactor the shared stages cleanly rather than duplicating logic or bolting on hacks.
- **Use official / standard libraries:** Prefer Go stdlib and well-maintained official SDKs (`pgx/v5`, `minio-go/v7`, `prometheus/client_golang`) over hand-rolling protocols unless a small pure-Go helper genuinely beats spawning a subprocess (e.g. 188-byte MPEG-TS PAT/PMT parsing).
- **Always use Squirrel for SQL queries:** Build all PostgreSQL queries (SELECT, INSERT, UPDATE, DELETE) with `github.com/Masterminds/squirrel` using `squirrel.StatementBuilder.PlaceholderFormat(squirrel.Dollar)` and the package `execSQL`/`querySQL`/`queryRowSQL` helpers over `pgx/v5`. Never assemble SQL strings or `$1`/`$2` placeholders by hand (only embedded DDL migration `.sql` files and session commands like `LISTEN` are exempt). Use `?` placeholders inside `squirrel.Expr`, `Prefix`, `Suffix`, and nested subqueries (let the outer `PlaceholderFormat(squirrel.Dollar)` builder rewrite them).
- **Consumer-side interfaces:** Define small, narrow interfaces in the consuming package (`archiveDB`, `LiveLinkSession`, `LiveLinkStore`) satisfied by concrete stores/services. Write plain hand-written fakes in `*_test.go` — no mock-generation frameworks.
- **Never swallow errors or drop error logging:** Always handle and wrap errors with package context (`fmt.Errorf("pkg: action: %w", err)`). Log operational warnings/errors with structured `log/slog` (never hide real failures at `Debug` level).
- **No useless comments:** Never write comments that restate what the code obviously does. Comment only non-obvious invariants, protocol quirks, hardware constraints, or *why* a choice was made.
- **Tests first & `-race` clean:** Every bug fix or feature must ship with tests covering it (including negative/edge cases), verified via `go vet ./... && go test -race -count=1 ./...` (and `node --test web/static/js/*.test.mjs` / `make test` for player/frontend logic).

## Editing, Commits & Secrets
- **Dedicated edit tools only:** Modify workspace files with `edit_file` / `write_file` (after `read_file`), never via `sed -i` or `python3 - <<EOF` heredoc rewrite blobs in `run_command`.
- **No AI attribution:** Never add `Co-Authored-By`, "Generated with ...", or any AI trailer to git commits or PRs.
- **Zero secrets in git:** Never write API keys, Twitch tokens/secrets, DB/MinIO passwords, session secrets, Grafana passwords, or `sudo` passwords into any tracked file, doc, test, or commit. Secrets live strictly in gitignored `.env`.
