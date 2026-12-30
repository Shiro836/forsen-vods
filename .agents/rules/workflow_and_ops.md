---
trigger: always_on
description: "Decision-making, verification, live serv2 operations, port hygiene, and deployment safety rules"
---

## Communication & Decision Hygiene
- **Clarify unsettled designs in plain product words first:** When a feature has multiple natural homes (app code vs. Grafana/Prometheus infra) or meaningful UX trade-offs (e.g. when a live link card appears), state the concrete visible effect in plain chat text and agree before coding. Do not dump internal jargon or multi-question forms.
- **Never take UX shortcuts or fake verification:** Do not degrade quality/UX to dodge a technical issue — measure encoders, pipelines, or caching to solve it properly. Never claim something works based on a partial sub-check or synthetic stand-in when the real path can be tested; report clearly what is verified vs. unverified.
- **Finish the actual outcome:** Building or deploying is not "done" until the live outcome is verified (e.g. `systemctl is-active`, `/api/health`, live `nvidia-smi dmon`, real extracted links in DB, SSE `: connected`).
- **Write human-readable public copy & metrics:** Keep `README.md`, UI copy, and the public `/metrics` dashboard natural and easy for a human to read — describe what users and maintainers can do, never robotic implementation trivia like `"roles are stored in PostgreSQL"` or cryptic ops-jargon overview tiles.
- **Keep `docs/ARCHITECTURE.md` in sync:** Whenever a change adds/removes/modifies packages, SQL migrations/tables, DAG job types/lanes, MinIO object contracts, media pipelines, HTTP route surfaces, Nginx delivery behavior, or CLI subcommands, update `docs/ARCHITECTURE.md` in the same workstream (keeping it scrubbed of secrets, proxy IPs, and internal hostnames/hardware specs).
- **Keep `STATE.md` focused on lessons (local, gitignored):** Update or prune `STATE.md` in place **only** when you uncover a real mistake, user preference, rejected approach, or non-obvious technical trap that future agents must not repeat. Never log routine deploys, commits, benchmarks, or test summaries (git already has those), and never duplicate rules from `.agents/rules/` or `AGENTS.md`.

## Live `serv2` Operations & Safety
- **Verify live state first:** Notes can go stale fast. Before stating which service owns a port, what is running on GPUs, or what state an archive/job is in, inspect live ground truth (`systemctl`, `ss -tlnp`, `nvidia-smi`, `psql SELECT`, `journalctl`).
- **Never kill processes on busy ports:** If a port is occupied on `serv2` (e.g. `:8181` and `:8182` belong to other services), pick a free port for our service (`:8188`) instead of touching other services.
- **Live DB writes:** Use `SELECT` freely when investigating. Never `INSERT`/`UPDATE`/`DELETE` on live Postgres unless explicitly asked or performing a requested repair/retry/deploy.
- **Always keep the git working tree clean:** Never leave finished edits uncommitted, never leave scratch/temp files in the repo, and never `git stash` around `./deploy.sh` to dodge its clean-tree check — resolve every dirty file directly (commit intentional changes, delete scratch junk, or ask if unfamiliar).
- **Always deploy via `./deploy.sh` (never bypass with manual SSH pull/build/restart):**
  - Before invoking `./deploy.sh`, audit `git log origin/main..HEAD` and diffs for secrets, local paths, or unintended files — it pushes `main` to the **public** GitHub repository.
  - Handle `./deploy.sh` blocks/failures directly instead of working around the script:
    - **Dirty tree — uncommitted code:** verify tests and commit cleanly, then run `./deploy.sh`.
    - **Dirty tree — obvious scratch junk** (e.g. `.tmp_*`, leftover QA screenshots, temp dumps): delete it immediately (scratch never belongs in the repo root), then run `./deploy.sh`.
    - **Dirty tree — unfamiliar/non-scratch files:** stop and ask the user what to do before deleting or committing.
    - **Wrong branch:** switch or merge to `main` first (or confirm with the user if intentionally on another branch).
    - **Active transcodes/clips (`transcode_running > 0` or `clips_running > 0`):** wait for them to finish, or run `./deploy.sh --build-only` to stage the build without restarting; never pass `--force` unless explicitly approved.
    - **Already pushed `origin/main`:** use `./deploy.sh --skip-push` if only rebuilding/restarting `serv2`.
    - **Health check timeout / failed restart:** inspect `journalctl -u forsen-vods.service` and `systemctl status forsen-vods.service` on `serv2`, fix the root cause, commit, and re-run `./deploy.sh`.
    - **Missing `ops.env` or SSH/auth error:** stop and report the error.
- **Storage & monitoring safety on `serv2`:**
  - Never touch raw files inside MinIO `/data1..3`.
  - When updating `serv2` monitoring (`~/repos/forsen_ai_api/cfg/prometheus.yml` + `cfg/grafana/dashboards/`), reload Prometheus with zero-downtime `docker kill -s HUP forsen_ai_api-prometheus-1` and match `uid: "Prometheus"` in Grafana dashboards.
