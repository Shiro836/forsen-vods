---
trigger: always_on
description: "Decision-making, verification, live serv2 operations, port hygiene, and deployment safety rules"
---

## Communication & Decision Hygiene
- **Clarify unsettled designs in plain product words first:** When a feature has multiple natural homes (app code vs. Grafana/Prometheus infra) or meaningful UX trade-offs (e.g. when a live link card appears), state the concrete visible effect in plain chat text and agree before coding. Do not dump internal jargon or multi-question forms.
- **Act when you have access:** Do not hand the user chores you can execute directly (deploying to `serv2`, reloading Nginx, checking `nvidia-smi`, inspecting Postgres). Still confirm before genuinely destructive actions.
- **Never take UX shortcuts or fake verification:** Do not degrade quality/UX to dodge a technical issue — measure encoders, pipelines, or caching to solve it properly. Never claim something works based on a partial sub-check or synthetic stand-in when the real path can be tested; report clearly what is verified vs. unverified.
- **Finish the actual outcome:** Building or deploying is not "done" until the live outcome is verified (e.g. `systemctl is-active`, `/api/health`, live `nvidia-smi dmon`, real extracted links in DB, SSE `: connected`).
- **Write human-readable public copy & metrics:** Keep `README.md`, UI copy, and the public `/metrics` dashboard natural and easy for a human to read — describe what users and maintainers can do, never robotic implementation trivia like `"roles are stored in PostgreSQL"` or cryptic ops-jargon overview tiles.
- **Keep `docs/ARCHITECTURE.md` in sync:** Whenever a change adds/removes/modifies packages, SQL migrations/tables, DAG job types/lanes, MinIO object contracts, media pipelines, HTTP route surfaces, Nginx delivery behavior, or CLI subcommands, update `docs/ARCHITECTURE.md` in the same workstream (keeping it scrubbed of secrets, proxy IPs, and internal hostnames/hardware specs).
- **Keep `STATE.md` focused on lessons (local, gitignored):** Update or prune `STATE.md` in place **only** when you uncover a real mistake, user preference, rejected approach, or non-obvious technical trap that future agents must not repeat. Never log routine deploys, commits, benchmarks, or test summaries (git already has those), and never duplicate rules from `.agents/rules/` or `AGENTS.md`.

## Live `serv2` Operations & Safety
- **Verify live state first:** Notes can go stale fast. Before stating which service owns a port, what is running on GPUs, or what state an archive/job is in, inspect live ground truth (`systemctl`, `ss -tlnp`, `nvidia-smi`, `psql SELECT`, `journalctl`).
- **Never kill processes on busy ports:** If a port is occupied on `serv2` (e.g. `:8181` and `:8182` belong to other services), pick a free port for our service (`:8188`) instead of touching other services.
- **Live DB writes:** Use `SELECT` freely when investigating. Never `INSERT`/`UPDATE`/`DELETE` on live Postgres unless explicitly asked or performing a requested repair/retry/deploy.
- **Preserve live recordings, active jobs & public repo safety:**
  - Use the local gitignored `./deploy.sh` to push, pull, build, safely restart `forsen-vods.service`, and verify `/api/health` in one step. **Be careful with `./deploy.sh`**: it runs `git push origin main` to the **public** GitHub repository, so always audit diffs/commits for secrets or unintended files before invoking it.
  - Never restart `forsen-vods.service` while `transcode_running > 0` or `clips_running > 0` (`./deploy.sh` checks `/api/health` and blocks automatically unless `--force` is passed — wait for active transcodes to finish first).
  - Always `git pull --ff-only && make build` **before** `systemctl restart forsen-vods.service` so restarts take ~2s and live recordings checkpoint and resume seamlessly without dropping segments.
  - Never touch raw files inside MinIO `/data1..3`.
  - When updating `serv2` monitoring (`~/repos/forsen_ai_api/cfg/prometheus.yml` + `cfg/grafana/dashboards/`), reload Prometheus with zero-downtime `docker kill -s HUP forsen_ai_api-prometheus-1` and match `uid: "Prometheus"` in Grafana dashboards.
