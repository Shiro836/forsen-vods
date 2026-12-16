---
trigger: always_on
description: "Decision-making, verification, live serv2 operations, port hygiene, and deployment safety rules"
---

## Communication & Decision Hygiene
- **Clarify unsettled designs in plain product words first:** When a feature has multiple natural homes (app code vs. Grafana/Prometheus infra) or meaningful UX trade-offs (e.g. when a live link card appears), state the concrete visible effect in plain chat text and agree before coding. Do not dump internal jargon or multi-question forms.
- **Act when you have access:** Do not hand the user chores you can execute directly (deploying to `serv2`, reloading Nginx, checking `nvidia-smi`, inspecting Postgres). Still confirm before genuinely destructive actions.
- **Never take UX shortcuts or fake verification:** Do not degrade quality/UX to dodge a technical issue — measure encoders, pipelines, or caching to solve it properly. Never claim something works based on a partial sub-check or synthetic stand-in when the real path can be tested; report clearly what is verified vs. unverified.
- **Finish the actual outcome:** Building or deploying is not "done" until the live outcome is verified (e.g. `systemctl is-active`, `/api/health`, live `nvidia-smi dmon`, real extracted links in DB, SSE `: connected`).
- **Always keep `STATE.md` current:** Before wrapping up any deploy, feature, bug fix, or infra/product change, update `STATE.md` so the deployed commit, live archive/DB/service counts, architecture decisions, and deferred plans strictly reflect current production ground truth (never leave stale commit SHAs, old archive counts, or outdated behavior in `STATE.md`).

## Live `serv2` Operations & Safety
- **Verify live state first:** Notes can go stale fast. Before stating which service owns a port, what is running on GPUs, or what state an archive/job is in, inspect live ground truth (`systemctl`, `ss -tlnp`, `nvidia-smi`, `psql SELECT`, `journalctl`). Update `STATE.md` if you find stale info.
- **Never kill processes on busy ports:** If a port is occupied on `serv2` (e.g. `:8181` and `:8182` belong to other services), pick a free port for our service (`:8188`) instead of touching other services.
- **Live DB writes:** Use `SELECT` freely when investigating. Never `INSERT`/`UPDATE`/`DELETE` on live Postgres unless explicitly asked or performing a requested repair/retry/deploy.
- **Preserve live recordings & storage:**
  - Always `git pull --ff-only && make build` **before** `systemctl restart forsen-vods.service` so restarts take ~2s and live recordings checkpoint and resume seamlessly without dropping segments.
  - Never touch raw files inside MinIO `/data1..3`.
  - When updating `serv2` monitoring (`~/repos/forsen_ai_api/cfg/prometheus.yml` + `cfg/grafana/dashboards/`), reload Prometheus with zero-downtime `docker kill -s HUP forsen_ai_api-prometheus-1` and match `uid: "Prometheus"` in Grafana dashboards.
