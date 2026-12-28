#!/usr/bin/env python3
"""Demand-driven multi-slot Xray VLESS Reality proxy rotator for Archive.org.

Manages at most N (default 3) concurrent active VPN outbounds mapped 1-to-1 to
deterministic loopback SOCKS5 ports (127.0.0.1:<base_port+slot>) so forsen-vods
can include those ports permanently in ARCHIVE_ORG_PROXY_URLS without manual
babysitting.

Key behaviors:
  - Strict slot cap: never opens more than --slots active VPN nodes at once
    (plus at most 1 sequential temporary probe during hunting).
  - Exit-IP deduplication: verifies each candidate's real exit IP via ipify so
    two slots never waste a device slot on aliases of the same backend IP.
  - Demand-driven: stops Xray when no Archive.org download/unmute work is active
    (unless --always-active is set), keeping 0 tunnels open while idle.
  - Hold until drained: keeps healthy fast slots untouched; only replaces a slot
    when it drops below --drain-kbps across multiple Archive.org test targets,
    putting drained exits into a 60-minute cooldown.
  - Backoff when dry: if a full hunt finds no exit >= --min-kbps, backs off
    15m -> 30m -> 60m before hunting again instead of hammering the provider.

Configuration comes strictly from CLI flags or environment variables (e.g.
VPN_SUB_URL loaded from a chmod-600 file outside git). Never commit sub URLs.
"""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

DEFAULT_STATE_PATH = Path.home() / ".config" / "forsen-vods" / "vpn-rotator-state.json"
DEFAULT_XRAY_CFG_PATH = Path.home() / ".config" / "forsen-vods" / "vpn-rotator-xray.json"
DEFAULT_SUB_UA = "sing-box/1.10.0"
DEFAULT_TEST_URLS = [
    "https://ia801804.us.archive.org/24/items/Jan6_2026_15_00_38/Jan6_2026_15_00_38.ts",
    "https://ia800904.us.archive.org/15/items/Feb10_2026_15_00_39/Feb10_2026_15_00_39.ts",
]

_stop_requested = False


def _handle_sig(_signum: int, _frame: Any) -> None:
    global _stop_requested
    _stop_requested = True


def log(msg: str) -> None:
    ts = dt.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class VLESSNode:
    label: str
    host: str
    port: int
    uuid: str
    flow: str
    network: str
    service_name: str
    sni: str
    fp: str
    pbk: str
    sid: str

    @property
    def key(self) -> str:
        return f"{self.host}:{self.port}:{self.network}"

    def to_xray_outbound(self, tag: str) -> dict[str, Any]:
        user: dict[str, Any] = {"id": self.uuid, "encryption": "none"}
        if self.flow and self.network == "tcp":
            user["flow"] = self.flow
        stream: dict[str, Any] = {
            "network": self.network,
            "security": "reality",
            "realitySettings": {
                "serverName": self.sni or self.host,
                "fingerprint": self.fp or "chrome",
                "publicKey": self.pbk,
                "shortId": self.sid,
            },
        }
        if self.network == "grpc":
            stream["grpcSettings"] = {"serviceName": self.service_name}
        return {
            "tag": tag,
            "protocol": "vless",
            "settings": {
                "vnext": [
                    {
                        "address": self.host,
                        "port": self.port,
                        "users": [user],
                    }
                ]
            },
            "streamSettings": stream,
        }


def parse_vless_subscription(raw_text: str) -> list[VLESSNode]:
    text = raw_text.strip()
    if not text:
        return []
    if "://" not in text:
        pad = "=" * ((4 - len(text) % 4) % 4)
        text = base64.b64decode(text + pad).decode("utf-8", errors="replace")

    nodes: list[VLESSNode] = []
    seen_host_net: set[tuple[str, str]] = set()
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("vless://"):
            continue
        p = urllib.parse.urlparse(line)
        if not p.hostname or not p.username:
            continue
        qs = urllib.parse.parse_qs(p.query)
        sec = qs.get("security", ["none"])[0].lower()
        if sec != "reality":
            continue
        net = qs.get("type", ["tcp"])[0].lower()
        if net != "tcp":
            # Prefer TCP Reality; skip duplicate gRPC transport entries of the same server.
            continue
        frag = urllib.parse.unquote(p.fragment).strip()
        if "LTE" in frag.upper():
            continue
        if (p.hostname, net) in seen_host_net:
            continue
        seen_host_net.add((p.hostname, net))
        nodes.append(
            VLESSNode(
                label=frag or p.hostname,
                host=p.hostname,
                port=int(p.port or 443),
                uuid=p.username,
                flow=qs.get("flow", [""])[0],
                network=net,
                service_name=qs.get("serviceName", [""])[0],
                sni=qs.get("sni", [p.hostname])[0],
                fp=qs.get("fp", ["chrome"])[0],
                pbk=qs.get("pbk", [""])[0],
                sid=qs.get("sid", [""])[0],
            )
        )
    return nodes


def fetch_vless_nodes(sub_url: str, user_agent: str = DEFAULT_SUB_UA) -> list[VLESSNode]:
    req = urllib.request.Request(sub_url, headers={"User-Agent": user_agent})
    with urllib.request.urlopen(req, timeout=20) as resp:
        raw = resp.read()
    return parse_vless_subscription(raw.decode("utf-8", errors="replace"))


def is_port_open(port: int, timeout_s: float = 0.5) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout_s):
            return True
    except OSError:
        return False


def probe_socks_port(port: int, test_urls: list[str], probe_bytes: int = 1024 * 1024) -> tuple[str, float]:
    """Measure exit IP and best Archive.org throughput (KB/s) across test_urls."""
    r_ip = subprocess.run(
        [
            "curl", "-sS",
            "--socks5-hostname", f"127.0.0.1:{port}",
            "--max-time", "8",
            "https://api.ipify.org",
        ],
        capture_output=True,
        text=True,
    )
    exit_ip = r_ip.stdout.strip() if r_ip.returncode == 0 else ""
    if not exit_ip or len(exit_ip) > 64 or " " in exit_ip:
        return "", 0.0

    best_kbps = 0.0
    for url in test_urls:
        r = subprocess.run(
            [
                "curl", "-sSL",
                "--socks5-hostname", f"127.0.0.1:{port}",
                "-r", f"0-{probe_bytes - 1}",
                "-o", "/dev/null",
                "-w", "%{http_code} %{speed_download}",
                "--max-time", "12",
                url,
            ],
            capture_output=True,
            text=True,
        )
        parts = r.stdout.strip().split()
        if len(parts) >= 2 and parts[0] in ("200", "206"):
            try:
                kbps = float(parts[1]) / 1024.0
                if kbps > best_kbps:
                    best_kbps = kbps
            except ValueError:
                pass
        if best_kbps >= 250.0:
            break
    return exit_ip, best_kbps


def probe_node_isolated(xray_bin: str, node: VLESSNode, probe_port: int, test_urls: list[str]) -> tuple[str, float]:
    cfg = {
        "log": {"loglevel": "error"},
        "inbounds": [
            {
                "listen": "127.0.0.1",
                "port": probe_port,
                "protocol": "socks",
                "settings": {"udp": True},
            }
        ],
        "outbounds": [node.to_xray_outbound("probe")],
    }
    fd, path = tempfile.mkstemp(prefix="vpn_probe_", suffix=".json")
    os.chmod(path, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(cfg, f)
    proc = subprocess.Popen([xray_bin, "run", "-c", path], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(20):
            if is_port_open(probe_port, 0.2):
                break
            time.sleep(0.1)
        if proc.poll() is not None:
            return "", 0.0
        return probe_socks_port(probe_port, test_urls)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except Exception:
            proc.kill()
        try:
            os.unlink(path)
        except OSError:
            pass


def has_active_archiveorg_work(metrics_url: str) -> bool:
    """Detect active Archive.org downloads/unmutes via daemon metrics or running CLI."""
    # Check for running CLI backfill / unmute-from-archive / sync-catalog processes.
    try:
        r = subprocess.run(
            ["pgrep", "-f", "forsen-vods (backfill|unmute-from-archive|sync-catalog)"],
            capture_output=True,
            text=True,
            timeout=3,
        )
        if r.returncode == 0 and r.stdout.strip():
            return True
    except Exception:
        pass

    # Check Prometheus jobs_by_status gauge on local daemon.
    if metrics_url:
        try:
            with urllib.request.urlopen(metrics_url, timeout=3) as resp:
                body = resp.read().decode("utf-8", errors="replace")
            for line in body.splitlines():
                if line.startswith("baj_vods_jobs_by_status{"):
                    if ('status="running"' in line or 'status="pending"' in line) and not line.endswith(" 0"):
                        return True
        except Exception:
            pass
    return False


class XraySlotManager:
    def __init__(self, xray_bin: str, cfg_path: Path, base_port: int) -> None:
        self.xray_bin = xray_bin
        self.cfg_path = cfg_path
        self.base_port = base_port
        self.proc: subprocess.Popen[bytes] | None = None
        self.active_nodes: list[tuple[int, VLESSNode, str, float]] = []  # (port, node, exit_ip, kbps)

    def stop(self) -> None:
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=4)
                except Exception:
                    self.proc.kill()
            self.proc = None
        self.active_nodes = []

    def apply(self, slots: list[tuple[int, VLESSNode, str, float]]) -> bool:
        self.stop()
        if not slots:
            return True

        inbounds = []
        outbounds = []
        rules = []
        for idx, (port, node, _ip, _kbps) in enumerate(slots):
            in_tag = f"in-{idx}"
            out_tag = f"out-{idx}"
            inbounds.append(
                {
                    "tag": in_tag,
                    "listen": "127.0.0.1",
                    "port": port,
                    "protocol": "socks",
                    "settings": {"udp": True},
                }
            )
            outbounds.append(node.to_xray_outbound(out_tag))
            rules.append({"type": "field", "inboundTag": [in_tag], "outboundTag": out_tag})

        cfg = {
            "log": {"loglevel": "warning"},
            "inbounds": inbounds,
            "outbounds": outbounds,
            "routing": {"rules": rules},
        }
        self.cfg_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.cfg_path.with_suffix(".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(cfg, f, indent=2)
        os.chmod(tmp, 0o600)
        tmp.replace(self.cfg_path)

        self.proc = subprocess.Popen([self.xray_bin, "run", "-c", str(self.cfg_path)])
        for _ in range(30):
            if self.proc.poll() is not None:
                log("error: xray exited immediately on startup")
                self.proc = None
                return False
            if all(is_port_open(port, 0.2) for port, _, _, _ in slots):
                self.active_nodes = list(slots)
                return True
            time.sleep(0.1)
        log("warn: xray started but not all ports opened within 3s")
        self.active_nodes = list(slots)
        return True


def write_state(
    state_path: Path,
    mode: str,
    slots: list[tuple[int, VLESSNode, str, float]],
    cooldowns: dict[str, float],
    next_hunt_at: float,
) -> None:
    now = time.time()
    payload = {
        "updated_at": utc_now_iso(),
        "mode": mode,
        "active_slots": [
            {
                "port": port,
                "label": node.label,
                "server": node.host,
                "exit_ip": ip,
                "last_kbps": round(kbps, 1),
            }
            for port, node, ip, kbps in slots
        ],
        "cooldown_hosts": {
            k: round(v - now, 0) for k, v in cooldowns.items() if v > now
        },
        "next_hunt_in_sec": max(0, int(next_hunt_at - now)),
    }
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = state_path.with_suffix(".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(payload, f, indent=2)
    os.chmod(tmp, 0o600)
    tmp.replace(state_path)


def hunt_slots(
    xray_bin: str,
    nodes: list[VLESSNode],
    needed_ports: list[int],
    existing_exit_ips: set[str],
    existing_keys: set[str],
    cooldowns: dict[str, float],
    probe_port: int,
    test_urls: list[str],
    min_kbps: float,
    probe_fn: Callable[[str, VLESSNode, int, list[str]], tuple[str, float]] = probe_node_isolated,
    now_fn: Callable[[], float] = time.time,
) -> list[tuple[int, VLESSNode, str, float]]:
    """Sequentially probe candidate nodes (strictly 1 probe at a time) until needed_ports are filled."""
    now = now_fn()
    found: list[tuple[VLESSNode, str, float]] = []
    used_ips = set(existing_exit_ips)
    used_keys = set(existing_keys)

    for node in nodes:
        if _stop_requested or len(found) >= len(needed_ports):
            break
        if node.key in used_keys:
            continue
        if cooldowns.get(node.host, 0) > now:
            continue

        ip, kbps = probe_fn(xray_bin, node, probe_port, test_urls)
        if not ip:
            log(f"hunt: {node.label} ({node.host}) unreachable -> cooldown 30m")
            cooldowns[node.host] = now + 1800
            continue
        if cooldowns.get(ip, 0) > now:
            log(f"hunt: {node.label} exit_ip={ip} is in cooldown -> skipping alias")
            cooldowns[node.host] = cooldowns[ip]
            continue
        if ip in used_ips:
            log(f"hunt: {node.label} shares exit_ip={ip} with another slot -> skipping duplicate")
            used_keys.add(node.key)
            continue
        if kbps < min_kbps:
            log(f"hunt: {node.label} exit_ip={ip} speed={kbps:.0f} KB/s < {min_kbps:.0f} KB/s -> cooldown 60m")
            cooldowns[node.host] = now + 3600
            cooldowns[ip] = now + 3600
            continue

        log(f"hunt: SELECTED {node.label} exit_ip={ip} speed={kbps:.0f} KB/s")
        used_ips.add(ip)
        used_keys.add(node.key)
        found.append((node, ip, kbps))

    found.sort(key=lambda item: -item[2])
    return [(needed_ports[i], found[i][0], found[i][1], found[i][2]) for i in range(len(found))]


def evaluate_slot_health(
    slots: list[tuple[int, VLESSNode, str, float]],
    strikes: dict[str, int],
    cooldowns: dict[str, float],
    drain_kbps: float,
    drain_strikes: int,
    test_urls: list[str],
    probe_port_fn: Callable[[int, list[str]], tuple[str, float]] = probe_socks_port,
    now_fn: Callable[[], float] = time.time,
) -> tuple[list[tuple[int, VLESSNode, str, float]], bool]:
    """Check active slots; evict dead tunnels immediately and slow ones after drain_strikes."""
    kept: list[tuple[int, VLESSNode, str, float]] = []
    changed = False
    for port, node, old_ip, _old_kbps in slots:
        if _stop_requested:
            kept.append((port, node, old_ip, _old_kbps))
            continue
        ip, kbps = probe_port_fn(port, test_urls)
        now = now_fn()
        if not ip:
            log(f"drain: port={port} {node.label} ({old_ip}) unreachable -> cooldown 30m")
            cooldowns[node.host] = now + 1800
            if old_ip:
                cooldowns[old_ip] = now + 1800
            strikes.pop(node.key, None)
            changed = True
            continue
        if kbps < drain_kbps:
            count = strikes.get(node.key, 0) + 1
            strikes[node.key] = count
            if count >= drain_strikes:
                log(
                    f"drain: port={port} {node.label} ({ip}) stayed at {kbps:.0f} KB/s "
                    f"({count}/{drain_strikes} strikes < {drain_kbps:.0f} KB/s) -> cooldown 60m"
                )
                cooldowns[node.host] = now + 3600
                cooldowns[ip] = now + 3600
                strikes.pop(node.key, None)
                changed = True
            else:
                log(
                    f"warn: port={port} {node.label} ({ip}) dipped to {kbps:.0f} KB/s "
                    f"({count}/{drain_strikes} strikes); keeping slot"
                )
                kept.append((port, node, ip, kbps))
        else:
            strikes.pop(node.key, None)
            log(f"healthy: port={port} {node.label} ({ip}) speed={kbps:.0f} KB/s")
            kept.append((port, node, ip, kbps))
    return kept, changed


def main() -> int:
    parser = argparse.ArgumentParser(description="Demand-driven multi-slot Xray proxy rotator")
    parser.add_argument("--sub-url", default=os.environ.get("VPN_SUB_URL", ""), help="Plain HTTPS subscription URL")
    parser.add_argument("--sub-ua", default=os.environ.get("VPN_SUB_UA", DEFAULT_SUB_UA), help="Subscription User-Agent")
    parser.add_argument("--xray-bin", default="/usr/bin/xray")
    parser.add_argument("--slots", type=int, default=3, help="Max concurrent VPN nodes (strictly capped)")
    parser.add_argument("--base-port", type=int, default=10821, help="First loopback SOCKS5 port")
    parser.add_argument("--probe-port", type=int, default=10899, help="Temporary port for sequential node probes")
    parser.add_argument("--min-kbps", type=float, default=120.0, help="Min Archive.org KB/s to select a node")
    parser.add_argument("--drain-kbps", type=float, default=40.0, help="Below this KB/s for --drain-strikes checks a live slot is rotated out")
    parser.add_argument("--drain-strikes", type=int, default=2, help="Consecutive low health checks required before evicting a live slot")
    parser.add_argument("--check-interval", type=int, default=600, help="Seconds between live slot health checks")
    parser.add_argument("--idle-stop-sec", type=int, default=600, help="Stop Xray after N idle seconds")
    parser.add_argument("--metrics-url", default="http://127.0.0.1:8188/metrics")
    parser.add_argument("--always-active", action="store_true", help="Keep slots active even when no jobs are detected")
    parser.add_argument("--state-path", type=Path, default=DEFAULT_STATE_PATH)
    parser.add_argument("--xray-cfg-path", type=Path, default=DEFAULT_XRAY_CFG_PATH)
    args = parser.parse_args()

    if not args.sub_url:
        print("error: --sub-url or VPN_SUB_URL is required", file=sys.stderr)
        return 2
    if args.slots < 1 or args.slots > 3:
        print("error: --slots must be in 1..3 to stay within device budget", file=sys.stderr)
        return 2

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    all_ports = [args.base_port + i for i in range(args.slots)]
    mgr = XraySlotManager(args.xray_bin, args.xray_cfg_path, args.base_port)
    cooldowns: dict[str, float] = {}
    drain_strikes: dict[str, int] = {}
    dry_backoff_steps = [900, 1800, 3600]  # 15m -> 30m -> 60m
    dry_step = 0
    next_hunt_at = 0.0
    last_check_at = 0.0
    last_active_at = time.time()
    cached_nodes: list[VLESSNode] = []
    nodes_fetched_at = 0.0

    log(f"starting vpn_proxy_rotator slots={args.slots} ports={all_ports} min={args.min_kbps:.0f}KB/s drain={args.drain_kbps:.0f}KB/s")

    try:
        while not _stop_requested:
            now = time.time()
            active_work = args.always_active or has_active_archiveorg_work(args.metrics_url)

            if active_work:
                last_active_at = now
            elif mgr.active_nodes and (now - last_active_at) >= args.idle_stop_sec:
                log(f"idle for {args.idle_stop_sec}s; stopping Xray to release all VPN slots")
                mgr.stop()
                write_state(args.state_path, "idle", [], cooldowns, 0.0)
                time.sleep(20)
                continue
            elif not mgr.active_nodes:
                write_state(args.state_path, "idle", [], cooldowns, 0.0)
                time.sleep(20)
                continue

            # Refresh subscription list every 60 minutes (or initially).
            if not cached_nodes or (now - nodes_fetched_at) >= 3600:
                try:
                    cached_nodes = fetch_vless_nodes(args.sub_url, args.sub_ua)
                    nodes_fetched_at = now
                    log(f"loaded {len(cached_nodes)} unique non-LTE VLESS Reality nodes from subscription")
                except Exception as exc:
                    # Never log raw exception text that may contain the secret subscription URL.
                    log(f"warn: subscription refresh failed ({type(exc).__name__})")
                    if not cached_nodes:
                        time.sleep(60)
                        continue

            # Restart xray if it crashed unexpectedly.
            if mgr.active_nodes and (mgr.proc is None or mgr.proc.poll() is not None):
                log("warn: xray process exited; re-applying active slots")
                mgr.apply(list(mgr.active_nodes))

            # Health-check active slots periodically when active.
            changed = False
            current = list(mgr.active_nodes)
            if current and (now - last_check_at) >= args.check_interval:
                last_check_at = now
                current, changed = evaluate_slot_health(
                    current,
                    drain_strikes,
                    cooldowns,
                    args.drain_kbps,
                    max(1, args.drain_strikes),
                    DEFAULT_TEST_URLS,
                )
                if changed:
                    # Tear down drained outbounds BEFORE probing replacements so total
                    # concurrent VPN connections (active + 1 probe) never exceed --slots.
                    mgr.apply(current)
                    changed = False

            # Fill any missing slots if not currently in dry-hunt backoff.
            used_ports = {p for p, _, _, _ in current}
            missing_ports = [p for p in all_ports if p not in used_ports]
            if missing_ports and time.time() >= next_hunt_at:
                # Never hold more than args.slots active simultaneously during probe:
                # if we already hold slots, probe uses at most 1 temporary slot only when len(current) < args.slots.
                found = hunt_slots(
                    args.xray_bin,
                    cached_nodes,
                    missing_ports,
                    {ip for _, _, ip, _ in current},
                    {n.key for _, n, _, _ in current},
                    cooldowns,
                    args.probe_port,
                    DEFAULT_TEST_URLS,
                    args.min_kbps,
                )
                if found:
                    current.extend(found)
                    current.sort(key=lambda item: item[0])
                    dry_step = 0
                    next_hunt_at = 0.0
                    changed = True
                elif not current:
                    sleep_s = dry_backoff_steps[min(dry_step, len(dry_backoff_steps) - 1)]
                    dry_step += 1
                    next_hunt_at = time.time() + sleep_s
                    log(f"hunt found 0 fast exits >= {args.min_kbps:.0f} KB/s; sleeping {sleep_s // 60}m before retrying")
                else:
                    # Some slots are still healthy; retry filling remaining slots after 15m.
                    next_hunt_at = time.time() + 900

            if changed:
                mgr.apply(current)
                last_check_at = time.time()

            mode = "active" if mgr.active_nodes else "backoff"
            write_state(args.state_path, mode, mgr.active_nodes, cooldowns, next_hunt_at)
            time.sleep(20)
    finally:
        log("shutting down vpn_proxy_rotator")
        mgr.stop()
        write_state(args.state_path, "stopped", [], cooldowns, 0.0)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
