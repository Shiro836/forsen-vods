#!/usr/bin/env python3
"""Offline unit tests for scripts/vpn_proxy_rotator.py."""

from __future__ import annotations

import base64
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import vpn_proxy_rotator as rot  # noqa: E402


def _make_node(label: str, host: str, port: int = 443) -> rot.VLESSNode:
    return rot.VLESSNode(
        label=label,
        host=host,
        port=port,
        uuid="00000000-0000-4000-8000-000000000001",
        flow="xtls-rprx-vision",
        network="tcp",
        service_name="",
        sni="example.com",
        fp="chrome",
        pbk="test-pbk",
        sid="abcd",
    )


class TestParseVlessSubscription(unittest.TestCase):
    def test_parses_base64_filters_non_tcp_non_reality_and_lte(self) -> None:
        raw_lines = "\n".join(
            [
                "vless://11111111-1111-4111-8111-111111111111@198.51.100.1:443?security=reality&type=tcp&flow=xtls-rprx-vision&sni=example.com&fp=chrome&pbk=PK1&sid=01#PL%201",
                # Duplicate host+tcp should be deduped.
                "vless://11111111-1111-4111-8111-111111111111@198.51.100.1:8443?security=reality&type=tcp&sni=example.com&pbk=PK1&sid=01#PL%201%20dup",
                # gRPC transport should be skipped.
                "vless://11111111-1111-4111-8111-111111111111@198.51.100.2:443?security=reality&type=grpc&serviceName=g&pbk=PK2&sid=02#DE%20gRPC",
                # LTE nodes should be skipped.
                "vless://11111111-1111-4111-8111-111111111111@198.51.100.3:443?security=reality&type=tcp&pbk=PK3&sid=03#RU%20LTE",
                # Non-reality TLS should be skipped.
                "vless://11111111-1111-4111-8111-111111111111@198.51.100.4:443?security=tls&type=tcp#TLS%20only",
                # Non-vless scheme should be ignored.
                "vmess://ignored",
                # Valid second TCP Reality node.
                "vless://22222222-2222-4222-8222-222222222222@198.51.100.5:443?security=reality&type=tcp&sni=cdn.example.net&pbk=PK5&sid=05#US%201",
            ]
        )
        encoded = base64.b64encode(raw_lines.encode("utf-8")).decode("ascii")
        nodes = rot.parse_vless_subscription(encoded)

        self.assertEqual([n.host for n in nodes], ["198.51.100.1", "198.51.100.5"])
        self.assertEqual([n.label for n in nodes], ["PL 1", "US 1"])
        self.assertEqual(nodes[0].flow, "xtls-rprx-vision")
        self.assertEqual(nodes[1].sni, "cdn.example.net")

    def test_to_xray_outbound_structure(self) -> None:
        node = _make_node("PL 1", "198.51.100.1", 443)
        ob = node.to_xray_outbound("out-0")
        self.assertEqual(ob["tag"], "out-0")
        self.assertEqual(ob["protocol"], "vless")
        vnext = ob["settings"]["vnext"][0]
        self.assertEqual(vnext["address"], "198.51.100.1")
        self.assertEqual(vnext["users"][0]["flow"], "xtls-rprx-vision")
        reality = ob["streamSettings"]["realitySettings"]
        self.assertEqual(reality["publicKey"], "test-pbk")
        self.assertEqual(reality["shortId"], "abcd")


class TestHuntSlots(unittest.TestCase):
    def test_dedupes_exit_ips_skips_cooldown_and_early_stops(self) -> None:
        nodes = [
            _make_node("Cooled", "198.51.100.1"),
            _make_node("Slow", "198.51.100.2"),
            _make_node("Dead", "198.51.100.3"),
            _make_node("Fast A", "198.51.100.4"),
            _make_node("Alias of Fast A", "198.51.100.5"),
            _make_node("Fast B", "198.51.100.6"),
            _make_node("Should Not Be Probed", "198.51.100.7"),
        ]
        probe_results = {
            "198.51.100.2": ("203.0.113.2", 55.0),
            "198.51.100.3": ("", 0.0),
            "198.51.100.4": ("203.0.113.10", 190.0),
            "198.51.100.5": ("203.0.113.10", 310.0),  # same exit IP as Fast A
            "198.51.100.6": ("203.0.113.20", 340.0),
            "198.51.100.7": ("203.0.113.30", 500.0),
        }
        probed_hosts: list[str] = []

        def fake_probe(_bin: str, node: rot.VLESSNode, _port: int, _urls: list[str]) -> tuple[str, float]:
            probed_hosts.append(node.host)
            return probe_results[node.host]

        now = 10_000.0
        cooldowns: dict[str, float] = {"198.51.100.1": now + 600}

        picked = rot.hunt_slots(
            xray_bin="/usr/bin/xray",
            nodes=nodes,
            needed_ports=[10821, 10822],
            existing_exit_ips=set(),
            existing_keys=set(),
            cooldowns=cooldowns,
            probe_port=10899,
            test_urls=["https://example.invalid/test.ts"],
            min_kbps=120.0,
            probe_fn=fake_probe,
            now_fn=lambda: now,
        )

        # Must skip cooled host and early-stop before probing 198.51.100.7.
        self.assertEqual(
            probed_hosts,
            ["198.51.100.2", "198.51.100.3", "198.51.100.4", "198.51.100.5", "198.51.100.6"],
        )
        # Fastest exit gets first needed port.
        self.assertEqual([(p, n.host, ip, kbps) for p, n, ip, kbps in picked], [
            (10821, "198.51.100.6", "203.0.113.20", 340.0),
            (10822, "198.51.100.4", "203.0.113.10", 190.0),
        ])
        # Dead host gets 30m cooldown; slow host and its exit IP get 60m cooldown.
        self.assertEqual(cooldowns["198.51.100.3"], now + 1800)
        self.assertEqual(cooldowns["198.51.100.2"], now + 3600)
        self.assertEqual(cooldowns["203.0.113.2"], now + 3600)

    def test_skips_alias_whose_exit_ip_is_in_cooldown(self) -> None:
        nodes = [
            _make_node("Drained Alias", "198.51.100.9"),
            _make_node("Fresh Exit", "198.51.100.10"),
        ]
        probe_results = {
            "198.51.100.9": ("203.0.113.99", 220.0),
            "198.51.100.10": ("203.0.113.100", 200.0),
        }
        now = 20_000.0
        cooldowns = {"203.0.113.99": now + 3600}

        picked = rot.hunt_slots(
            xray_bin="/usr/bin/xray",
            nodes=nodes,
            needed_ports=[10821],
            existing_exit_ips=set(),
            existing_keys=set(),
            cooldowns=cooldowns,
            probe_port=10899,
            test_urls=["https://example.invalid/test.ts"],
            min_kbps=120.0,
            probe_fn=lambda _b, n, _p, _u: probe_results[n.host],
            now_fn=lambda: now,
        )

        self.assertEqual(len(picked), 1)
        self.assertEqual(picked[0][1].host, "198.51.100.10")
        self.assertEqual(cooldowns["198.51.100.9"], now + 3600)


class TestEvaluateSlotHealth(unittest.TestCase):
    def test_requires_two_strikes_for_slow_and_evicts_dead_immediately(self) -> None:
        n1 = _make_node("DE 3", "198.51.100.11")
        n2 = _make_node("PL 1", "198.51.100.12")
        n3 = _make_node("US 1", "198.51.100.13")
        slots = [
            (10821, n1, "203.0.113.11", 250.0),
            (10822, n2, "203.0.113.12", 200.0),
            (10823, n3, "203.0.113.13", 180.0),
        ]
        strikes: dict[str, int] = {}
        cooldowns: dict[str, float] = {}
        now = 50_000.0

        # Check 1: n1 dips (< 40), n2 healthy, n3 unreachable (evicted immediately).
        r1 = {
            10821: ("203.0.113.11", 32.0),
            10822: ("203.0.113.12", 65.0),
            10823: ("", 0.0),
        }
        kept, changed = rot.evaluate_slot_health(
            slots, strikes, cooldowns, 40.0, 2, ["https://example.invalid/a.ts"],
            probe_port_fn=lambda p, _u: r1[p], now_fn=lambda: now,
        )
        self.assertTrue(changed)
        self.assertEqual([p for p, _, _, _ in kept], [10821, 10822])
        self.assertEqual(strikes[n1.key], 1)
        self.assertEqual(cooldowns["198.51.100.13"], now + 1800)
        self.assertEqual(cooldowns["203.0.113.13"], now + 1800)

        # Check 2: n1 stays low -> strike 2 evicts it; n2 stays healthy.
        r2 = {
            10821: ("203.0.113.11", 25.0),
            10822: ("203.0.113.12", 55.0),
        }
        kept2, changed2 = rot.evaluate_slot_health(
            kept, strikes, cooldowns, 40.0, 2, ["https://example.invalid/a.ts"],
            probe_port_fn=lambda p, _u: r2[p], now_fn=lambda: now + 600,
        )
        self.assertTrue(changed2)
        self.assertEqual([p for p, _, _, _ in kept2], [10822])
        self.assertNotIn(n1.key, strikes)
        self.assertEqual(cooldowns["198.51.100.11"], now + 600 + 3600)
        self.assertEqual(cooldowns["203.0.113.11"], now + 600 + 3600)

    def test_recovery_resets_drain_strike_counter(self) -> None:
        n1 = _make_node("DE 3", "198.51.100.11")
        slots = [(10821, n1, "203.0.113.11", 250.0)]
        strikes: dict[str, int] = {}
        cooldowns: dict[str, float] = {}

        kept, changed = rot.evaluate_slot_health(
            slots, strikes, cooldowns, 40.0, 2, ["https://example.invalid/a.ts"],
            probe_port_fn=lambda _p, _u: ("203.0.113.11", 30.0), now_fn=lambda: 1000.0,
        )
        self.assertFalse(changed)
        self.assertEqual(strikes[n1.key], 1)

        kept2, changed2 = rot.evaluate_slot_health(
            kept, strikes, cooldowns, 40.0, 2, ["https://example.invalid/a.ts"],
            probe_port_fn=lambda _p, _u: ("203.0.113.11", 90.0), now_fn=lambda: 1600.0,
        )
        self.assertFalse(changed2)
        self.assertEqual(len(kept2), 1)
        self.assertNotIn(n1.key, strikes)


if __name__ == "__main__":
    unittest.main()
