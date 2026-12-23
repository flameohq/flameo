"""Async Python load generator for local benchmark runs.

This is a local-only alternative to ``wrk``. It uses ``aiohttp`` with
keep-alive connections and a fixed number of concurrent workers. The
GitHub workflow continues to use ``wrk`` so CI numbers stay comparable.

Usage:
    python -m benchmarks.pyload --url http://127.0.0.1:8100/json \
        --duration 30 --connections 300 --warmup 3 --json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from array import array
from dataclasses import dataclass, field
from typing import Any

import aiohttp

from benchmarks.common import format_latency_ms, latency_summary


@dataclass
class PhaseStats:
    total: int = 0
    non_2xx: int = 0
    errors: int = 0
    latencies_ms: array = field(default_factory=lambda: array("d"))


async def _worker(
    session: aiohttp.ClientSession,
    url: str,
    deadline: float,
    stats: PhaseStats,
    collect: bool,
) -> None:
    while time.perf_counter() < deadline:
        started = time.perf_counter()
        try:
            async with session.get(url) as response:
                await response.read()
                status = response.status
        except Exception:  # noqa: BLE001 - count failures, keep generating load
            stats.errors += 1
            continue

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        stats.total += 1
        if not 200 <= status < 300:
            stats.non_2xx += 1
        if collect:
            stats.latencies_ms.append(elapsed_ms)


async def _run_phase(
    session: aiohttp.ClientSession,
    url: str,
    seconds: float,
    connections: int,
    collect: bool,
) -> tuple[PhaseStats, float]:
    stats = PhaseStats()
    if seconds <= 0:
        return stats, 0.0

    deadline = time.perf_counter() + seconds
    started = time.perf_counter()
    await asyncio.gather(
        *(
            _worker(session, url, deadline, stats, collect)
            for _ in range(connections)
        )
    )
    return stats, time.perf_counter() - started


async def run(
    url: str,
    duration: float,
    connections: int,
    warmup: float,
    timeout: float,
) -> dict[str, Any]:
    connector = aiohttp.TCPConnector(
        limit=connections,
        limit_per_host=connections,
        enable_cleanup_closed=True,
    )
    client_timeout = aiohttp.ClientTimeout(total=timeout)

    async with aiohttp.ClientSession(
        connector=connector,
        timeout=client_timeout,
    ) as session:
        warmup_stats, _ = await _run_phase(
            session, url, warmup, connections, collect=False
        )
        stats, elapsed = await _run_phase(
            session, url, duration, connections, collect=True
        )

    latencies = latency_summary(stats.latencies_ms.tolist())
    rps = stats.total / elapsed if elapsed > 0 else 0.0
    return {
        "rps": rps,
        "latency_avg": format_latency_ms(latencies["avg"]),
        "latency_p50": format_latency_ms(latencies["p50"]),
        "latency_p99": format_latency_ms(latencies["p99"]),
        "non_2xx": stats.non_2xx,
        "socket_errors": stats.errors,
        "requests": stats.total,
        "duration": elapsed,
        "connections": connections,
        "warmup_requests": warmup_stats.total,
        "warmup_errors": warmup_stats.errors,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--duration", type=float, default=30.0)
    parser.add_argument("--connections", type=int, default=300)
    parser.add_argument("--warmup", type=float, default=3.0)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument(
        "--json",
        action="store_true",
        help="emit a single JSON object on stdout",
    )
    args = parser.parse_args()

    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    result = asyncio.run(
        run(
            args.url,
            args.duration,
            args.connections,
            args.warmup,
            args.timeout,
        )
    )

    if args.json:
        print(json.dumps(result))
    else:
        print(f"Requests/sec: {result['rps']:.2f}")
        print(f"Latency (avg): {result['latency_avg']}")
        print(f"Latency p50:   {result['latency_p50']}")
        print(f"Latency p99:   {result['latency_p99']}")
        print(f"Requests:      {result['requests']}")
        print(f"Non-2xx:       {result['non_2xx']}")
        print(f"Errors:        {result['socket_errors']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
