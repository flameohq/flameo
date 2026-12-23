"""Run the framework load-test matrix and write a requests-per-second table.

Usage:
    python -m benchmarks.run --smoke
    python -m benchmarks.run --duration 30 --connections 300 --threads 2
    python -m benchmarks.run --tool python --duration 30 --connections 300
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
BENCH_DIR = Path(__file__).resolve().parent
DEFAULT_PORT = 8100
PAYLOAD = json.loads((BENCH_DIR / "payload.json").read_text(encoding="utf-8"))


@dataclass(frozen=True)
class Server:
    key: str
    label: str
    kind: str
    target: str
    footnote: str = ""

    def command(self, port: int) -> list[str]:
        if self.kind.startswith("granian-"):
            interface = self.kind.split("-", 1)[1]
            return [
                sys.executable,
                "-m",
                "granian",
                "--interface",
                interface,
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--workers",
                "1",
                "--http",
                "1",
                "--no-access-log",
                self.target,
            ]
        if self.kind == "native":
            return [sys.executable, "-m", self.target]
        raise ValueError(f"unknown server kind: {self.kind}")


@dataclass(frozen=True)
class Scenario:
    key: str
    label: str
    path: str


SERVERS: tuple[Server, ...] = (
    Server(
        "flameo-rsgi",
        "Flameo (RSGI with granian)",
        "granian-rsgi",
        "benchmarks.apps.flameo_app:app",
    ),
    Server(
        "flameo-asgi",
        "Flameo (ASGI with granian)",
        "granian-asgi",
        "benchmarks.apps.flameo_app:app",
    ),
    Server(
        "fastapi",
        "FastAPI (ASGI with granian)",
        "granian-asgi",
        "benchmarks.apps.fastapi_app:app",
    ),
    Server(
        "robyn",
        "Robyn (native Rust server) *",
        "native",
        "benchmarks.apps.robyn_app",
        footnote=(
            "Robyn is not an ASGI application and cannot be served by Granian; "
            "it runs on its own Rust server."
        ),
    ),
    Server(
        "sanic",
        "Sanic (ASGI with granian)",
        "granian-asgi",
        "benchmarks.apps.sanic_app:app",
    ),
)

SCENARIOS: tuple[Scenario, ...] = (
    Scenario("simple-json", "Simple JSON", "/json"),
    Scenario("large-json", "Large JSON", "/json/nested"),
    Scenario("single-row", "Single Row", "/db/employee/5"),
    Scenario("list-rows", "List Rows", "/db/employees"),
    Scenario("html", "HTML Template", "/html"),
)


@dataclass
class ServerResult:
    server: Server
    scenarios: dict[str, dict[str, Any]] = field(default_factory=dict)
    error: str | None = None


def http_get(url: str, timeout: float = 15.0) -> tuple[int, str, bytes]:
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return (
            response.status,
            response.headers.get("content-type", ""),
            response.read(),
        )


def log_tail(path: Path, limit: int = 4000) -> str:
    try:
        return path.read_text(encoding="utf-8", errors="replace")[-limit:]
    except FileNotFoundError:
        return ""


def wait_for_health(
    port: int,
    proc: subprocess.Popen[str],
    log_path: Path,
    timeout: float = 90.0,
) -> None:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(
                f"server exited with code {proc.returncode}\n{log_tail(log_path)}"
            )
        try:
            status, _, _ = http_get(f"http://127.0.0.1:{port}/health", timeout=5)
            if status == 200:
                return
        except Exception as exc:  # noqa: BLE001 - retry until timeout
            last_error = exc
        time.sleep(0.5)
    raise RuntimeError(
        f"server did not become healthy: {last_error}\n{log_tail(log_path)}"
    )


def start_server(
    server: Server,
    port: int,
    log_path: Path,
) -> tuple[subprocess.Popen[str], Any]:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_file = log_path.open("w", encoding="utf-8")
    env = os.environ.copy()
    env["BENCH_HOST"] = "127.0.0.1"
    env["BENCH_PORT"] = str(port)
    env["PYTHONPATH"] = os.pathsep.join(
        value for value in (str(ROOT), env.get("PYTHONPATH", "")) if value
    )
    kwargs: dict[str, Any] = {
        "cwd": str(ROOT),
        "env": env,
        "stdout": log_file,
        "stderr": subprocess.STDOUT,
        "text": True,
    }
    if os.name == "posix":
        kwargs["start_new_session"] = True
    else:
        kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    proc = subprocess.Popen(server.command(port), **kwargs)
    return proc, log_file


def stop_server(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    if os.name == "posix":
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except ProcessLookupError:
            return
    else:
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        if os.name == "posix":
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
        else:
            proc.kill()
        proc.wait()


def smoke_checks(port: int) -> None:
    base = f"http://127.0.0.1:{port}"

    status, _, body = http_get(f"{base}/json")
    assert status == 200, status
    assert json.loads(body) == {"message": "Hello, world!"}, body[:200]

    status, _, body = http_get(f"{base}/json/nested")
    assert status == 200, status
    assert json.loads(body) == PAYLOAD

    status, _, body = http_get(f"{base}/db/employee/5")
    assert status == 200, status
    single = json.loads(body)
    assert single == {
        "id": 5,
        "name": "Employee 05",
        "department_name": "Engineering",
        "contact_no": "+10000000005",
    }, single

    status, _, body = http_get(f"{base}/db/employees")
    assert status == 200, status
    rows = json.loads(body)
    assert isinstance(rows, list) and len(rows) == 20, len(rows)
    assert rows[0] == {
        "id": 1,
        "name": "Employee 01",
        "department_name": "Engineering",
        "contact_no": "+10000000001",
    }, rows[0]

    status, _, body = http_get(f"{base}/html")
    assert status == 200, status
    html = body.decode("utf-8")
    assert "Modern UI, rendered fast" in html
    assert "Benchmark row 1" in html
    assert 'data-row="100"' in html


def run_smoke(servers: list[Server], port: int) -> None:
    for server in servers:
        log_path = BENCH_DIR / "results" / "logs" / f"{server.key}.log"
        proc, log_file = start_server(server, port, log_path)
        try:
            wait_for_health(port, proc, log_path)
            smoke_checks(port)
            print(f"smoke ok: {server.label}")
        finally:
            stop_server(proc)
            log_file.close()


def parse_wrk(output: str) -> dict[str, Any]:
    def number(pattern: str) -> float | None:
        match = re.search(pattern, output)
        return float(match.group(1)) if match else None

    def token(pattern: str) -> str | None:
        match = re.search(pattern, output)
        return match.group(1) if match else None

    socket_errors = 0
    socket_match = re.search(
        r"Socket errors:\s*connect\s+(\d+),\s*read\s+(\d+),"
        r"\s*write\s+(\d+),\s*timeout\s+(\d+)",
        output,
    )
    if socket_match:
        socket_errors = sum(int(value) for value in socket_match.groups())

    return {
        "rps": number(r"Requests/sec:\s*([\d.]+)"),
        "latency_avg": token(r"Latency\s+([\d.]+\w+)"),
        "latency_p50": token(r"50%\s+([\d.]+\w+)"),
        "latency_p99": token(r"99%\s+([\d.]+\w+)"),
        "non_2xx": int(number(r"Non-2xx or 3xx responses:\s*(\d+)") or 0),
        "socket_errors": socket_errors,
    }


def run_wrk(
    wrk: str,
    url: str,
    duration: int,
    connections: int,
    threads: int,
    latency: bool = True,
) -> str:
    command = [
        wrk,
        f"-t{threads}",
        f"-c{connections}",
        f"-d{duration}s",
    ]
    if latency:
        command.append("--latency")
    command.append(url)
    completed = subprocess.run(
        command,
        capture_output=True,
        text=True,
        timeout=duration + 60,
        check=False,
    )
    output = completed.stdout + completed.stderr
    if completed.returncode != 0:
        raise RuntimeError(f"wrk failed with code {completed.returncode}\n{output}")
    return output


def run_pyload(
    url: str,
    duration: int,
    connections: int,
    warmup: int,
    timeout: int = 30,
) -> dict[str, Any]:
    command = [
        sys.executable,
        "-m",
        "benchmarks.pyload",
        "--url",
        url,
        "--duration",
        str(duration),
        "--connections",
        str(connections),
        "--warmup",
        str(warmup),
        "--timeout",
        str(timeout),
        "--json",
    ]
    completed = subprocess.run(
        command,
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        timeout=duration + warmup + 60,
        check=False,
    )
    if completed.returncode != 0:
        output = completed.stdout + completed.stderr
        raise RuntimeError(
            f"python load generator failed with code "
            f"{completed.returncode}\n{output}"
        )
    try:
        return json.loads(completed.stdout.strip())
    except json.JSONDecodeError as exc:
        output = completed.stdout + completed.stderr
        raise RuntimeError(
            f"python load generator returned invalid JSON: {exc}\n{output}"
        ) from exc


def run_tool(
    tool: str,
    wrk: str | None,
    url: str,
    duration: int,
    connections: int,
    threads: int,
    warmup: int,
) -> tuple[dict[str, Any], str]:
    if tool == "python":
        result = run_pyload(url, duration, connections, warmup)
        return result, json.dumps(result, indent=2)

    if wrk is None:
        raise RuntimeError("wrk is not available")

    if warmup > 0:
        run_wrk(
            wrk,
            url,
            warmup,
            connections,
            threads,
            latency=False,
        )
        time.sleep(1)
    raw = run_wrk(
        wrk,
        url,
        duration,
        connections,
        threads,
    )
    return parse_wrk(raw), raw


def markdown_table(results: list[ServerResult], meta: dict[str, Any]) -> str:
    tool = meta.get("tool", "wrk")
    tool_label = "wrk" if tool == "wrk" else "Python aiohttp generator"
    lines = [
        "# Flameo load test results",
        "",
        (
            f"{meta['duration']}s per scenario, {meta['connections']} connections, "
            f"{meta['warmup']}s warmup. Load tool: {tool_label}. "
            "Flameo/FastAPI/Sanic use a single Granian worker; "
            "Robyn uses its native server."
        ),
        "",
        "## Requests per second",
        "",
        "| Framework | " + " | ".join(scenario.label for scenario in SCENARIOS) + " |",
        "| --- | " + " | ".join("---:" for _ in SCENARIOS) + " |",
    ]

    by_key = {result.server.key: result for result in results}
    for server in SERVERS:
        result = by_key.get(server.key)
        cells: list[str] = []
        for scenario in SCENARIOS:
            value = None
            if result is not None:
                value = result.scenarios.get(scenario.key, {}).get("rps")
            cells.append(f"{value:,.0f}" if value is not None else "n/a")
        lines.append(f"| {server.label} | " + " | ".join(cells) + " |")

    footnotes = [server for server in SERVERS if server.footnote]
    if footnotes:
        lines.append("")
        for server in footnotes:
            lines.append(f"`*` {server.footnote}")

    if tool != "wrk":
        lines.append("")
        lines.append(
            "Python-generated RPS is a local convenience measurement and is "
            "not directly comparable to `wrk`/CI results."
        )

    lines.extend(
        [
            "",
            "## Latency (p50 / p99)",
            "",
            "| Framework | " + " | ".join(scenario.label for scenario in SCENARIOS) + " |",
            "| --- | " + " | ".join("---:" for _ in SCENARIOS) + " |",
        ]
    )
    for server in SERVERS:
        result = by_key.get(server.key)
        cells = []
        for scenario in SCENARIOS:
            data = result.scenarios.get(scenario.key, {}) if result else {}
            p50 = data.get("latency_p50")
            p99 = data.get("latency_p99")
            cells.append(f"{p50 or 'n/a'} / {p99 or 'n/a'}")
        lines.append(f"| {server.label} | " + " | ".join(cells) + " |")

    lines.extend(
        [
            "",
            f"Raw {tool_label} output is stored in `benchmarks/results/raw/`. "
            "Numbers are indicative: the load generator, application, and "
            "PostgreSQL run on the same machine.",
            "",
        ]
    )
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument("--connections", type=int, default=300)
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--warmup", type=int, default=3)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--output", type=Path, default=BENCH_DIR / "results")
    parser.add_argument(
        "--tool",
        choices=("wrk", "python"),
        default="wrk",
        help=(
            "load generator: wrk (CI default) or the local Python/aiohttp "
            "generator"
        ),
    )
    parser.add_argument(
        "--server",
        action="append",
        choices=[server.key for server in SERVERS],
        help="run only the named server (repeatable)",
    )
    parser.add_argument(
        "--smoke",
        action="store_true",
        help="verify every endpoint once, then exit without load testing",
    )
    args = parser.parse_args()

    servers = [
        server
        for server in SERVERS
        if not args.server or server.key in args.server
    ]

    if args.smoke:
        run_smoke(servers, args.port)
        return 0

    wrk = None
    if args.tool == "wrk":
        wrk = shutil.which("wrk")
        if wrk is None:
            raise SystemExit(
                "wrk was not found on PATH. Install it (Ubuntu: "
                "sudo apt-get install -y wrk) or use --tool python for a "
                "local Python generator."
            )

    output_dir: Path = args.output
    raw_dir = output_dir / "raw"
    log_dir = output_dir / "logs"
    raw_dir.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(parents=True, exist_ok=True)

    meta = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "duration": args.duration,
        "connections": args.connections,
        "threads": args.threads,
        "warmup": args.warmup,
        "tool": args.tool,
        "python": sys.version.split()[0],
        "platform": sys.platform,
    }

    results: list[ServerResult] = []
    failures: list[str] = []
    base = f"http://127.0.0.1:{args.port}"

    for server in servers:
        result = ServerResult(server=server)
        log_path = log_dir / f"{server.key}.log"
        proc, log_file = start_server(server, args.port, log_path)
        try:
            wait_for_health(args.port, proc, log_path)
            print(f"== {server.label}")
            for scenario in SCENARIOS:
                url = base + scenario.path
                try:
                    parsed, raw = run_tool(
                        args.tool,
                        wrk,
                        url,
                        args.duration,
                        args.connections,
                        args.threads,
                        args.warmup,
                    )
                    parsed["raw"] = str(
                        raw_dir / f"{server.key}_{scenario.key}.txt"
                    )
                    result.scenarios[scenario.key] = parsed
                    (raw_dir / f"{server.key}_{scenario.key}.txt").write_text(
                        raw, encoding="utf-8"
                    )
                    rps = parsed.get("rps")
                    if rps is not None:
                        print(f"   {scenario.label}: {rps:,.0f} req/s")
                    else:
                        print(
                            f"   {scenario.label}: failed to parse load output"
                        )
                except Exception as exc:  # noqa: BLE001 - keep other rows
                    message = f"{server.key}/{scenario.key}: {exc}"
                    failures.append(message)
                    print(f"   {scenario.label}: ERROR {exc}")
        except Exception as exc:  # noqa: BLE001 - keep other servers
            result.error = str(exc)
            failures.append(f"{server.key}: {exc}")
            print(f"== {server.label}: ERROR {exc}")
        finally:
            stop_server(proc)
            log_file.close()
        results.append(result)

    summary_json = {
        "meta": meta,
        "results": {
            result.server.key: {
                "label": result.server.label,
                "error": result.error,
                "scenarios": result.scenarios,
            }
            for result in results
        },
        "failures": failures,
    }
    (output_dir / "summary.json").write_text(
        json.dumps(summary_json, indent=2),
        encoding="utf-8",
    )
    table = markdown_table(results, meta)
    (output_dir / "summary.md").write_text(table, encoding="utf-8")
    print()
    print(table)

    if failures:
        print("\nFailures:")
        for failure in failures:
            print(f" - {failure}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
