"""Lightweight desktop control panel for the crypto market data pipeline.

Replaces multiple pop-up terminals with a single tkinter window for managing
Docker services, streaming/processing workers, dbt builds, and live DB previews.
"""

from __future__ import annotations

import ctypes
import os
import queue
import shutil
import subprocess
import sys
import threading
import time
import tkinter as tk
import webbrowser
from decimal import Decimal
from pathlib import Path
from tkinter import messagebox, ttk
from typing import Any

import psycopg
from dotenv import dotenv_values

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = PROJECT_ROOT / ".env"
SAMPLE_FILE = PROJECT_ROOT / "data" / "samples" / "btcusdt_sample.jsonl"
DBT_DIR = PROJECT_ROOT / "dbt_warehouse"

AIRFLOW_URL = "http://localhost:8080"
METABASE_URL = "http://localhost:3000"

SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4"
SPARK_JOB_CONTAINER_PATH = "/app/src/pipeline/streaming/spark_streaming_job.py"
SPARK_SUBMIT_BIN = "/opt/spark/bin/spark-submit"

LOG_MAX_LINES = 1500
RAM_WARN_THRESHOLD_GB = 5.0
LIVE_REFRESH_MS = 3000
STATUS_POLL_MS = 3000

DOCKER_SERVICES: tuple[tuple[str, str, str, str | None], ...] = (
    ("postgres", "PostgreSQL", "crypto_dw_postgres", None),
    ("kafka", "Kafka", "crypto_dw_kafka", "streaming"),
    ("spark", "Spark", "crypto_dw_spark", "streaming"),
    ("airflow", "Airflow", "crypto_dw_airflow", "warehouse"),
    ("metabase", "Metabase", "crypto_dw_metabase", "warehouse"),
)

WORKERS: tuple[tuple[str, str], ...] = (
    ("spark_job", "Spark 3-in-1"),
    ("ingest", "Ingestion"),
    ("worker", "Anomaly Worker"),
    ("api", "FastAPI"),
)

LOG_TABS: tuple[tuple[str, str], ...] = (
    ("system", "System / dbt"),
    ("spark_job", "Spark 3-in-1"),
    ("ingest", "Ingestion"),
    ("worker", "Anomaly Worker"),
    ("api", "FastAPI"),
)

STATE_COLORS: dict[str, str] = {
    "healthy": "#16A34A",
    "running": "#16A34A",
    "starting": "#D97706",
    "stopped": "#94A3B8",
    "docker_down": "#DC2626",
}


class _MemoryStatusEx(ctypes.Structure):
    _fields_ = [
        ("dwLength", ctypes.c_ulong),
        ("dwMemoryLoad", ctypes.c_ulong),
        ("ullTotalPhys", ctypes.c_ulonglong),
        ("ullAvailPhys", ctypes.c_ulonglong),
        ("ullTotalPageFile", ctypes.c_ulonglong),
        ("ullAvailPageFile", ctypes.c_ulonglong),
        ("ullTotalVirtual", ctypes.c_ulonglong),
        ("ullAvailVirtual", ctypes.c_ulonglong),
        ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
    ]


def subprocess_creationflags() -> int:
    """Return CREATE_NO_WINDOW on Windows to avoid spawning console windows."""
    if sys.platform == "win32":
        return int(getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000))
    return 0


def get_free_ram_gb() -> tuple[float, float]:
    """Return (free_gb, total_gb) physical memory using native Windows API."""
    if sys.platform != "win32":
        return (0.0, 0.0)
    try:
        status = _MemoryStatusEx()
        status.dwLength = ctypes.sizeof(_MemoryStatusEx)
        if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return (0.0, 0.0)
        gib = 1024**3
        return (status.ullAvailPhys / gib, status.ullTotalPhys / gib)
    except (AttributeError, OSError, ValueError):
        return (0.0, 0.0)


def load_project_env() -> dict[str, str]:
    """Merge current process env with cleaned values from .env and src PYTHONPATH."""
    env = dict(os.environ)
    if ENV_FILE.is_file():
        for key, value in dotenv_values(ENV_FILE).items():
            if value is not None:
                env[key] = value.strip().strip('"').strip("'")
    src_path = str(PROJECT_ROOT / "src")
    existing_pp = env.get("PYTHONPATH", "")
    parts = [p for p in existing_pp.split(os.pathsep) if p]
    if src_path not in parts:
        env["PYTHONPATH"] = os.pathsep.join([src_path, *parts])
    return env


def get_database_url(env: dict[str, str] | None = None) -> str:
    """Return DATABASE_URL from provided or loaded project environment."""
    source = env if env is not None else load_project_env()
    return source.get("DATABASE_URL", "").strip()


def locate_dbt_executable() -> str | None:
    """Find dbt executable inside active Python environment or PATH."""
    py_dir = Path(sys.executable).resolve().parent
    candidates = [
        py_dir / "Scripts" / "dbt.exe",
        py_dir / "dbt.exe",
        py_dir / "dbt",
    ]
    for candidate in candidates:
        if candidate.is_file():
            return str(candidate)
    return shutil.which("dbt")


def build_spark_command() -> list[str]:
    """Build docker exec command for the unified 3-in-1 PySpark streaming job."""
    return [
        "docker",
        "exec",
        "crypto_dw_spark",
        SPARK_SUBMIT_BIN,
        "--packages",
        SPARK_KAFKA_PACKAGE,
        SPARK_JOB_CONTAINER_PATH,
    ]


def build_ingest_command(source: str, symbol: str) -> list[str]:
    """Build command for live Binance WebSocket or offline JSONL replay ingestion."""
    clean_symbol = (symbol or "BTCUSDT").strip().upper()
    cmd = [
        sys.executable,
        "-u",
        "-m",
        "pipeline.ingest",
        "--source",
        source,
        "--symbol",
        clean_symbol,
        "--sink",
        "kafka",
    ]
    if source == "replay":
        cmd.extend(["--file", str(SAMPLE_FILE), "--speed", "0.01"])
    return cmd


def build_worker_command(symbol: str) -> list[str]:
    """Build command for the continuous Rolling Z-Score worker."""
    clean_symbol = (symbol or "BTCUSDT").strip().upper()
    return [
        sys.executable,
        "-u",
        "-m",
        "pipeline.processing.process",
        "--symbol",
        clean_symbol,
        "--interval",
        "10.0",
    ]


def build_api_command() -> list[str]:
    """Build command for the FastAPI inspection microservice."""
    return [
        sys.executable,
        "-u",
        "-m",
        "uvicorn",
        "pipeline.api.main:app",
        "--port",
        "8000",
    ]


def parse_docker_ps_output(output: str) -> dict[str, tuple[str, str]]:
    """Parse `docker ps -a --format '{{.Names}}|{{.Status}}'` into state tuples."""
    parsed: dict[str, tuple[str, str]] = {}
    for line in output.splitlines():
        line = line.strip()
        if not line or "|" not in line:
            continue
        name, status_text = line.split("|", 1)
        lower = status_text.lower()
        if "(healthy)" in lower:
            state = "healthy"
        elif "health: starting" in lower:
            state = "starting"
        elif lower.startswith("up"):
            state = "running"
        else:
            state = "stopped"
        parsed[name.strip()] = (state, status_text.strip())
    return parsed


def poll_docker_statuses() -> tuple[bool, dict[str, tuple[str, str]]]:
    """Query Docker daemon for statuses of known containers."""
    try:
        proc = subprocess.run(
            ["docker", "ps", "-a", "--format", "{{.Names}}|{{.Status}}"],
            cwd=str(PROJECT_ROOT),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=5,
            creationflags=subprocess_creationflags(),
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return (False, {})
    if proc.returncode != 0:
        return (False, {})
    return (True, parse_docker_ps_output(proc.stdout))


def _format_decimal(value: Any, decimals: int = 2) -> str:
    """Format numeric DB values concisely for table display."""
    if value is None:
        return ""
    if isinstance(value, (int, float, Decimal)):
        num = float(value)
        if decimals == 2:
            return f"{num:,.2f}"
        text = f"{num:.{decimals}f}".rstrip("0").rstrip(".")
        return text or "0"
    return str(value)


def fetch_live_snapshot(db_url: str, symbol: str) -> dict[str, Any]:
    """Fetch counts and top 10 latest rows from raw.trades, ops.bars, and ops.alerts."""
    if not db_url:
        return {"ok": False, "error": "DATABASE_URL is not configured"}
    clean_symbol = (symbol or "BTCUSDT").strip().upper()
    counts_sql = """
        SELECT
            (SELECT COUNT(*) FROM raw.trades WHERE symbol = %s),
            (SELECT COUNT(*) FROM ops.bars WHERE symbol = %s AND bar_seconds = 60),
            (SELECT COUNT(*) FROM ops.alerts WHERE symbol = %s),
            (SELECT COUNT(*) FROM raw.rejected_events);
    """
    trades_sql = """
        SELECT
            trade_id,
            symbol,
            price,
            quantity,
            to_char(to_timestamp(trade_time_ms / 1000.0) AT TIME ZONE 'UTC',
                    'YYYY-MM-DD HH24:MI:SS.MS'),
            is_buyer_maker
        FROM raw.trades
        WHERE symbol = %s
        ORDER BY trade_time_ms DESC, trade_id DESC
        LIMIT 10;
    """
    bars_sql = """
        SELECT
            to_char(to_timestamp(bar_start_ms / 1000.0) AT TIME ZONE 'UTC',
                    'YYYY-MM-DD HH24:MI:SS'),
            symbol,
            open,
            high,
            low,
            close,
            volume,
            trade_count
        FROM ops.bars
        WHERE symbol = %s AND bar_seconds = 60
        ORDER BY bar_start_ms DESC
        LIMIT 10;
    """
    alerts_sql = """
        SELECT
            alert_id,
            to_char(to_timestamp(bar_end_ms / 1000.0) AT TIME ZONE 'UTC',
                    'YYYY-MM-DD HH24:MI:SS'),
            symbol,
            detector,
            details_json->>'alert_type',
            ROUND(score::numeric, 3),
            threshold
        FROM ops.alerts
        WHERE symbol = %s
        ORDER BY bar_end_ms DESC
        LIMIT 10;
    """
    try:
        with psycopg.connect(db_url, connect_timeout=2) as conn, conn.cursor() as cur:
            cur.execute(counts_sql, (clean_symbol, clean_symbol, clean_symbol))
            counts_row = cur.fetchone() or (0, 0, 0, 0)

            cur.execute(trades_sql, (clean_symbol,))
            trades_rows = [
                (
                    r[0],
                    r[1],
                    _format_decimal(r[2], 2),
                    _format_decimal(r[3], 6),
                    r[4],
                    "Sell" if r[5] else "Buy",
                )
                for r in cur.fetchall()
            ]

            cur.execute(bars_sql, (clean_symbol,))
            bars_rows = [
                (
                    r[0],
                    r[1],
                    _format_decimal(r[2], 2),
                    _format_decimal(r[3], 2),
                    _format_decimal(r[4], 2),
                    _format_decimal(r[5], 2),
                    _format_decimal(r[6], 5),
                    r[7],
                )
                for r in cur.fetchall()
            ]

            cur.execute(alerts_sql, (clean_symbol,))
            alerts_rows = [
                (
                    r[0],
                    r[1],
                    r[2],
                    r[3],
                    r[4] or "",
                    _format_decimal(r[5], 3),
                    _format_decimal(r[6], 2),
                )
                for r in cur.fetchall()
            ]
    except psycopg.Error as exc:
        short_err = str(exc).splitlines()[0] if str(exc) else "DB connection error"
        return {"ok": False, "error": short_err}

    return {
        "ok": True,
        "symbol": clean_symbol,
        "counts": tuple(int(c) for c in counts_row),
        "trades": trades_rows,
        "bars": bars_rows,
        "alerts": alerts_rows,
        "updated_at": time.strftime("%H:%M:%S"),
    }


def _kill_spark_orphans_in_container() -> None:
    """Terminate lingering spark_streaming_job processes inside crypto_dw_spark."""
    script_term = (
        'for p in /proc/[0-9]*; do '
        '[ "${p##*/}" = "1" ] && continue; '
        'grep -q spark_streaming_job "$p/cmdline" 2>/dev/null && kill -TERM "${p##*/}" 2>/dev/null; '
        'done; exit 0'
    )
    script_kill = (
        'for p in /proc/[0-9]*; do '
        '[ "${p##*/}" = "1" ] && continue; '
        'grep -q spark_streaming_job "$p/cmdline" 2>/dev/null && kill -KILL "${p##*/}" 2>/dev/null; '
        'done; exit 0'
    )
    try:
        subprocess.run(
            ["docker", "exec", "crypto_dw_spark", "bash", "-c", script_term],
            capture_output=True,
            timeout=5,
            creationflags=subprocess_creationflags(),
            check=False,
        )
        time.sleep(2.0)
        subprocess.run(
            ["docker", "exec", "crypto_dw_spark", "bash", "-c", script_kill],
            capture_output=True,
            timeout=5,
            creationflags=subprocess_creationflags(),
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        pass


class ManagedProcess:
    """Tracks one subprocess and streams combined stdout/stderr lines to a queue."""

    def __init__(self, key: str, log_queue: queue.Queue[tuple[str, str]]) -> None:
        self.key = key
        self._log_queue = log_queue
        self._proc: subprocess.Popen[str] | None = None
        self._lock = threading.Lock()

    def is_running(self) -> bool:
        with self._lock:
            return self._proc is not None and self._proc.poll() is None

    def start(self, cmd: list[str], env: dict[str, str], cwd: Path = PROJECT_ROOT) -> bool:
        with self._lock:
            if self._proc is not None and self._proc.poll() is None:
                return False
            try:
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(cwd),
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    bufsize=1,
                    creationflags=subprocess_creationflags(),
                )
            except OSError as exc:
                self._log_queue.put((self.key, f"[ERROR] Failed to start: {exc}\n"))
                return False
            self._proc = proc
        self._log_queue.put((self.key, f"[INFO] Started: {' '.join(cmd)}\n"))
        reader = threading.Thread(target=self._read_output, args=(proc,), daemon=True)
        reader.start()
        return True

    def _read_output(self, proc: subprocess.Popen[str]) -> None:
        if proc.stdout is not None:
            for line in proc.stdout:
                self._log_queue.put((self.key, line))
        rc = proc.wait()
        self._log_queue.put((self.key, f"[INFO] Process exited (code {rc}).\n"))

    def stop(self) -> None:
        with self._lock:
            proc = self._proc
            self._proc = None
        if proc is not None and proc.poll() is None:
            try:
                proc.terminate()
                proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    pass
            except OSError:
                pass
        if self.key == "spark_job":
            _kill_spark_orphans_in_container()


class ControlPanelApp:
    """Main tkinter desktop UI for controlling the pipeline and inspecting live data."""

    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title("Crypto Pipeline Control Panel")
        self.root.geometry("1160x760")
        self.root.minsize(960, 620)
        self.root.configure(bg="#F4F6F9")

        self._log_queue: queue.Queue[tuple[str, str]] = queue.Queue()
        self._ui_queue: queue.Queue[tuple[str, Any]] = queue.Queue()
        self._workers: dict[str, ManagedProcess] = {
            key: ManagedProcess(key, self._log_queue) for key, _ in WORKERS
        }

        self._docker_online = False
        self._docker_states: dict[str, tuple[str, str]] = {}
        self._docker_busy: set[str] = set()
        self._status_poll_busy = False
        self._db_refresh_busy = False
        self._dbt_busy = False
        self._start_all_busy = False
        self._closing = False

        self.source_var = tk.StringVar(value="binance")
        self.symbol_var = tk.StringVar(value="BTCUSDT")
        self.auto_refresh_var = tk.BooleanVar(value=True)
        self.ram_var = tk.StringVar(value="RAM: checking...")
        self.db_status_var = tk.StringVar(value="DB: Checking")
        self.updated_var = tk.StringVar(value="Updated: --:--:--")

        self._count_vars = {
            "trades": tk.StringVar(value="raw.trades: —"),
            "bars": tk.StringVar(value="ops.bars: —"),
            "alerts": tk.StringVar(value="ops.alerts: —"),
            "rejected": tk.StringVar(value="rejected: —"),
        }

        self._docker_dots: dict[str, tk.Label] = {}
        self._docker_buttons: dict[str, ttk.Button] = {}
        self._worker_dots: dict[str, tk.Label] = {}
        self._worker_buttons: dict[str, ttk.Button] = {}
        self._log_widgets: dict[str, tk.Text] = {}
        self._log_line_counts: dict[str, int] = {}
        self._trees: dict[str, ttk.Treeview] = {}

        self._configure_styles()
        self._build_layout()
        self._log("system", f"[INFO] Project root: {PROJECT_ROOT}\n")

        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self._drain_queues()
        self._schedule_status_poll()
        self._schedule_live_refresh()

    def _configure_styles(self) -> None:
        style = ttk.Style(self.root)
        if "clam" in style.theme_names():
            style.theme_use("clam")
        style.configure("App.TFrame", background="#F4F6F9")
        style.configure("Card.TFrame", background="#FFFFFF", relief="solid", borderwidth=1)
        style.configure(
            "Card.TLabelframe",
            background="#FFFFFF",
            bordercolor="#E2E8F0",
            relief="solid",
            borderwidth=1,
        )
        style.configure(
            "Card.TLabelframe.Label",
            background="#FFFFFF",
            foreground="#0F172A",
            font=("Segoe UI", 9, "bold"),
        )
        style.configure("TLabel", background="#FFFFFF", foreground="#1E293B", font=("Segoe UI", 9))
        style.configure("Header.TLabel", background="#FFFFFF", foreground="#0F172A",
                        font=("Segoe UI", 13, "bold"))
        style.configure("Meta.TLabel", background="#FFFFFF", foreground="#475569",
                        font=("Segoe UI", 9))
        style.configure("Count.TLabel", background="#EFF6FF", foreground="#1D4ED8",
                        font=("Segoe UI", 9, "bold"), padding=(8, 3))
        style.configure("Primary.TButton", font=("Segoe UI", 9, "bold"),
                        background="#2563EB", foreground="#FFFFFF", padding=(12, 5))
        style.map("Primary.TButton", background=[("active", "#1D4ED8"), ("disabled", "#93C5FD")])
        style.configure("Danger.TButton", font=("Segoe UI", 9, "bold"),
                        background="#DC2626", foreground="#FFFFFF", padding=(12, 5))
        style.map("Danger.TButton", background=[("active", "#B91C1C"), ("disabled", "#FCA5A5")])
        style.configure("TButton", font=("Segoe UI", 9), padding=(8, 4))
        style.configure("TNotebook", background="#F4F6F9", borderwidth=0)
        style.configure("TNotebook.Tab", font=("Segoe UI", 9), padding=(12, 5))
        style.map("TNotebook.Tab",
                  background=[("selected", "#FFFFFF")],
                  foreground=[("selected", "#2563EB")])
        style.configure("Treeview", font=("Consolas", 9), rowheight=22,
                        background="#FFFFFF", fieldbackground="#FFFFFF")
        style.configure("Treeview.Heading", font=("Segoe UI", 8, "bold"),
                        background="#F1F5F9", foreground="#0F172A")

    def _build_layout(self) -> None:
        container = ttk.Frame(self.root, style="App.TFrame", padding=10)
        container.pack(fill="both", expand=True)

        # Header bar
        header = ttk.Frame(container, style="Card.TFrame", padding=(14, 10))
        header.pack(fill="x", pady=(0, 8))

        title_col = ttk.Frame(header, style="Card.TFrame")
        title_col.pack(side="left", fill="y")
        ttk.Label(title_col, text="Crypto Pipeline Control Panel",
                  style="Header.TLabel").pack(anchor="w")
        ttk.Label(title_col, textvariable=self.ram_var,
                  style="Meta.TLabel").pack(anchor="w", pady=(2, 0))

        action_col = ttk.Frame(header, style="Card.TFrame")
        action_col.pack(side="right")
        self.start_all_btn = ttk.Button(
            action_col, text="Start All", style="Primary.TButton", command=self._on_start_all
        )
        self.start_all_btn.pack(side="left", padx=(0, 6))
        self.stop_all_btn = ttk.Button(
            action_col, text="Stop All", style="Danger.TButton", command=self._on_stop_all
        )
        self.stop_all_btn.pack(side="left")

        # Controls grid (Docker + Workers + Demo Params & Quick Actions)
        controls = ttk.Frame(container, style="App.TFrame")
        controls.pack(fill="x", pady=(0, 8))
        controls.columnconfigure(0, weight=1)
        controls.columnconfigure(1, weight=1)

        docker_frame = ttk.LabelFrame(
            controls, text="Docker Services", style="Card.TLabelframe", padding=(10, 6)
        )
        docker_frame.grid(row=0, column=0, sticky="nsew", padx=(0, 4))
        for idx, (key, label, _container, _profile) in enumerate(DOCKER_SERVICES):
            col = idx % 3
            row = idx // 3
            cell = ttk.Frame(docker_frame, style="Card.TFrame")
            cell.grid(row=row, column=col, sticky="w", padx=(0, 12), pady=3)
            dot = tk.Label(cell, text="●", fg="#94A3B8", bg="#FFFFFF", font=("Segoe UI", 10))
            dot.pack(side="left", padx=(0, 4))
            ttk.Label(cell, text=label, width=11).pack(side="left")
            btn = ttk.Button(
                cell, text="Start", width=6, command=lambda k=key: self._on_toggle_docker(k)
            )
            btn.pack(side="left", padx=(2, 0))
            self._docker_dots[key] = dot
            self._docker_buttons[key] = btn

        worker_frame = ttk.LabelFrame(
            controls, text="Workers & API", style="Card.TLabelframe", padding=(10, 6)
        )
        worker_frame.grid(row=0, column=1, sticky="nsew", padx=(4, 0))
        for idx, (key, label) in enumerate(WORKERS):
            col = idx % 2
            row = idx // 2
            cell = ttk.Frame(worker_frame, style="Card.TFrame")
            cell.grid(row=row, column=col, sticky="w", padx=(0, 16), pady=3)
            dot = tk.Label(cell, text="●", fg="#94A3B8", bg="#FFFFFF", font=("Segoe UI", 10))
            dot.pack(side="left", padx=(0, 4))
            ttk.Label(cell, text=label, width=14).pack(side="left")
            btn = ttk.Button(
                cell, text="Start", width=6, command=lambda k=key: self._on_toggle_worker(k)
            )
            btn.pack(side="left", padx=(2, 0))
            self._worker_dots[key] = dot
            self._worker_buttons[key] = btn

        # Demo Parameters & Quick Actions bar
        bar = ttk.Frame(container, style="Card.TFrame", padding=(12, 8))
        bar.pack(fill="x", pady=(0, 8))

        ttk.Label(bar, text="Source:", font=("Segoe UI", 9, "bold")).pack(side="left", padx=(0, 4))
        ttk.Radiobutton(
            bar, text="Binance Live", value="binance", variable=self.source_var
        ).pack(side="left", padx=(0, 6))
        ttk.Radiobutton(
            bar, text="Replay Sample", value="replay", variable=self.source_var
        ).pack(side="left", padx=(0, 14))

        ttk.Label(bar, text="Symbol:", font=("Segoe UI", 9, "bold")).pack(side="left", padx=(0, 4))
        symbol_box = ttk.Combobox(
            bar, textvariable=self.symbol_var, values=("BTCUSDT", "ETHUSDT", "SOLUSDT"), width=10
        )
        symbol_box.pack(side="left", padx=(0, 16))

        ttk.Button(bar, text="Clear Log", command=self._on_clear_log).pack(side="right", padx=(6, 0))
        ttk.Button(
            bar, text="Open Metabase (:3000)", command=lambda: webbrowser.open(METABASE_URL)
        ).pack(side="right", padx=(6, 0))
        ttk.Button(
            bar, text="Open Airflow (:8080)", command=lambda: webbrowser.open(AIRFLOW_URL)
        ).pack(side="right", padx=(6, 0))
        self.dbt_btn = ttk.Button(bar, text="Run dbt build", command=self._on_run_dbt)
        self.dbt_btn.pack(side="right", padx=(6, 0))

        # Main Notebook: Live Data + Log tabs
        self.notebook = ttk.Notebook(container)
        self.notebook.pack(fill="both", expand=True)

        self._build_live_data_tab()
        self._build_log_tabs()

    def _build_live_data_tab(self) -> None:
        tab = ttk.Frame(self.notebook, style="Card.TFrame", padding=8)
        self.notebook.add(tab, text="Live Data")

        top = ttk.Frame(tab, style="Card.TFrame")
        top.pack(fill="x", pady=(0, 8))

        for var in self._count_vars.values():
            ttk.Label(top, textvariable=var, style="Count.TLabel").pack(side="left", padx=(0, 6))

        ttk.Button(top, text="Refresh Now", command=self._trigger_live_refresh).pack(side="right")
        ttk.Checkbutton(
            top, text="Auto-refresh (3s)", variable=self.auto_refresh_var
        ).pack(side="right", padx=(0, 10))
        ttk.Label(top, textvariable=self.updated_var, style="Meta.TLabel").pack(
            side="right", padx=(0, 12)
        )
        self.db_status_label = tk.Label(
            top, textvariable=self.db_status_var, fg="#475569", bg="#FFFFFF",
            font=("Segoe UI", 9, "bold")
        )
        self.db_status_label.pack(side="right", padx=(0, 12))

        paned = ttk.PanedWindow(tab, orient="vertical")
        paned.pack(fill="both", expand=True)

        trade_cols = (
            ("trade_id", "Trade ID", 105, "e"),
            ("symbol", "Symbol", 80, "center"),
            ("price", "Price", 115, "e"),
            ("quantity", "Quantity", 105, "e"),
            ("trade_time_utc", "Trade Time (UTC)", 180, "center"),
            ("maker", "Side", 65, "center"),
        )
        bar_cols = (
            ("bar_start_utc", "Bar Start (UTC)", 155, "center"),
            ("symbol", "Symbol", 80, "center"),
            ("open", "Open", 105, "e"),
            ("high", "High", 105, "e"),
            ("low", "Low", 105, "e"),
            ("close", "Close", 105, "e"),
            ("volume", "Volume", 105, "e"),
            ("trades", "Trades", 75, "e"),
        )
        alert_cols = (
            ("alert_id", "ID", 60, "e"),
            ("bar_end_utc", "Bar End (UTC)", 155, "center"),
            ("symbol", "Symbol", 80, "center"),
            ("detector", "Detector", 90, "center"),
            ("alert_type", "Type", 120, "center"),
            ("score", "Score", 90, "e"),
            ("threshold", "Threshold", 80, "e"),
        )

        self._trees["trades"] = self._create_table_panel(
            paned, "Latest raw.trades (Top 10)", trade_cols, weight=3
        )
        self._trees["bars"] = self._create_table_panel(
            paned, "Latest ops.bars (1m, Top 10)", bar_cols, weight=3
        )
        self._trees["alerts"] = self._create_table_panel(
            paned, "Latest ops.alerts (Top 10)", alert_cols, weight=2
        )

    def _create_table_panel(
        self,
        paned: ttk.PanedWindow,
        title: str,
        columns: tuple[tuple[str, str, int, str], ...],
        weight: int,
    ) -> ttk.Treeview:
        frame = ttk.LabelFrame(paned, text=title, style="Card.TLabelframe", padding=4)
        paned.add(frame, weight=weight)
        col_ids = [c[0] for c in columns]
        tree = ttk.Treeview(frame, columns=col_ids, show="headings", height=5)
        tree.tag_configure("odd", background="#F8FAFC")
        tree.tag_configure("even", background="#FFFFFF")
        for col_id, heading, width, anchor in columns:
            tree.heading(col_id, text=heading)
            tree.column(col_id, width=width, anchor=anchor, stretch=True)
        vsb = ttk.Scrollbar(frame, orient="vertical", command=tree.yview)
        tree.configure(yscrollcommand=vsb.set)
        tree.pack(side="left", fill="both", expand=True)
        vsb.pack(side="right", fill="y")
        return tree

    def _build_log_tabs(self) -> None:
        for key, label in LOG_TABS:
            frame = ttk.Frame(self.notebook, style="Card.TFrame")
            self.notebook.add(frame, text=label)
            text = tk.Text(
                frame,
                wrap="none",
                state="disabled",
                bg="#1E1E1E",
                fg="#E5E7EB",
                insertbackground="#E5E7EB",
                font=("Consolas", 9),
                relief="flat",
                padx=8,
                pady=6,
            )
            text.tag_configure("error", foreground="#F87171")
            text.tag_configure("warn", foreground="#FBBF24")
            text.tag_configure("info", foreground="#93C5FD")
            vsb = ttk.Scrollbar(frame, orient="vertical", command=text.yview)
            hsb = ttk.Scrollbar(frame, orient="horizontal", command=text.xview)
            text.configure(yscrollcommand=vsb.set, xscrollcommand=hsb.set)
            text.grid(row=0, column=0, sticky="nsew")
            vsb.grid(row=0, column=1, sticky="ns")
            hsb.grid(row=1, column=0, sticky="ew")
            frame.rowconfigure(0, weight=1)
            frame.columnconfigure(0, weight=1)
            self._log_widgets[key] = text
            self._log_line_counts[key] = 0

    def _log(self, tab_key: str, line: str) -> None:
        self._log_queue.put((tab_key, line))

    def _append_log_widget(self, tab_key: str, line: str) -> None:
        widget = self._log_widgets.get(tab_key)
        if widget is None:
            return
        if not line.endswith("\n"):
            line += "\n"
        upper = line.upper()
        tag = ""
        if "ERROR" in upper or "TRACEBACK" in upper or "EXCEPTION" in upper or "FAILED" in upper:
            tag = "error"
        elif "WARN" in upper:
            tag = "warn"
        elif line.startswith("[INFO]"):
            tag = "info"

        widget.configure(state="normal")
        widget.insert("end", line, tag)
        count = self._log_line_counts[tab_key] + 1
        if count > LOG_MAX_LINES:
            excess = count - LOG_MAX_LINES
            widget.delete("1.0", f"{excess + 1}.0")
            count = LOG_MAX_LINES
        self._log_line_counts[tab_key] = count
        widget.see("end")
        widget.configure(state="disabled")

    def _drain_queues(self) -> None:
        processed = 0
        while processed < 200:
            try:
                tab_key, line = self._log_queue.get_nowait()
            except queue.Empty:
                break
            self._append_log_widget(tab_key, line)
            processed += 1

        while True:
            try:
                kind, payload = self._ui_queue.get_nowait()
            except queue.Empty:
                break
            if kind == "destroy":
                self.root.destroy()
                return
            if self._closing:
                continue
            if kind == "docker_status":
                self._apply_docker_status(*payload)
            elif kind == "live_data":
                self._apply_live_snapshot(payload)
            elif kind == "docker_done":
                self._docker_busy.discard(payload)
                self._trigger_status_poll()
            elif kind == "dbt_done":
                self._dbt_busy = False
                self.dbt_btn.configure(state="normal")
            elif kind == "start_all_done":
                self._start_all_busy = False
                self.start_all_btn.configure(state="normal")

        if not self._closing:
            self._refresh_worker_indicators()
        self.root.after(150, self._drain_queues)

    def _refresh_worker_indicators(self) -> None:
        for key, _label in WORKERS:
            running = self._workers[key].is_running()
            self._worker_dots[key].configure(fg="#16A34A" if running else "#94A3B8")
            self._worker_buttons[key].configure(text="Stop" if running else "Start")

    def _apply_docker_status(self, online: bool, states: dict[str, tuple[str, str]]) -> None:
        self._docker_online = online
        self._docker_states = states
        for key, _label, container, _profile in DOCKER_SERVICES:
            if not online:
                state = "docker_down"
            else:
                state, _text = states.get(container, ("stopped", "Not created"))
            self._docker_dots[key].configure(fg=STATE_COLORS.get(state, "#94A3B8"))
            is_up = state in ("healthy", "running", "starting")
            btn = self._docker_buttons[key]
            btn.configure(text="Stop" if is_up else "Start")
            btn.configure(state="disabled" if key in self._docker_busy else "normal")

        free_gb, total_gb = get_free_ram_gb()
        docker_txt = "Docker: Ready" if online else "Docker: Offline"
        if total_gb > 0:
            self.ram_var.set(f"{docker_txt}   |   Free RAM: {free_gb:.1f} / {total_gb:.1f} GB")
        else:
            self.ram_var.set(docker_txt)

    def _schedule_status_poll(self) -> None:
        if self._closing:
            return
        self._trigger_status_poll()
        self.root.after(STATUS_POLL_MS, self._schedule_status_poll)

    def _trigger_status_poll(self) -> None:
        if self._status_poll_busy:
            return
        self._status_poll_busy = True

        def _task() -> None:
            try:
                online, states = poll_docker_statuses()
                self._ui_queue.put(("docker_status", (online, states)))
            finally:
                self._status_poll_busy = False

        threading.Thread(target=_task, daemon=True).start()

    def _schedule_live_refresh(self) -> None:
        if self._closing:
            return
        if self.auto_refresh_var.get():
            self._trigger_live_refresh()
        self.root.after(LIVE_REFRESH_MS, self._schedule_live_refresh)

    def _trigger_live_refresh(self) -> None:
        if self._db_refresh_busy:
            return
        self._db_refresh_busy = True
        symbol = self.symbol_var.get().strip().upper() or "BTCUSDT"
        db_url = get_database_url()

        def _task() -> None:
            try:
                snapshot = fetch_live_snapshot(db_url, symbol)
                self._ui_queue.put(("live_data", snapshot))
            finally:
                self._db_refresh_busy = False

        threading.Thread(target=_task, daemon=True).start()

    def _apply_live_snapshot(self, snapshot: dict[str, Any]) -> None:
        if not snapshot.get("ok"):
            self.db_status_var.set("DB: Offline")
            self.db_status_label.configure(fg="#DC2626")
            return
        self.db_status_var.set(f"DB: Connected ({snapshot['symbol']})")
        self.db_status_label.configure(fg="#16A34A")
        self.updated_var.set(f"Updated: {snapshot['updated_at']}")

        trades_n, bars_n, alerts_n, rej_n = snapshot["counts"]
        self._count_vars["trades"].set(f"raw.trades: {trades_n:,}")
        self._count_vars["bars"].set(f"ops.bars: {bars_n:,}")
        self._count_vars["alerts"].set(f"ops.alerts: {alerts_n:,}")
        self._count_vars["rejected"].set(f"rejected: {rej_n:,}")

        for table_key in ("trades", "bars", "alerts"):
            tree = self._trees[table_key]
            for item in tree.get_children():
                tree.delete(item)
            for idx, row in enumerate(snapshot[table_key]):
                tag = "odd" if idx % 2 else "even"
                tree.insert("", "end", values=row, tags=(tag,))

    def _run_logged_command(self, cmd: list[str], cwd: Path = PROJECT_ROOT) -> int:
        self._log("system", f"[INFO] $ {' '.join(cmd)}\n")
        try:
            proc = subprocess.Popen(
                cmd,
                cwd=str(cwd),
                env=load_project_env(),
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                creationflags=subprocess_creationflags(),
            )
            if proc.stdout is not None:
                for line in proc.stdout:
                    self._log("system", line)
            return proc.wait()
        except OSError as exc:
            self._log("system", f"[ERROR] Command failed: {exc}\n")
            return 1

    def _on_toggle_docker(self, key: str) -> None:
        if key in self._docker_busy:
            return
        svc = next((s for s in DOCKER_SERVICES if s[0] == key), None)
        if svc is None:
            return
        _key, _label, container, profile = svc
        state = self._docker_states.get(container, ("stopped", ""))[0]
        is_up = state in ("healthy", "running", "starting")

        self._docker_busy.add(key)
        self._docker_buttons[key].configure(state="disabled")

        def _task() -> None:
            try:
                if is_up:
                    if key == "spark" and self._workers["spark_job"].is_running():
                        self._workers["spark_job"].stop()
                    self._run_logged_command(["docker", "compose", "stop", key])
                else:
                    cmd = ["docker", "compose"]
                    if profile:
                        cmd.extend(["--profile", profile])
                    cmd.extend(["up", "-d", key])
                    self._run_logged_command(cmd)
            finally:
                self._ui_queue.put(("docker_done", key))

        threading.Thread(target=_task, daemon=True).start()

    def _start_worker(self, key: str) -> None:
        env = load_project_env()
        symbol = self.symbol_var.get().strip().upper() or "BTCUSDT"
        source = self.source_var.get()
        if key == "spark_job":
            cmd = build_spark_command()
        elif key == "ingest":
            cmd = build_ingest_command(source, symbol)
        elif key == "worker":
            cmd = build_worker_command(symbol)
        elif key == "api":
            cmd = build_api_command()
        else:
            return
        self._workers[key].start(cmd, env=env)

    def _on_toggle_worker(self, key: str) -> None:
        worker = self._workers[key]
        if worker.is_running():
            threading.Thread(target=worker.stop, daemon=True).start()
        else:
            if key in ("ingest", "worker") and not ENV_FILE.is_file():
                messagebox.showwarning(
                    "Missing .env",
                    "Create .env from .env.example before starting pipeline workers.",
                )
                return
            self._start_worker(key)

    def _on_start_all(self) -> None:
        if self._start_all_busy:
            return
        if not ENV_FILE.is_file():
            messagebox.showwarning(
                "Missing .env",
                "Create .env from .env.example before running Start All.",
            )
            return
        free_gb, _total_gb = get_free_ram_gb()
        if 0 < free_gb < RAM_WARN_THRESHOLD_GB:
            proceed = messagebox.askyesno(
                "Low Free RAM",
                f"Only {free_gb:.1f} GB RAM is free (recommended >= {RAM_WARN_THRESHOLD_GB:.0f} GB "
                "to run streaming + warehouse together).\n\nContinue starting all services?",
            )
            if not proceed:
                return

        self._start_all_busy = True
        self.start_all_btn.configure(state="disabled")

        def _task() -> None:
            try:
                steps = [
                    ["docker", "compose", "up", "-d", "postgres"],
                    ["docker", "compose", "--profile", "streaming", "up", "-d"],
                    ["docker", "compose", "--profile", "warehouse", "up", "-d"],
                ]
                for cmd in steps:
                    rc = self._run_logged_command(cmd)
                    if rc != 0:
                        self._log("system", "[ERROR] Start All aborted on compose error.\n")
                        return

                self._log("system", "[INFO] Waiting for Postgres and Kafka to become healthy...\n")
                deadline = time.time() + 45
                ready = False
                while time.time() < deadline:
                    online, states = poll_docker_statuses()
                    if online:
                        self._ui_queue.put(("docker_status", (online, states)))
                        pg_ok = states.get("crypto_dw_postgres", ("stopped", ""))[0] == "healthy"
                        kf_ok = states.get("crypto_dw_kafka", ("stopped", ""))[0] == "healthy"
                        sp_ok = states.get("crypto_dw_spark", ("stopped", ""))[0] in (
                            "running",
                            "healthy",
                        )
                        if pg_ok and kf_ok and sp_ok:
                            ready = True
                            break
                    time.sleep(2.0)

                if not ready:
                    self._log(
                        "system",
                        "[WARN] Timed out waiting for healthchecks; starting workers anyway.\n",
                    )
                for key, _label in WORKERS:
                    if not self._workers[key].is_running():
                        self._start_worker(key)
                self._log("system", "[INFO] Start All complete.\n")
            finally:
                self._ui_queue.put(("start_all_done", None))

        threading.Thread(target=_task, daemon=True).start()

    def _on_stop_all(self) -> None:
        self._log("system", "[INFO] Stopping all workers and Docker containers...\n")

        def _task() -> None:
            for worker in self._workers.values():
                worker.stop()
            self._run_logged_command(
                ["docker", "compose", "--profile", "streaming", "--profile", "warehouse", "stop"]
            )
            self._trigger_status_poll()
            self._log("system", "[INFO] All services stopped (volumes preserved).\n")

        threading.Thread(target=_task, daemon=True).start()

    def _on_run_dbt(self) -> None:
        if self._dbt_busy:
            return
        dbt_exe = locate_dbt_executable()
        if dbt_exe is None:
            messagebox.showerror(
                "dbt not found",
                "Could not locate `dbt` executable in the active environment or PATH.",
            )
            return
        self._dbt_busy = True
        self.dbt_btn.configure(state="disabled")
        self.notebook.select(1)  # Show System / dbt tab

        def _task() -> None:
            try:
                rc = self._run_logged_command([dbt_exe, "build", "--profiles-dir", "."], cwd=DBT_DIR)
                if rc == 0:
                    self._log("system", "[INFO] dbt build succeeded.\n")
                else:
                    self._log("system", f"[ERROR] dbt build failed (code {rc}).\n")
            finally:
                self._ui_queue.put(("dbt_done", None))

        threading.Thread(target=_task, daemon=True).start()

    def _on_clear_log(self) -> None:
        idx = self.notebook.index("current")
        if idx == 0:
            return  # Live Data tab
        key = LOG_TABS[idx - 1][0]
        widget = self._log_widgets[key]
        widget.configure(state="normal")
        widget.delete("1.0", "end")
        widget.configure(state="disabled")
        self._log_line_counts[key] = 0

    def _any_docker_running(self) -> bool:
        for _key, _label, container, _profile in DOCKER_SERVICES:
            state = self._docker_states.get(container, ("stopped", ""))[0]
            if state in ("healthy", "running", "starting"):
                return True
        return False

    def _on_close(self) -> None:
        if self._closing:
            return
        stop_docker = False
        if self._any_docker_running():
            choice = messagebox.askyesnocancel(
                "Close Control Panel",
                "Docker containers are still running.\n\n"
                "Yes: Stop workers AND Docker containers (data preserved)\n"
                "No: Stop workers only, keep Docker running\n"
                "Cancel: Stay open",
            )
            if choice is None:
                return
            stop_docker = bool(choice)

        self._closing = True
        self.root.title("Crypto Pipeline Control Panel — Stopping...")
        self.start_all_btn.configure(state="disabled")
        self.stop_all_btn.configure(state="disabled")

        def _cleanup() -> None:
            for worker in self._workers.values():
                worker.stop()
            if stop_docker:
                subprocess.run(
                    [
                        "docker",
                        "compose",
                        "--profile",
                        "streaming",
                        "--profile",
                        "warehouse",
                        "stop",
                    ],
                    cwd=str(PROJECT_ROOT),
                    capture_output=True,
                    timeout=30,
                    creationflags=subprocess_creationflags(),
                    check=False,
                )
            self._ui_queue.put(("destroy", None))

        threading.Thread(target=_cleanup, daemon=True).start()


def main() -> None:
    """Launch the tkinter Control Panel application."""
    root = tk.Tk()
    ControlPanelApp(root)
    root.mainloop()


if __name__ == "__main__":
    main()
