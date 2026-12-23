"""Event-driven PostgreSQL `LISTEN nautilus_plan_locked` listener (`D6.4` reactive wakeup, zero blind polling)."""

from __future__ import annotations

import json
import logging
import os
import re
import select
import threading
from collections.abc import Callable
from collections.abc import Mapping
from datetime import date
from typing import Any

import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.quant.contracts.carry_over_policy import filter_effective_rollover_vetoes
from nautilus_trader.quant.contracts.carry_over_policy import ingest_carry_over_decisions
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.repository import PlanContractRepository
from nautilus_trader.quant.nodes.daily_plan_reconciler import DailyPlanReconciler
from nautilus_trader.quant.nodes.live_node_types import PLAN_LOCKED_NOTIFY_CHANNEL
from nautilus_trader.quant.nodes.live_node_types import DailyPlanRolloverReport
from nautilus_trader.quant.nodes.live_node_types import InitialPlanSeedMode
from nautilus_trader.quant.nodes.live_node_types import PlanRolloverListenerConfig
from nautilus_trader.quant.nodes.live_node_types import ReconcileOptions


logger = logging.getLogger(__name__)
_CHANNEL_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LATEST_PLAN_META_SQL = (
    "SELECT plan_id, trading_date, locked_at FROM trading_plans "
    "WHERE (market = %s OR (%s IN ('US', 'US_EQUITY') AND market IN ('US', 'US_EQUITY'))) "
    "AND status = 'LOCKED' ORDER BY trading_date DESC, locked_at DESC NULLS LAST LIMIT 1"
)
_LATEST_LOCKED_DATE_SQL = (
    "SELECT trading_date FROM trading_plans WHERE market = %s AND status = 'LOCKED' "
    "ORDER BY trading_date DESC, locked_at DESC NULLS LAST LIMIT 1"
)


def _parse_iso_date(raw: Any) -> date | None:
    if isinstance(raw, date):
        return raw
    if raw is None:
        return None
    return date.fromisoformat(str(raw).strip()[:10])


def _extract_row_field(row: Any, idx: int, key: str) -> Any:
    return row[idx] if isinstance(row, tuple) else row.get(key)


def _parse_latest_plan_row(row: Any) -> tuple[str, date | None, str | None]:
    raw_pid = _extract_row_field(row, 0, "plan_id")
    raw_dt = _extract_row_field(row, 1, "trading_date")
    raw_locked = _extract_row_field(row, 2, "locked_at")
    return str(raw_pid or ""), _parse_iso_date(raw_dt), (str(raw_locked) if raw_locked is not None else None)


def _parse_date_from_payload(payload: str) -> date | None:
    text = str(payload or "").strip()
    if not text:
        return None
    if text.startswith("{"):
        try:
            obj = json.loads(text)
            if isinstance(obj, Mapping) and (raw_dt := obj.get("trading_date") or obj.get("plan_date")):
                return date.fromisoformat(str(raw_dt).strip()[:10])
        except Exception as exc:
            logger.debug("Ignored non-date JSON payload in rollover notification: %s", exc)
    try:
        return date.fromisoformat(text[:10])
    except Exception as exc:
        logger.debug("Ignored non-ISO rollover notification payload %r: %s", text[:32], exc)
        return None


class DailyPlanRolloverListener:
    """Event-driven PostgreSQL `LISTEN nautilus_plan_locked` rollover wakeup coordinator (`D6.4` compliant)."""

    def __init__(
        self,
        reconciler: DailyPlanReconciler,
        *,
        config: PlanRolloverListenerConfig | None = None,
        repository: PlanContractRepository | None = None,
        on_rollover_callback: Callable[[DailyPlanRolloverReport], None] | None = None,
    ) -> None:
        cfg = config or PlanRolloverListenerConfig()
        self._dsn = resolve_database_dsn(cfg.dsn)
        self._reconciler = reconciler
        self._market = str(cfg.market or "US_EQUITY").strip().upper()
        self._repository = repository or PlanContractRepository(dsn=self._dsn)
        channel = str(cfg.channel or PLAN_LOCKED_NOTIFY_CHANNEL).strip()
        if not _CHANNEL_RE.fullmatch(channel):
            raise ValueError(f"Invalid PostgreSQL NOTIFY channel name: {channel!r}")
        self._channel = channel
        self._connect_timeout_secs = max(1, int(cfg.connect_timeout_secs))
        self._on_rollover_callback = on_rollover_callback
        self._conn: Any | None = None
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._wake_r, self._wake_w = os.pipe()
        os.set_blocking(self._wake_r, False)
        os.set_blocking(self._wake_w, False)
        self._pipe_closed = False
        self._connected_once = False
        self._pending_missed_plan_date: date | None = None
        self._initial_plan_seed_mode = cfg.initial_plan_seed_mode
        self._explicit_initial_plan_id = cfg.initial_plan_id
        self._last_processed_plan_id, self._last_processed_locked_at = self._infer_initial_plan_metadata()

    def _infer_initial_plan_metadata(self) -> tuple[str | None, str | None]:
        if self._initial_plan_seed_mode is InitialPlanSeedMode.EXPLICIT:
            return self._explicit_initial_plan_id, None
        plan_id: str | None = None
        locked_at: str | None = None
        items_map = self._reconciler.plan_items_by_symbol
        if items_map:
            first_item = next(iter(items_map.values()), None)
            if (pid := getattr(first_item, "plan_id", None)) is not None:
                plan_id = str(pid)
        rec_td = self._reconciler.trading_date
        load_meta = getattr(self._repository, "load_locked_plan_metadata", None)
        if rec_td is not None and callable(load_meta):
            try:
                meta = load_meta(trading_date=rec_td, market=self._market)
                if meta is not None:
                    plan_id = str(meta[0]) if meta[0] else plan_id
                    locked_at = str(meta[1]) if meta[1] is not None else None
            except Exception as exc:
                logger.debug("Initial plan metadata lookup skipped: %s", exc)
        return plan_id, locked_at

    @property
    def reconciler(self) -> DailyPlanReconciler:
        return self._reconciler

    def _is_missed_plan_update(self, r_pid: str, r_date: date, r_locked_str: str | None) -> bool:
        cur_rec_date = self._reconciler.trading_date
        if cur_rec_date is None or r_date > cur_rec_date:
            return True
        if r_date < cur_rec_date:
            return False
        if r_pid and r_pid != self._last_processed_plan_id:
            return True
        return bool(
            self._connected_once
            and self._last_processed_locked_at is not None
            and r_locked_str != self._last_processed_locked_at
        )

    def _check_missed_plan_on_connect(self, cur: Any) -> None:
        latest_row: Any = None
        try:
            cur.execute(_LATEST_PLAN_META_SQL, (self._market, self._market))
            latest_row = cur.fetchone()
        except Exception as check_exc:
            logger.debug("Rollover listener missed-plan check skipped: %s", check_exc)
        if not latest_row:
            return
        r_pid, r_date, r_locked_str = _parse_latest_plan_row(latest_row)
        if r_date is None:
            return
        if self._is_missed_plan_update(r_pid, r_date, r_locked_str):
            self._pending_missed_plan_date = r_date
            return
        if not self._connected_once:
            if r_pid:
                self._last_processed_plan_id = r_pid
            if r_locked_str is not None:
                self._last_processed_locked_at = r_locked_str

    def _ensure_listen_conn(self) -> Any:
        if self._conn is not None and getattr(self._conn, "closed", 1) == 0:
            return self._conn
        conn = psycopg2.connect(self._dsn, connect_timeout=self._connect_timeout_secs)
        conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
        with conn.cursor() as cur:
            cur.execute(f"LISTEN {self._channel};")
            self._check_missed_plan_on_connect(cur)
        self._connected_once = True
        self._conn = conn
        return self._conn

    def _query_latest_locked_date(self) -> date | None:
        conn = self._ensure_listen_conn()
        with conn.cursor() as cur:
            cur.execute(_LATEST_LOCKED_DATE_SQL, (self._market,))
            row = cur.fetchone()
            if row and (parsed := _parse_iso_date(_extract_row_field(row, 0, "trading_date"))) is not None:
                return parsed
        return self._reconciler.trading_date

    def _resolve_notified_trading_date(self, payload: str) -> date | None:
        parsed = _parse_date_from_payload(payload)
        return parsed if parsed is not None else self._query_latest_locked_date()

    def _extract_vetoed_symbols_for_rollover(self, payload: str, target_date: date) -> list[str]:
        decisions_by_symbol: dict[str, str] = {}
        raw_vetoes: set[str] = set()
        text = str(payload or "").strip()
        if text.startswith("{"):
            try:
                parsed = json.loads(text)
                if isinstance(parsed, Mapping):
                    ingest_carry_over_decisions(parsed, decisions_by_symbol, raw_vetoes)
            except Exception as exc:
                logger.debug("Ignored invalid veto JSON payload during rollover: %s", exc)
        if hasattr(self._repository, "load_latest_plan_lock_event_payload"):
            try:
                db_payload = self._repository.load_latest_plan_lock_event_payload(trading_date=target_date, market=self._market)
                if isinstance(db_payload, Mapping):
                    ingest_carry_over_decisions(db_payload, decisions_by_symbol, raw_vetoes)
            except Exception as exc:
                logger.error("Failed authoritative DB rollover veto payload load for %s: %s", target_date.isoformat(), exc)
                raise
        return filter_effective_rollover_vetoes(sorted(raw_vetoes), carry_over_decisions=decisions_by_symbol)

    def _refresh_processed_metadata(self, target_date: date, items: list[PlanItemContract]) -> None:
        if items:
            self._last_processed_plan_id = str(items[0].plan_id)
        load_meta = getattr(self._repository, "load_locked_plan_metadata", None)
        if not callable(load_meta):
            return
        try:
            meta = load_meta(trading_date=target_date, market=self._market)
            if meta is not None:
                if meta[0]:
                    self._last_processed_plan_id = str(meta[0])
                if meta[1] is not None:
                    self._last_processed_locked_at = str(meta[1])
        except Exception as exc:
            logger.debug("Post-rollover metadata refresh skipped for %s: %s", target_date.isoformat(), exc)

    def _process_rollover_for_date(self, target_date: date, raw_payload: str = "") -> DailyPlanRolloverReport:
        items = self._repository.load_locked_plan_items(trading_date=target_date, market=self._market)
        vetoed_symbols = self._extract_vetoed_symbols_for_rollover(raw_payload, target_date)
        pre_resolved = self._reconciler.resolve_instruments(items, trading_date=target_date) if items else None
        opts = ReconcileOptions(
            vetoed_symbols=tuple(vetoed_symbols),
            pre_resolved_instruments=pre_resolved or None,
        )
        report = self._reconciler.reconcile(trading_date=target_date, new_plan_items=items, options=opts)
        self._refresh_processed_metadata(target_date, items)
        if self._on_rollover_callback is not None:
            self._on_rollover_callback(report)
        return report

    def _drain_wake_pipe(self) -> None:
        try:
            os.read(self._wake_r, 4096)
        except (BlockingIOError, OSError) as exc:
            logger.debug("Wake pipe read completed cleanly: %s", exc)

    def poll_once(self, timeout_secs: float = 0.0) -> DailyPlanRolloverReport | None:
        """Await a single `NOTIFY` wakeup via `select.select` and execute rollover reconciliation."""
        if self._stop_event.is_set():
            return None
        conn = self._ensure_listen_conn()
        if self._pending_missed_plan_date is not None:
            missed_date, self._pending_missed_plan_date = self._pending_missed_plan_date, None
            return self._process_rollover_for_date(missed_date, raw_payload="")
        watch_fds: list[Any] = [conn]
        if not self._pipe_closed and self._wake_r >= 0:
            watch_fds.append(self._wake_r)
        ready, _, _ = select.select(watch_fds, [], [], max(0.0, float(timeout_secs)))
        if not self._pipe_closed and self._wake_r in ready:
            self._drain_wake_pipe()
            return None
        if conn not in ready:
            return None
        conn.poll()
        if not conn.notifies:
            return None
        last_notify = conn.notifies[-1]
        conn.notifies.clear()
        raw_payload = getattr(last_notify, "payload", "")
        target_date = self._resolve_notified_trading_date(raw_payload)
        return self._process_rollover_for_date(target_date, raw_payload=raw_payload) if target_date is not None else None

    def start_background_listener(self, select_timeout_secs: float = 5.0) -> threading.Thread:
        """Start a daemon thread blocked on `select.select` for `LISTEN nautilus_plan_locked`."""
        self._reconciler.sync_owner_thread_state()
        if self._thread is not None and self._thread.is_alive():
            return self._thread
        self._stop_event.clear()

        def _loop() -> None:
            while not self._stop_event.is_set():
                try:
                    self.poll_once(timeout_secs=select_timeout_secs)
                except Exception as exc:
                    if self._stop_event.is_set():
                        break
                    logger.warning("DailyPlanRolloverListener encountered error on %s: %s", self._channel, exc)
                    self._close_conn()
                    self._stop_event.wait(timeout=1.0)

        self._thread = threading.Thread(target=_loop, name="nautilus-daily-plan-rollover-listener", daemon=True)
        self._thread.start()
        return self._thread

    def _close_conn(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                conn.close()
            except Exception as exc:
                logger.debug("Ignored error closing rollover listener connection: %s", exc)

    def _close_wake_pipe(self) -> None:
        if self._pipe_closed:
            return
        self._pipe_closed = True
        for fd_attr in ("_wake_r", "_wake_w"):
            fd_val = getattr(self, fd_attr, -1)
            setattr(self, fd_attr, -1)
            if isinstance(fd_val, int) and fd_val >= 0:
                try:
                    os.close(fd_val)
                except OSError as exc:
                    logger.debug("Ignored error closing wake pipe fd %s: %s", fd_attr, exc)

    def stop(self) -> None:
        """Signal shutdown, wake `select.select`, join listener thread, and sync owner state."""
        self._stop_event.set()
        if not self._pipe_closed and self._wake_w >= 0:
            try:
                os.write(self._wake_w, b"\x01")
            except (BlockingIOError, OSError) as exc:
                logger.debug("Wake pipe write skipped during stop: %s", exc)
        if self._thread is not None and self._thread.is_alive() and threading.current_thread() is not self._thread:
            self._thread.join(timeout=35.0)
        self._close_conn()
        self._close_wake_pipe()
        self._reconciler.sync_owner_thread_state()

    def __del__(self) -> None:
        try:
            self._close_wake_pipe()
        except Exception as exc:
            logger.debug("Ignored wake pipe cleanup error in __del__: %s", exc)


__all__ = ["DailyPlanRolloverListener"]
