"""Strictly exit-only intraday catalyst & macro-calendar defense for `LiveNode`.

Implements Phase 3 intraday defense inside `nautilus_trader.quant.nodes`:
- **Strict Safety Invariant**: EXIT-ONLY & ENTRY-FREEZE ONLY. Never submits entry
  orders, never widens stops, never increases size, never mutates `risk_envelope`,
  and never blocks `EXIT` orders.
- **Collaborator 1 (`MacroCalendarWindowScheduler`)**: Queries canonical `:8012`
  `calendar-service` (`GET /v1/calendar/events?category=MACRO&start=...&end=...`),
  filters `category == "MACRO"` and `importance == "HIGH"`, and schedules exact
  wall-clock `threading.Timer` anchors around `event_ts_utc` (Unix seconds) using
  ref-counted `FreezeReasonCoordinator` so overlapping macro windows or unrelated
  external freezes are never prematurely cleared. Fails closed on `:8012` errors
  by latching `ENTRY_FREEZE` (`MACRO_CALENDAR_UNAVAILABLE`) + `CRITICAL`
  `alert_outbox` (`INTRADAY_MACRO_CALENDAR_UNAVAILABLE`).
- **Collaborator 2 (`IntradayCatalystDefenseConsumer`)**: Event-driven Kafka
  consumer on `KAFKA_NEWS_TOPIC` (`news.benzinga.realtime`) checking whether any
  severe thesis-invalidating catalyst (`OFFERING_DILUTION`, `REGULATORY_LEGAL`
  with severe halt/FDA/SEC-investigation/fraud keywords, or configurable
  severity escalation) hits a **currently held** position. Immediately calls
  `strategy.trigger_thesis_invalidated_exit(execute_immediately=True, ...)` +
  writes `CRITICAL` `alert_outbox` (`INTRADAY_CATALYST_EXIT_TRIGGERED`). Takes
  zero action on unheld/flat symbols or routine news (`ANALYST_RATING`), and
  fails closed on fatal Kafka errors (`INTRADAY_NEWS_CONSUMER_DEGRADED`).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import logging
import os
import re
import threading
import time
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Set, Tuple
import urllib.parse
import urllib.request
import uuid

import psycopg2

logger = logging.getLogger(__name__)

DEFAULT_KAFKA_NEWS_TOPIC: str = "news.benzinga.realtime"
DEFAULT_KAFKA_GROUP_ID: str = "nautilus-intraday-catalyst-defense"
DEFAULT_KAFKA_AUTO_OFFSET_RESET: str = "latest"
DEFAULT_KAFKA_CONSUMER_TIMEOUT_MS: int = 1000
DEFAULT_KAFKA_RECONNECT_INITIAL_BACKOFF_SECS: float = 1.0
DEFAULT_KAFKA_RECONNECT_MAX_BACKOFF_SECS: float = 30.0
DEFAULT_KAFKA_MAX_FAILURES_BEFORE_FREEZE: int = 1
DEFAULT_STARTUP_SETTLE_TIMEOUT_SECS: float = 0.25
DEFAULT_MAX_KAFKA_PAYLOAD_BYTES: int = 1_048_576
DEFAULT_HEALTH_CHECK_INTERVAL_SECS: float = 15.0
DEFAULT_NEWS_FEEDER_HEALTH_TIMEOUT_SECS: float = 2.0

DEFAULT_CALENDAR_SERVICE_URL: str = "http://127.0.0.1:8012"
DEFAULT_CALENDAR_TIMEOUT_SECS: float = 5.0
DEFAULT_PRE_RELEASE_FREEZE_SECS: int = 900
DEFAULT_POST_RELEASE_UNFREEZE_SECS: int = 900
DEFAULT_MACRO_CATEGORY: str = "MACRO"
DEFAULT_MACRO_IMPORTANCE_LEVELS: Tuple[str, ...] = ("HIGH",)

DEFAULT_UNCONDITIONAL_SEVERE_FLAGS: Tuple[str, ...] = ("OFFERING_DILUTION",)
DEFAULT_CONDITIONAL_SEVERE_FLAGS: Tuple[str, ...] = ("REGULATORY_LEGAL",)
DEFAULT_EXPLICIT_SEVERE_FLAGS: Tuple[str, ...] = (
    "TRADING_HALT",
    "BANKRUPTCY",
    "FRAUD_INVESTIGATION",
    "DELISTING",
    "FDA_REJECTION",
)
DEFAULT_REGULATORY_SEVERE_KEYWORDS: Tuple[str, ...] = (
    "halt",
    "halted",
    "trading halt",
    "fda",
    "sec investigation",
    "sec probe",
    "fraud",
    "subpoena",
    "indictment",
    "doj",
    "criminal",
    "delist",
    "delisting",
    "bankruptcy",
    "chapter 11",
)
DEFAULT_EXPLICIT_SEVERITY_LEVELS: Tuple[str, ...] = (
    "CRITICAL",
    "SEVERE",
    "HIGH_RISK",
    "EMERGENCY",
)

REASON_MACRO_CALENDAR_UNAVAILABLE: str = "MACRO_CALENDAR_UNAVAILABLE"
REASON_MACRO_PRE_RELEASE_PREFIX: str = "MACRO_EVENT_PRE_RELEASE:"
REASON_NEWS_CONSUMER_DEGRADED: str = "INTRADAY_NEWS_CONSUMER_DEGRADED"
REASON_NEWS_FEEDER_UNAVAILABLE: str = "NEWS_FEEDER_UNAVAILABLE"

ALERT_EVENT_MACRO_CALENDAR_UNAVAILABLE: str = "INTRADAY_MACRO_CALENDAR_UNAVAILABLE"
ALERT_EVENT_CATALYST_EXIT_TRIGGERED: str = "INTRADAY_CATALYST_EXIT_TRIGGERED"
ALERT_EVENT_NEWS_CONSUMER_DEGRADED: str = "INTRADAY_NEWS_CONSUMER_DEGRADED"
ALERT_EVENT_NEWS_FEEDER_UNAVAILABLE: str = "INTRADAY_NEWS_FEEDER_UNAVAILABLE"

SOURCE_INTRADAY_DEFENSE: str = "nautilus:intraday_catalyst_defense"
SOURCE_MACRO_CALENDAR: str = "nautilus:intraday_macro_calendar"


def _parse_bool_env(raw: Optional[str], default: bool) -> bool:
    if raw is None or str(raw).strip() == "":
        return bool(default)
    val = str(raw).strip().lower()
    if val in ("1", "true", "yes", "on"):
        return True
    if val in ("0", "false", "no", "off"):
        return False
    raise ValueError(f"Invalid boolean configuration value: {raw!r}")


def _parse_csv_upper(raw: Optional[str], default: Tuple[str, ...]) -> Tuple[str, ...]:
    if raw is None or str(raw).strip() == "":
        return tuple(default)
    items = [part.strip().upper() for part in str(raw).split(",") if part.strip()]
    return tuple(dict.fromkeys(items))


def _parse_csv_lower(raw: Optional[str], default: Tuple[str, ...]) -> Tuple[str, ...]:
    if raw is None or str(raw).strip() == "":
        return tuple(default)
    items = [part.strip().lower() for part in str(raw).split(",") if part.strip()]
    return tuple(dict.fromkeys(items))


def _coerce_trading_date(raw: date | str) -> date:
    if isinstance(raw, datetime):
        return raw.date()
    if isinstance(raw, date):
        return raw
    text = str(raw or "").strip()
    if not text:
        raise ValueError("trading_date must be non-empty")
    return date.fromisoformat(text[:10])


def _is_loopback_url(url: str) -> bool:
    parsed = urllib.parse.urlparse(url)
    host = (parsed.hostname or "").strip().lower()
    return host in ("127.0.0.1", "localhost", "::1")


def _default_calendar_http_get(url: str, timeout_secs: float) -> Any:
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    opener = (
        urllib.request.build_opener(urllib.request.ProxyHandler({}))
        if _is_loopback_url(url)
        else urllib.request.build_opener()
    )
    with opener.open(req, timeout=max(0.1, float(timeout_secs))) as resp:
        status = getattr(resp, "status", None)
        if status is None and callable(getattr(resp, "getcode", None)):
            status = resp.getcode()
        if status is not None and int(status) != 200:
            raise RuntimeError(f"calendar-service returned HTTP {status} for {url}")
        raw_bytes = resp.read()
        return json.loads(raw_bytes.decode("utf-8"))


def emit_intraday_critical_alert(
    dsn: Optional[str],
    *,
    event_type: str,
    title: str,
    body: str,
    payload: Mapping[str, Any],
    dedup_key: str,
    source: str = SOURCE_INTRADAY_DEFENSE,
) -> bool:
    """Persists a `CRITICAL` alert row into PostgreSQL `alert_outbox` (best-effort on DB errors)."""
    dsn_str = str(dsn or "").strip()
    if not dsn_str.startswith(("postgresql://", "postgres://")):
        return False
    try:
        conn = psycopg2.connect(dsn_str, connect_timeout=2)
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT to_regclass('public.alert_outbox')")
                    row = cur.fetchone()
                    if not row or row[0] is None:
                        return False
                    cur.execute(
                        """
                        INSERT INTO alert_outbox (
                            event_type, severity, source, title, body, payload, dedup_key, status
                        ) VALUES (
                            %s, 'CRITICAL', %s, %s, %s, %s::jsonb, %s, 'PENDING'
                        )
                        """,
                        (
                            str(event_type)[:48],
                            str(source or SOURCE_INTRADAY_DEFENSE)[:64],
                            str(title)[:256],
                            str(body),
                            json.dumps(dict(payload), default=str),
                            str(dedup_key)[:256],
                        ),
                    )
            return True
        finally:
            conn.close()
    except Exception as exc:
        logger.error("Failed persisting %s CRITICAL alert to alert_outbox: %s", event_type, str(exc))
        return False


@dataclass(frozen=True)
class IntradayDefenseConfig:
    """Environment-parameterized configuration for intraday macro & catalyst defense (`R9`)."""

    enabled: bool = True
    kafka_brokers: Tuple[str, ...] = ()
    kafka_topic: str = DEFAULT_KAFKA_NEWS_TOPIC
    kafka_group_id: str = DEFAULT_KAFKA_GROUP_ID
    kafka_auto_offset_reset: str = DEFAULT_KAFKA_AUTO_OFFSET_RESET
    kafka_consumer_timeout_ms: int = DEFAULT_KAFKA_CONSUMER_TIMEOUT_MS
    kafka_reconnect_initial_backoff_secs: float = DEFAULT_KAFKA_RECONNECT_INITIAL_BACKOFF_SECS
    kafka_reconnect_max_backoff_secs: float = DEFAULT_KAFKA_RECONNECT_MAX_BACKOFF_SECS
    kafka_max_consecutive_failures_before_freeze: int = DEFAULT_KAFKA_MAX_FAILURES_BEFORE_FREEZE
    startup_settle_timeout_secs: float = DEFAULT_STARTUP_SETTLE_TIMEOUT_SECS
    max_kafka_payload_bytes: int = DEFAULT_MAX_KAFKA_PAYLOAD_BYTES
    kafka_health_check_interval_secs: float = DEFAULT_HEALTH_CHECK_INTERVAL_SECS
    news_feeder_health_url: str = ""
    news_feeder_health_timeout_secs: float = DEFAULT_NEWS_FEEDER_HEALTH_TIMEOUT_SECS
    news_feeder_health_check_interval_secs: float = DEFAULT_HEALTH_CHECK_INTERVAL_SECS

    calendar_service_url: str = DEFAULT_CALENDAR_SERVICE_URL
    calendar_timeout_secs: float = DEFAULT_CALENDAR_TIMEOUT_SECS
    calendar_market: str = "US_EQUITY"
    pre_release_freeze_secs: int = DEFAULT_PRE_RELEASE_FREEZE_SECS
    post_release_unfreeze_secs: int = DEFAULT_POST_RELEASE_UNFREEZE_SECS
    macro_category: str = DEFAULT_MACRO_CATEGORY
    macro_importance_levels: Tuple[str, ...] = DEFAULT_MACRO_IMPORTANCE_LEVELS

    unconditional_severe_catalyst_flags: Tuple[str, ...] = DEFAULT_UNCONDITIONAL_SEVERE_FLAGS
    conditional_severe_catalyst_flags: Tuple[str, ...] = DEFAULT_CONDITIONAL_SEVERE_FLAGS
    explicit_severe_catalyst_flags: Tuple[str, ...] = DEFAULT_EXPLICIT_SEVERE_FLAGS
    regulatory_severe_keywords: Tuple[str, ...] = DEFAULT_REGULATORY_SEVERE_KEYWORDS
    explicit_severity_levels: Tuple[str, ...] = DEFAULT_EXPLICIT_SEVERITY_LEVELS

    def __post_init__(self) -> None:
        self.validate()

    def validate(self) -> None:
        if int(self.kafka_consumer_timeout_ms) <= 0:
            raise ValueError("kafka_consumer_timeout_ms must be > 0")
        if float(self.kafka_reconnect_initial_backoff_secs) <= 0.0:
            raise ValueError("kafka_reconnect_initial_backoff_secs must be > 0")
        if float(self.kafka_reconnect_max_backoff_secs) < float(
            self.kafka_reconnect_initial_backoff_secs
        ):
            raise ValueError(
                "kafka_reconnect_max_backoff_secs must be >= kafka_reconnect_initial_backoff_secs"
            )
        if int(self.kafka_max_consecutive_failures_before_freeze) < 1:
            raise ValueError("kafka_max_consecutive_failures_before_freeze must be >= 1")
        if int(self.max_kafka_payload_bytes) < 1024:
            raise ValueError("max_kafka_payload_bytes must be >= 1024")
        if float(self.kafka_health_check_interval_secs) <= 0.0:
            raise ValueError("kafka_health_check_interval_secs must be > 0")
        if float(self.news_feeder_health_timeout_secs) <= 0.0:
            raise ValueError("news_feeder_health_timeout_secs must be > 0")
        if float(self.news_feeder_health_check_interval_secs) <= 0.0:
            raise ValueError("news_feeder_health_check_interval_secs must be > 0")
        if float(self.calendar_timeout_secs) <= 0.0:
            raise ValueError("calendar_timeout_secs must be > 0")
        if int(self.pre_release_freeze_secs) < 0:
            raise ValueError("pre_release_freeze_secs must be >= 0")
        if int(self.post_release_unfreeze_secs) < 0:
            raise ValueError("post_release_unfreeze_secs must be >= 0")
        if not str(self.kafka_topic or "").strip():
            raise ValueError("kafka_topic must be non-empty")

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "IntradayDefenseConfig":
        src = env if env is not None else os.environ
        raw_brokers = str(src.get("KAFKA_BROKERS") or "").strip()
        brokers = tuple(b.strip() for b in raw_brokers.split(",") if b.strip())

        if "CALENDAR_SERVICE_URL" in src:
            raw_cal_url = str(src.get("CALENDAR_SERVICE_URL") or "").strip()
        elif "DATAINFRA_CALENDAR_SERVICE_URL" in src:
            raw_cal_url = str(src.get("DATAINFRA_CALENDAR_SERVICE_URL") or "").strip()
        else:
            raw_cal_url = DEFAULT_CALENDAR_SERVICE_URL

        return cls(
            enabled=_parse_bool_env(src.get("INTRADAY_DEFENSE_ENABLED"), True),
            kafka_brokers=brokers,
            kafka_topic=(
                str(src.get("KAFKA_NEWS_TOPIC") or DEFAULT_KAFKA_NEWS_TOPIC).strip()
                or DEFAULT_KAFKA_NEWS_TOPIC
            ),
            kafka_group_id=(
                str(src.get("INTRADAY_NEWS_KAFKA_GROUP_ID") or DEFAULT_KAFKA_GROUP_ID).strip()
                or DEFAULT_KAFKA_GROUP_ID
            ),
            kafka_auto_offset_reset=(
                str(
                    src.get("INTRADAY_NEWS_KAFKA_AUTO_OFFSET_RESET")
                    or DEFAULT_KAFKA_AUTO_OFFSET_RESET
                ).strip()
                or DEFAULT_KAFKA_AUTO_OFFSET_RESET
            ),
            kafka_consumer_timeout_ms=int(
                src.get("INTRADAY_NEWS_KAFKA_TIMEOUT_MS") or DEFAULT_KAFKA_CONSUMER_TIMEOUT_MS
            ),
            kafka_reconnect_initial_backoff_secs=float(
                src.get("INTRADAY_NEWS_RECONNECT_INITIAL_BACKOFF_SECS")
                or DEFAULT_KAFKA_RECONNECT_INITIAL_BACKOFF_SECS
            ),
            kafka_reconnect_max_backoff_secs=float(
                src.get("INTRADAY_NEWS_RECONNECT_MAX_BACKOFF_SECS")
                or DEFAULT_KAFKA_RECONNECT_MAX_BACKOFF_SECS
            ),
            kafka_max_consecutive_failures_before_freeze=int(
                src.get("INTRADAY_NEWS_MAX_FAILURES_BEFORE_FREEZE")
                or DEFAULT_KAFKA_MAX_FAILURES_BEFORE_FREEZE
            ),
            startup_settle_timeout_secs=float(
                src.get("INTRADAY_DEFENSE_STARTUP_SETTLE_SECS")
                or DEFAULT_STARTUP_SETTLE_TIMEOUT_SECS
            ),
            max_kafka_payload_bytes=int(
                src.get("INTRADAY_NEWS_MAX_PAYLOAD_BYTES")
                or DEFAULT_MAX_KAFKA_PAYLOAD_BYTES
            ),
            kafka_health_check_interval_secs=float(
                src.get("INTRADAY_KAFKA_HEALTH_CHECK_INTERVAL_SECS")
                or DEFAULT_HEALTH_CHECK_INTERVAL_SECS
            ),
            news_feeder_health_url=str(src.get("NEWS_FEEDER_HEALTH_URL") or "").strip(),
            news_feeder_health_timeout_secs=float(
                src.get("NEWS_FEEDER_HEALTH_TIMEOUT_SECS")
                or DEFAULT_NEWS_FEEDER_HEALTH_TIMEOUT_SECS
            ),
            news_feeder_health_check_interval_secs=float(
                src.get("NEWS_FEEDER_HEALTH_CHECK_INTERVAL_SECS")
                or DEFAULT_HEALTH_CHECK_INTERVAL_SECS
            ),
            calendar_service_url=raw_cal_url,
            calendar_timeout_secs=float(
                src.get("INTRADAY_MACRO_CALENDAR_TIMEOUT_SECS") or DEFAULT_CALENDAR_TIMEOUT_SECS
            ),
            calendar_market=(
                str(src.get("TRADING_MARKET") or "US_EQUITY").strip().upper() or "US_EQUITY"
            ),
            pre_release_freeze_secs=int(
                src.get("INTRADAY_MACRO_PRE_RELEASE_FREEZE_SECS")
                if src.get("INTRADAY_MACRO_PRE_RELEASE_FREEZE_SECS") not in (None, "")
                else DEFAULT_PRE_RELEASE_FREEZE_SECS
            ),
            post_release_unfreeze_secs=int(
                src.get("INTRADAY_MACRO_POST_RELEASE_UNFREEZE_SECS")
                if src.get("INTRADAY_MACRO_POST_RELEASE_UNFREEZE_SECS") not in (None, "")
                else DEFAULT_POST_RELEASE_UNFREEZE_SECS
            ),
            macro_category=(
                str(src.get("INTRADAY_MACRO_CATEGORY") or DEFAULT_MACRO_CATEGORY).strip().upper()
                or DEFAULT_MACRO_CATEGORY
            ),
            macro_importance_levels=_parse_csv_upper(
                src.get("INTRADAY_MACRO_IMPORTANCE_LEVELS"),
                DEFAULT_MACRO_IMPORTANCE_LEVELS,
            ),
            unconditional_severe_catalyst_flags=_parse_csv_upper(
                src.get("INTRADAY_SEVERE_CATALYST_FLAGS"),
                DEFAULT_UNCONDITIONAL_SEVERE_FLAGS,
            ),
            conditional_severe_catalyst_flags=_parse_csv_upper(
                src.get("INTRADAY_CONDITIONAL_CATALYST_FLAGS"),
                DEFAULT_CONDITIONAL_SEVERE_FLAGS,
            ),
            explicit_severe_catalyst_flags=_parse_csv_upper(
                src.get("INTRADAY_EXPLICIT_SEVERE_FLAGS"),
                DEFAULT_EXPLICIT_SEVERE_FLAGS,
            ),
            regulatory_severe_keywords=_parse_csv_lower(
                src.get("INTRADAY_REGULATORY_SEVERE_KEYWORDS"),
                DEFAULT_REGULATORY_SEVERE_KEYWORDS,
            ),
            explicit_severity_levels=_parse_csv_upper(
                src.get("INTRADAY_EXPLICIT_SEVERE_LEVELS"),
                DEFAULT_EXPLICIT_SEVERITY_LEVELS,
            ),
        )


@dataclass(frozen=True)
class MacroCalendarEvent:
    """Validated macroeconomic event payload from canonical `:8012` `calendar-service`."""

    event_id: str
    event_date: str
    event_ts_utc: int
    market: str
    category: str
    event_code: str
    title: str
    importance: str
    release_session: str = ""

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "MacroCalendarEvent":
        if not isinstance(raw, Mapping):
            raise ValueError(f"Expected macro event mapping, got {type(raw).__name__}")
        raw_ts = raw.get("event_ts_utc")
        if isinstance(raw_ts, bool) or raw_ts is None:
            raise ValueError(f"Macro event missing valid integer event_ts_utc: {raw!r}")
        try:
            ts_val = int(raw_ts)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Invalid event_ts_utc {raw_ts!r}: {exc}") from exc
        if ts_val <= 0:
            raise ValueError(f"event_ts_utc must be positive Unix seconds, got {ts_val}")

        category = str(raw.get("category") or "").strip().upper()
        importance = str(raw.get("importance") or "").strip().upper()
        event_code = str(raw.get("event_code") or "").strip().upper()
        event_id = str(raw.get("event_id") or "").strip()
        event_date = str(raw.get("event_date") or "").strip()[:10]
        title = str(raw.get("title") or "").strip()
        if not category:
            raise ValueError(f"Macro event missing category: {raw!r}")
        if not importance:
            raise ValueError(f"Macro event missing importance: {raw!r}")
        if not (event_code or event_id):
            raise ValueError(f"Macro event missing event_code/event_id: {raw!r}")
        if event_date:
            date.fromisoformat(event_date)

        return cls(
            event_id=event_id or f"{event_date}:{event_code}:{ts_val}",
            event_date=event_date,
            event_ts_utc=ts_val,
            market=str(raw.get("market") or "US_EQUITY").strip().upper(),
            category=category,
            event_code=event_code or event_id.upper(),
            title=title or event_code or event_id,
            importance=importance,
            release_session=str(raw.get("release_session") or "").strip().upper(),
        )


class FreezeReasonCoordinator:
    """Thread-safe ref-counted coordinator for `ENTRY_FREEZE` reasons.

    Guarantees two invariants:
    1. Overlapping freeze reasons (e.g., FOMC + CPI macro windows, or macro window +
       Kafka degradation) never prematurely unfreeze while any reason remains active.
    2. Unrelated external freezes present on the backend before or added during a
       macro window are preserved when the macro window releases.
    """

    def __init__(
        self,
        set_entry_freeze_fn: Callable[..., None],
        *,
        backend_freeze_state_fn: Optional[Callable[[], Tuple[bool, str]]] = None,
    ) -> None:
        self._set_entry_freeze_fn = set_entry_freeze_fn
        self._backend_freeze_state_fn = backend_freeze_state_fn
        self._lock = threading.RLock()
        self._reason_counts: Dict[str, int] = {}
        self._preserved_external_reasons: Set[str] = set()
        self._last_written_reason: str = ""

    @staticmethod
    def _is_coordinator_managed_reason(reason: str) -> bool:
        norm = str(reason or "").strip()
        if not norm:
            return False
        parts = [p.strip() for p in norm.split("|") if p.strip()]
        if not parts:
            return False
        for part in parts:
            if not (
                part.startswith(REASON_MACRO_PRE_RELEASE_PREFIX)
                or part == REASON_MACRO_CALENDAR_UNAVAILABLE
                or part == REASON_NEWS_CONSUMER_DEGRADED
                or part == REASON_NEWS_FEEDER_UNAVAILABLE
            ):
                return False
        return True

    def _read_backend_state(self) -> Tuple[bool, str]:
        if self._backend_freeze_state_fn is None:
            return False, ""
        try:
            active, reason = self._backend_freeze_state_fn()
            return bool(active), str(reason or "").strip()
        except Exception:
            return False, ""

    def _snapshot_external_freeze_locked(self) -> Tuple[bool, bool]:
        """Inspects backend freeze state, extracting only non-coordinator external reasons.

        Returns `(backend_active, backend_had_managed_reasons)`.
        """
        active, reason = self._read_backend_state()
        if not active:
            self._preserved_external_reasons.clear()
            return False, False
        if not reason:
            if not self._reason_counts:
                self._preserved_external_reasons.add("EXTERNAL_ENTRY_FREEZE")
            return True, False

        parts = [p.strip() for p in reason.split("|") if p.strip()]
        saw_managed = False
        current_external: Set[str] = set()
        for part in parts:
            if self._is_coordinator_managed_reason(part):
                saw_managed = True
            else:
                current_external.add(part)
        self._preserved_external_reasons = current_external
        return True, saw_managed

    def _format_combined_reason_locked(self) -> str:
        all_reasons = sorted(self._reason_counts.keys()) + sorted(self._preserved_external_reasons)
        return " | ".join(r for r in all_reasons if r)

    def active_managed_reason(self) -> Optional[str]:
        """Returns ONLY active coordinator-managed freeze reasons (never preserved external reasons)."""
        with self._lock:
            if not self._reason_counts:
                return None
            return " | ".join(sorted(self._reason_counts.keys())) or None

    def active_combined_reason(self) -> Optional[str]:
        """Returns active managed/preserved freeze reason if held, else `None`."""
        with self._lock:
            if not self._reason_counts and not self._preserved_external_reasons:
                return None
            return self._format_combined_reason_locked() or None

    def reconcile_backend_reasons(self, *, updated_by: str = SOURCE_INTRADAY_DEFENSE) -> None:
        """Clears stale coordinator-managed DB reasons on startup/recovery while preserving external freezes."""
        with self._lock:
            backend_active, saw_managed = self._snapshot_external_freeze_locked()
            if self._reason_counts or self._preserved_external_reasons:
                combined = self._format_combined_reason_locked()
                if combined and combined != self._last_written_reason:
                    self._last_written_reason = combined
                    self._invoke_backend_freeze(True, combined, updated_by)
                return
            if backend_active and saw_managed:
                self._last_written_reason = ""
                self._invoke_backend_freeze(
                    False,
                    "Cleared stale intraday defense freeze",
                    updated_by,
                )

    def _invoke_backend_freeze(self, active: bool, reason: str, updated_by: str) -> None:
        try:
            self._set_entry_freeze_fn(active, reason=reason, updated_by=updated_by)
        except TypeError:
            self._set_entry_freeze_fn(active, reason)

    def acquire(self, reason: str, *, updated_by: str = SOURCE_INTRADAY_DEFENSE) -> None:
        norm_reason = str(reason or "").strip()
        if not norm_reason:
            raise ValueError("Freeze reason must be non-empty")
        with self._lock:
            self._snapshot_external_freeze_locked()
            self._reason_counts[norm_reason] = self._reason_counts.get(norm_reason, 0) + 1
            combined = self._format_combined_reason_locked()
            self._last_written_reason = combined
            self._invoke_backend_freeze(True, combined, updated_by)

    def release(self, reason: str, *, updated_by: str = SOURCE_INTRADAY_DEFENSE) -> bool:
        """Releases one ref-count for `reason`. Returns True iff backend was unfrozen."""
        norm_reason = str(reason or "").strip()
        if not norm_reason:
            return False
        with self._lock:
            self._snapshot_external_freeze_locked()
            if norm_reason not in self._reason_counts:
                return False
            next_count = self._reason_counts[norm_reason] - 1
            if next_count > 0:
                self._reason_counts[norm_reason] = next_count
            else:
                self._reason_counts.pop(norm_reason, None)

            if self._reason_counts or self._preserved_external_reasons:
                combined = self._format_combined_reason_locked()
                self._last_written_reason = combined
                self._invoke_backend_freeze(True, combined, updated_by)
                return False

            # Check once more if backend carries an unrecorded external freeze before clearing.
            active, backend_reason = self._read_backend_state()
            if (
                active
                and backend_reason
                and backend_reason != self._last_written_reason
                and not self._is_coordinator_managed_reason(backend_reason)
            ):
                self._preserved_external_reasons.add(backend_reason)
                self._last_written_reason = backend_reason
                return False

            self._last_written_reason = ""
            self._invoke_backend_freeze(
                False,
                f"Cleared {norm_reason}",
                updated_by,
            )
            return True

    def active_reasons(self) -> Tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._reason_counts.keys()))

    def preserved_external_reasons(self) -> Tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._preserved_external_reasons))


class MacroCalendarWindowScheduler:
    """Schedules exact wall-clock `threading.Timer` freeze/unfreeze anchors from `:8012`."""

    def __init__(
        self,
        *,
        config: IntradayDefenseConfig,
        freeze_coordinator: FreezeReasonCoordinator,
        alert_emitter: Optional[Callable[..., Any]] = None,
        http_get: Optional[Callable[[str, float], Any]] = None,
        now_fn: Callable[[], float] = time.time,
        timer_factory: Optional[Callable[[float, Callable[[], None]], Any]] = None,
    ) -> None:
        self._config = config
        self._freeze_coordinator = freeze_coordinator
        self._alert_emitter = alert_emitter
        self._http_get = http_get or _default_calendar_http_get
        self._now_fn = now_fn
        self._timer_factory = timer_factory or (
            lambda delay, fn: self._build_daemon_timer(delay, fn)
        )
        self._lock = threading.RLock()
        self._timers: List[Any] = []
        self._active_event_reasons: Dict[str, str] = {}
        self._generation: int = 0
        self._stopped: bool = False
        self._macro_windows_loaded: bool = False
        self._unavailable_latched: bool = False
        self._scheduled_events: Tuple[MacroCalendarEvent, ...] = ()
        self._last_refresh_date: Optional[str] = None
        self._last_error: Optional[str] = None
        self._errors_count: int = 0

    @property
    def is_stopped(self) -> bool:
        with self._lock:
            return self._stopped

    def reset_for_start(self) -> None:
        with self._lock:
            self._stopped = False

    @staticmethod
    def _build_daemon_timer(delay_secs: float, callback: Callable[[], None]) -> threading.Timer:
        timer = threading.Timer(max(0.0, float(delay_secs)), callback)
        timer.daemon = True
        return timer

    @property
    def macro_windows_loaded(self) -> bool:
        with self._lock:
            return self._macro_windows_loaded

    @property
    def scheduled_events(self) -> Tuple[MacroCalendarEvent, ...]:
        with self._lock:
            return self._scheduled_events

    @property
    def errors_count(self) -> int:
        with self._lock:
            return self._errors_count

    @property
    def last_error(self) -> Optional[str]:
        with self._lock:
            return self._last_error

    def _cancel_timers_locked(self) -> None:
        for timer in self._timers:
            cancel_fn = getattr(timer, "cancel", None)
            if callable(cancel_fn):
                try:
                    cancel_fn()
                except Exception:
                    pass
        self._timers.clear()

    def _release_all_event_windows_locked(self) -> None:
        for event_id, reason in list(self._active_event_reasons.items()):
            self._freeze_coordinator.release(reason, updated_by=SOURCE_MACRO_CALENDAR)
            self._active_event_reasons.pop(event_id, None)

    def _activate_event_window(
        self,
        event_id: str,
        reason: str,
        expected_generation: Optional[int] = None,
    ) -> None:
        with self._lock:
            if self._stopped:
                return
            if expected_generation is not None and self._generation != expected_generation:
                return
            if event_id in self._active_event_reasons:
                return
            self._active_event_reasons[event_id] = reason
            self._freeze_coordinator.acquire(reason, updated_by=SOURCE_MACRO_CALENDAR)

    def _deactivate_event_window(
        self,
        event_id: str,
        expected_generation: Optional[int] = None,
    ) -> None:
        with self._lock:
            if self._stopped:
                return
            if expected_generation is not None and self._generation != expected_generation:
                return
            held_reason = self._active_event_reasons.pop(event_id, None)
            if held_reason is not None:
                self._freeze_coordinator.release(held_reason, updated_by=SOURCE_MACRO_CALENDAR)

    def _build_events_url(self, td: date) -> str:
        base_url = str(self._config.calendar_service_url or "").strip().rstrip("/")
        if not base_url:
            raise ValueError("CALENDAR_SERVICE_URL is empty")
        td_str = td.isoformat()
        query = urllib.parse.urlencode(
            {
                "category": self._config.macro_category,
                "start": td_str,
                "end": td_str,
                "market": self._config.calendar_market,
            }
        )
        return f"{base_url}/v1/calendar/events?{query}"

    def _fetch_and_parse_events(self, td: date) -> List[MacroCalendarEvent]:
        url = self._build_events_url(td)
        payload = self._http_get(url, float(self._config.calendar_timeout_secs))
        raw_events: Any
        if isinstance(payload, Mapping):
            if "error" in payload and "events" not in payload:
                raise RuntimeError(f"calendar-service returned error payload: {payload!r}")
            if "events" not in payload:
                raise ValueError(f"calendar-service payload missing 'events' key: {payload!r}")
            raw_events = payload.get("events")
        elif isinstance(payload, (list, tuple)):
            raw_events = payload
        else:
            raise ValueError(
                f"calendar-service returned invalid payload type: {type(payload).__name__}"
            )

        if not isinstance(raw_events, (list, tuple)):
            raise ValueError(
                f"calendar-service 'events' must be a sequence, got {type(raw_events).__name__}"
            )

        td_str = td.isoformat()
        parsed: List[MacroCalendarEvent] = []
        allowed_importances = set(self._config.macro_importance_levels)
        target_category = self._config.macro_category.upper()
        for raw_item in raw_events:
            ev = MacroCalendarEvent.from_dict(raw_item)
            if ev.category != target_category:
                continue
            if ev.importance not in allowed_importances:
                continue
            if ev.event_date and ev.event_date != td_str:
                continue
            parsed.append(ev)
        return parsed

    def _handle_calendar_unavailable(self, td: date, exc: Exception) -> None:
        with self._lock:
            self._cancel_timers_locked()
            self._macro_windows_loaded = False
            self._errors_count += 1
            self._last_error = str(exc)
            self._last_refresh_date = td.isoformat()
            if not self._unavailable_latched:
                self._unavailable_latched = True
                self._freeze_coordinator.acquire(
                    REASON_MACRO_CALENDAR_UNAVAILABLE,
                    updated_by=SOURCE_MACRO_CALENDAR,
                )
        logger.error(
            "MacroCalendarWindowScheduler failed closed for %s (%s): latching %s",
            td.isoformat(),
            str(exc),
            REASON_MACRO_CALENDAR_UNAVAILABLE,
        )
        if self._alert_emitter is not None:
            self._alert_emitter(
                event_type=ALERT_EVENT_MACRO_CALENDAR_UNAVAILABLE,
                title=f"Macro Calendar Unavailable ({td.isoformat()}) — ENTRY_FREEZE Latched",
                body=f"Failed fetching :8012 macro calendar events for {td.isoformat()}: {exc}",
                payload={
                    "trading_date": td.isoformat(),
                    "calendar_service_url": self._config.calendar_service_url,
                    "error": str(exc),
                    "freeze_reason": REASON_MACRO_CALENDAR_UNAVAILABLE,
                },
                dedup_key=f"{ALERT_EVENT_MACRO_CALENDAR_UNAVAILABLE}:{td.isoformat()}",
                source=SOURCE_MACRO_CALENDAR,
            )

    def refresh_for_date(self, trading_date: date | str) -> List[MacroCalendarEvent]:
        """Queries `:8012` once for `trading_date` and schedules exact wall-clock timers atomically."""
        td = _coerce_trading_date(trading_date)
        with self._lock:
            if self._stopped:
                return []
            start_gen = self._generation
        if not str(self._config.calendar_service_url or "").strip():
            exc = RuntimeError("CALENDAR_SERVICE_URL is unconfigured for MacroCalendarWindowScheduler")
            self._handle_calendar_unavailable(td, exc)
            return []

        try:
            events = self._fetch_and_parse_events(td)
        except Exception as exc:
            self._handle_calendar_unavailable(td, exc)
            return []

        now_ts = float(self._now_fn())
        pre_secs = float(self._config.pre_release_freeze_secs)
        post_secs = float(self._config.post_release_unfreeze_secs)

        with self._lock:
            if self._stopped or self._generation != start_gen:
                return []
            self._generation += 1
            gen = self._generation
            self._cancel_timers_locked()

            desired_active: Dict[str, str] = {}
            timers_to_schedule: List[Tuple[float, Callable[[], None]]] = []
            for ev in events:
                reason = f"{REASON_MACRO_PRE_RELEASE_PREFIX}{ev.event_code}"
                freeze_at = float(ev.event_ts_utc) - pre_secs
                unfreeze_at = float(ev.event_ts_utc) + post_secs
                if now_ts >= unfreeze_at:
                    continue
                if now_ts >= freeze_at:
                    desired_active[ev.event_id] = reason
                else:
                    freeze_delay = max(0.0, freeze_at - now_ts)
                    timers_to_schedule.append(
                        (
                            freeze_delay,
                            lambda eid=ev.event_id, r=reason, g=gen: self._activate_event_window(
                                eid, r, expected_generation=g
                            ),
                        )
                    )
                unfreeze_delay = max(0.0, unfreeze_at - now_ts)
                timers_to_schedule.append(
                    (
                        unfreeze_delay,
                        lambda eid=ev.event_id, g=gen: self._deactivate_event_window(
                            eid, expected_generation=g
                        ),
                    )
                )

            # Acquire newly-active windows BEFORE releasing stale ones -> zero unfreeze gap.
            for eid, r in desired_active.items():
                if self._active_event_reasons.get(eid) != r:
                    old_r = self._active_event_reasons.pop(eid, None)
                    self._active_event_reasons[eid] = r
                    self._freeze_coordinator.acquire(r, updated_by=SOURCE_MACRO_CALENDAR)
                    if old_r is not None:
                        self._freeze_coordinator.release(old_r, updated_by=SOURCE_MACRO_CALENDAR)

            for eid in list(self._active_event_reasons.keys()):
                if eid not in desired_active:
                    old_r = self._active_event_reasons.pop(eid)
                    self._freeze_coordinator.release(old_r, updated_by=SOURCE_MACRO_CALENDAR)

            if self._unavailable_latched:
                self._unavailable_latched = False
                self._freeze_coordinator.release(
                    REASON_MACRO_CALENDAR_UNAVAILABLE,
                    updated_by=SOURCE_MACRO_CALENDAR,
                )

            self._freeze_coordinator.reconcile_backend_reasons(updated_by=SOURCE_MACRO_CALENDAR)

            for delay_secs, cb in timers_to_schedule:
                timer = self._timer_factory(delay_secs, cb)
                self._timers.append(timer)
                start_fn = getattr(timer, "start", None)
                if callable(start_fn):
                    start_fn()

            self._macro_windows_loaded = True
            self._scheduled_events = tuple(events)
            self._last_refresh_date = td.isoformat()
            self._last_error = None
        return list(events)

    def stop(self) -> None:
        with self._lock:
            self._stopped = True
            self._generation += 1
            self._cancel_timers_locked()
            self._release_all_event_windows_locked()
            if self._unavailable_latched:
                self._unavailable_latched = False
                self._freeze_coordinator.release(
                    REASON_MACRO_CALENDAR_UNAVAILABLE,
                    updated_by=SOURCE_MACRO_CALENDAR,
                )


class IntradayCatalystClassifier:
    """Configurable, zero-magic-number classifier for severe thesis-invalidating catalysts."""

    def __init__(self, config: IntradayDefenseConfig) -> None:
        self._unconditional = frozenset(config.unconditional_severe_catalyst_flags)
        self._conditional = frozenset(config.conditional_severe_catalyst_flags)
        self._explicit_flags = frozenset(config.explicit_severe_catalyst_flags)
        self._explicit_severities = frozenset(config.explicit_severity_levels)
        keyword_patterns = []
        for kw in config.regulatory_severe_keywords:
            cleaned = str(kw or "").strip()
            if cleaned:
                escaped = r"\s+".join(re.escape(part) for part in cleaned.split())
                keyword_patterns.append(re.compile(rf"\b{escaped}\b", re.IGNORECASE))
        self._regulatory_patterns: Tuple[re.Pattern[str], ...] = tuple(keyword_patterns)

    @staticmethod
    def normalize_flags(raw_flags: Any) -> Tuple[str, ...]:
        if raw_flags is None:
            return ()
        if isinstance(raw_flags, str):
            parts = [p.strip().upper() for p in raw_flags.split(",") if p.strip()]
            return tuple(dict.fromkeys(parts))
        if isinstance(raw_flags, Iterable):
            parts = [str(p or "").strip().upper() for p in raw_flags if str(p or "").strip()]
            return tuple(dict.fromkeys(parts))
        return ()

    def classify_severe_tag(self, payload: Mapping[str, Any]) -> Optional[str]:
        flags = self.normalize_flags(payload.get("catalyst_flags"))
        severity = str(payload.get("severity") or "").strip().upper()
        headline = str(payload.get("headline") or "").strip()
        summary = str(payload.get("summary") or "").strip()
        text = f"{headline} {summary}".strip()

        for flag in flags:
            if flag in self._unconditional or flag in self._explicit_flags:
                return flag

        for flag in flags:
            if flag in self._conditional:
                if severity in self._explicit_severities:
                    return flag
                if text and any(pattern.search(text) for pattern in self._regulatory_patterns):
                    return flag

        if severity in self._explicit_severities:
            return flags[0] if flags else f"SEVERITY_{severity}"
        return None


def _default_kafka_consumer_factory(config: IntradayDefenseConfig) -> Any:
    from kafka import KafkaConsumer  # type: ignore[import-untyped]

    return KafkaConsumer(
        config.kafka_topic,
        bootstrap_servers=list(config.kafka_brokers),
        group_id=config.kafka_group_id,
        auto_offset_reset=config.kafka_auto_offset_reset,
        enable_auto_commit=True,
        consumer_timeout_ms=int(config.kafka_consumer_timeout_ms),
    )


def _decode_kafka_payload(
    raw_msg: Any,
    *,
    max_bytes: int = DEFAULT_MAX_KAFKA_PAYLOAD_BYTES,
) -> Dict[str, Any]:
    raw_val = getattr(raw_msg, "value", raw_msg)
    if isinstance(raw_val, Mapping):
        return dict(raw_val)
    if isinstance(raw_val, (bytes, bytearray)):
        if len(raw_val) > max_bytes:
            raise ValueError(
                f"Kafka news payload size {len(raw_val)} exceeds max {max_bytes} bytes"
            )
        raw_val = raw_val.decode("utf-8")
    if isinstance(raw_val, str):
        raw_len = len(raw_val.encode("utf-8"))
        if raw_len > max_bytes:
            raise ValueError(
                f"Kafka news payload size {raw_len} exceeds max {max_bytes} bytes"
            )
        parsed = json.loads(raw_val)
        if not isinstance(parsed, Mapping):
            raise ValueError(f"Expected JSON object news payload, got {type(parsed).__name__}")
        return dict(parsed)
    raise ValueError(f"Unsupported news message payload type: {type(raw_val).__name__}")


def _extract_symbols_from_payload(payload: Mapping[str, Any]) -> Tuple[str, ...]:
    sym = str(payload.get("symbol") or "").strip().upper()
    if sym:
        return (sym,)
    raw_syms = payload.get("symbols")
    if isinstance(raw_syms, (list, tuple, set)):
        out = [str(s or "").strip().upper() for s in raw_syms if str(s or "").strip()]
        return tuple(dict.fromkeys(out))
    return ()


class IntradayCatalystDefenseConsumer:
    """Strictly exit-only intraday Kafka news & macro-calendar defense controller."""

    def __init__(
        self,
        *,
        config: Optional[IntradayDefenseConfig] = None,
        strategy_lookup: Optional[Callable[[str], Any]] = None,
        held_position_lookup: Optional[Callable[[str, Any], Decimal]] = None,
        exit_executor: Optional[Callable[[Any, str], Optional[str]]] = None,
        set_entry_freeze_fn: Optional[Callable[..., None]] = None,
        backend_freeze_state_fn: Optional[Callable[[], Tuple[bool, str]]] = None,
        dsn: Optional[str] = None,
        alert_emitter: Optional[Callable[..., Any]] = None,
        calendar_http_get: Optional[Callable[[str, float], Any]] = None,
        health_http_get: Optional[Callable[[str, float], Any]] = None,
        kafka_liveness_check_fn: Optional[Callable[[Any], bool]] = None,
        now_fn: Callable[[], float] = time.time,
        timer_factory: Optional[Callable[[float, Callable[[], None]], Any]] = None,
        consumer_factory: Optional[Callable[[IntradayDefenseConfig], Any]] = None,
        message_iterator_factory: Optional[Callable[[], Iterator[Any]]] = None,
    ) -> None:
        self._config = config or IntradayDefenseConfig.from_env()
        self._strategy_lookup = strategy_lookup
        self._held_position_lookup = held_position_lookup
        self._exit_executor = exit_executor
        self._dsn = str(dsn or "").strip() or None
        self._alert_emitter = alert_emitter or self._default_alert_emitter
        self._health_http_get = health_http_get or _default_calendar_http_get
        self._kafka_liveness_check_fn = kafka_liveness_check_fn
        self._now_fn = now_fn
        self._consumer_factory = consumer_factory or _default_kafka_consumer_factory
        self._message_iterator_factory = message_iterator_factory

        freeze_fn = set_entry_freeze_fn or (lambda *_args, **_kwargs: None)
        self._freeze_coordinator = FreezeReasonCoordinator(
            freeze_fn,
            backend_freeze_state_fn=backend_freeze_state_fn,
        )
        self._macro_scheduler = MacroCalendarWindowScheduler(
            config=self._config,
            freeze_coordinator=self._freeze_coordinator,
            alert_emitter=self._alert_emitter,
            http_get=calendar_http_get,
            now_fn=now_fn,
            timer_factory=timer_factory,
        )
        self._classifier = IntradayCatalystClassifier(self._config)

        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._startup_settled_event = threading.Event()
        self._worker: Optional[threading.Thread] = None
        self._active_consumer: Any = None
        self._running: bool = False
        self._stopped: bool = False
        self._kafka_connected: bool = False
        self._kafka_degraded_latched: bool = False
        self._consecutive_kafka_errors: int = 0
        self._news_feeder_healthy: Optional[bool] = None
        self._news_feeder_degraded_latched: bool = False
        self._consecutive_news_feeder_errors: int = 0
        self._last_health_check_ts: float = 0.0
        self._last_event_utc: Optional[str] = None
        self._exits_triggered: int = 0
        self._errors_count: int = 0
        self._last_error: Optional[str] = None
        self._triggered_dedup_keys: Set[str] = set()
        self._cleanup_callbacks: List[Callable[[], None]] = []

    @property
    def is_stopped(self) -> bool:
        with self._lock:
            return self._stopped

    def _default_alert_emitter(
        self,
        *,
        event_type: str,
        title: str,
        body: str,
        payload: Mapping[str, Any],
        dedup_key: str,
        source: str = SOURCE_INTRADAY_DEFENSE,
    ) -> bool:
        return emit_intraday_critical_alert(
            self._dsn,
            event_type=event_type,
            title=title,
            body=body,
            payload=payload,
            dedup_key=dedup_key,
            source=source,
        )

    @property
    def config(self) -> IntradayDefenseConfig:
        return self._config

    @property
    def freeze_coordinator(self) -> FreezeReasonCoordinator:
        return self._freeze_coordinator

    @property
    def macro_scheduler(self) -> MacroCalendarWindowScheduler:
        return self._macro_scheduler

    def bind_runtime_callbacks(
        self,
        *,
        strategy_lookup: Optional[Callable[[str], Any]] = None,
        held_position_lookup: Optional[Callable[[str, Any], Decimal]] = None,
    ) -> None:
        with self._lock:
            if strategy_lookup is not None:
                self._strategy_lookup = strategy_lookup
            if held_position_lookup is not None:
                self._held_position_lookup = held_position_lookup

    def clear_runtime_callbacks(self) -> None:
        with self._lock:
            self._strategy_lookup = None
            self._held_position_lookup = None
            callbacks = list(self._cleanup_callbacks)
            self._cleanup_callbacks.clear()
        for cb in callbacks:
            try:
                cb()
            except Exception:
                pass

    def register_cleanup_callback(self, callback: Callable[[], None]) -> None:
        with self._lock:
            self._cleanup_callbacks.append(callback)

    def refresh_macro_calendar_for_date(
        self, trading_date: date | str
    ) -> List[MacroCalendarEvent]:
        if not self._config.enabled:
            return []
        return self._macro_scheduler.refresh_for_date(trading_date)

    def _resolve_held_position_qty(self, symbol: str, strategy: Any) -> Decimal:
        if self._held_position_lookup is not None:
            raw_qty = self._held_position_lookup(symbol, strategy)
            return Decimal(str(raw_qty or "0"))
        if strategy is None:
            return Decimal("0")
        pos_fn = getattr(strategy, "_open_position_signed_qty", None)
        if callable(pos_fn):
            return Decimal(str(pos_fn() or "0"))
        tracked = getattr(strategy, "_tracked_signed_qty_by_inst", None)
        if isinstance(tracked, Mapping):
            inst_id = str(
                getattr(getattr(strategy, "archetype_config", None), "instrument_id", "")
                or f"{symbol}.ALPACA"
            )
            return Decimal(str(tracked.get(inst_id, "0") or "0"))
        return Decimal("0")

    def process_news_payload(self, raw_payload: Any) -> bool:
        """Evaluates one real-time news payload; triggers exit ONLY for held severe catalysts."""
        try:
            payload = _decode_kafka_payload(
                raw_payload,
                max_bytes=int(self._config.max_kafka_payload_bytes),
            )
        except Exception as exc:
            with self._lock:
                self._errors_count += 1
                self._last_error = f"Malformed news payload: {exc}"
            logger.warning("IntradayCatalystDefenseConsumer ignored malformed payload: %s", str(exc))
            return False

        symbols = _extract_symbols_from_payload(payload)
        published_raw = (
            payload.get("published_at_utc")
            or payload.get("published_at")
            or payload.get("created_at")
        )
        now_iso = datetime.now(timezone.utc).isoformat()
        with self._lock:
            self._last_event_utc = str(published_raw).strip() if published_raw else now_iso

        severe_tag = self._classifier.classify_severe_tag(payload)
        if severe_tag is None or not symbols:
            return False

        any_triggered = False
        news_id = str(payload.get("news_id") or payload.get("id") or "").strip()
        headline = str(payload.get("headline") or "").strip()
        flags = IntradayCatalystClassifier.normalize_flags(payload.get("catalyst_flags"))

        for sym in symbols:
            if sym == "__MACRO__":
                continue
            try:
                with self._lock:
                    strategy_lookup = self._strategy_lookup
                    exit_executor = self._exit_executor
                strategy = strategy_lookup(sym) if strategy_lookup is not None else None
                if strategy is None:
                    continue

                held_qty = self._resolve_held_position_qty(sym, strategy)
                if held_qty == Decimal("0"):
                    continue

                dedup_token = f"{sym}:{news_id}:{severe_tag}" if news_id else ""
                with self._lock:
                    if dedup_token and dedup_token in self._triggered_dedup_keys:
                        continue

                reason_tag = f"INTRADAY_CATALYST:{severe_tag}"
                if callable(exit_executor):
                    exit_cid = exit_executor(strategy, reason_tag)
                else:
                    trigger_fn = getattr(strategy, "trigger_thesis_invalidated_exit", None)
                    if not callable(trigger_fn):
                        continue
                    exit_cid = trigger_fn(
                        execute_immediately=True,
                        reason_tag=reason_tag,
                    )

                with self._lock:
                    if dedup_token:
                        if len(self._triggered_dedup_keys) >= 4096:
                            self._triggered_dedup_keys.clear()
                        self._triggered_dedup_keys.add(dedup_token)
                    self._exits_triggered += 1

                alert_dedup = (
                    f"{ALERT_EVENT_CATALYST_EXIT_TRIGGERED}:{sym}:{news_id}"
                    if news_id
                    else f"{ALERT_EVENT_CATALYST_EXIT_TRIGGERED}:{sym}:{uuid.uuid4().hex[:12]}"
                )
                self._alert_emitter(
                    event_type=ALERT_EVENT_CATALYST_EXIT_TRIGGERED,
                    title=f"Intraday Catalyst Exit Triggered for {sym} ({severe_tag})",
                    body=(
                        f"Real-time catalyst {severe_tag} triggered immediate exit-only liquidation "
                        f"for held symbol {sym} (qty={held_qty}): {headline}"
                    ),
                    payload={
                        "symbol": sym,
                        "catalyst_tag": severe_tag,
                        "catalyst_flags": list(flags),
                        "news_id": news_id,
                        "headline": headline,
                        "reason_tag": reason_tag,
                        "exit_order_id": exit_cid,
                        "position_signed_qty": str(held_qty),
                    },
                    dedup_key=alert_dedup,
                    source=SOURCE_INTRADAY_DEFENSE,
                )
                any_triggered = True
            except Exception as sym_exc:
                with self._lock:
                    self._errors_count += 1
                    self._last_error = f"Exit dispatch error for {sym}: {sym_exc}"
                logger.error(
                    "IntradayCatalystDefenseConsumer failed triggering exit for %s (%s): %s",
                    sym,
                    severe_tag,
                    str(sym_exc),
                )
        return any_triggered

    def _mark_kafka_connected(self) -> None:
        release_degraded = False
        with self._lock:
            self._kafka_connected = True
            self._consecutive_kafka_errors = 0
            if self._kafka_degraded_latched:
                self._kafka_degraded_latched = False
                release_degraded = True
        if release_degraded:
            self._freeze_coordinator.release(
                REASON_NEWS_CONSUMER_DEGRADED,
                updated_by=SOURCE_INTRADAY_DEFENSE,
            )
        self._startup_settled_event.set()

    def _handle_kafka_error(self, exc: Exception) -> None:
        should_latch = False
        with self._lock:
            self._kafka_connected = False
            self._errors_count += 1
            self._consecutive_kafka_errors += 1
            self._last_error = str(exc)
            if (
                not self._kafka_degraded_latched
                and self._consecutive_kafka_errors
                >= int(self._config.kafka_max_consecutive_failures_before_freeze)
            ):
                self._kafka_degraded_latched = True
                should_latch = True
        logger.error(
            "IntradayCatalystDefenseConsumer Kafka error (topic=%s errors=%d): %s",
            self._config.kafka_topic,
            self._errors_count,
            str(exc),
        )
        try:
            if should_latch:
                self._freeze_coordinator.acquire(
                    REASON_NEWS_CONSUMER_DEGRADED,
                    updated_by=SOURCE_INTRADAY_DEFENSE,
                )
                self._alert_emitter(
                    event_type=ALERT_EVENT_NEWS_CONSUMER_DEGRADED,
                    title=f"Intraday News Consumer Degraded ({self._config.kafka_topic})",
                    body=f"Fatal Kafka news stream failure; latching ENTRY_FREEZE while keeping EXIT unblocked: {exc}",
                    payload={
                        "topic": self._config.kafka_topic,
                        "brokers": list(self._config.kafka_brokers),
                        "error": str(exc),
                        "freeze_reason": REASON_NEWS_CONSUMER_DEGRADED,
                    },
                    dedup_key=f"{ALERT_EVENT_NEWS_CONSUMER_DEGRADED}:{uuid.uuid4().hex[:12]}",
                    source=SOURCE_INTRADAY_DEFENSE,
                )
        finally:
            self._startup_settled_event.set()

    @staticmethod
    def _close_consumer_obj(consumer: Any) -> None:
        if consumer is None:
            return
        close_fn = getattr(consumer, "close", None)
        if callable(close_fn):
            try:
                close_fn()
            except Exception:
                pass

    def _run_injected_iterator(self) -> None:
        assert self._message_iterator_factory is not None
        iterator = self._message_iterator_factory()
        self._mark_kafka_connected()
        for msg in iterator:
            if self._stop_event.is_set():
                break
            self.process_news_payload(msg)
        # Keep connection reported online until stop() if injected finite iterator completed cleanly.
        while not self._stop_event.is_set():
            if self._stop_event.wait(timeout=1.0):
                break

    def _check_kafka_liveness(self, consumer: Any) -> None:
        if self._kafka_liveness_check_fn is not None:
            if not bool(self._kafka_liveness_check_fn(consumer)):
                raise ConnectionError("Kafka news consumer liveness check failed")
            return
        # In kafka-python-ng, `bootstrap-0` is intentionally closed once cluster metadata resolves
        # and real broker/coordinator sockets (`node_id=1`, `coordinator-1`) take over; checking
        # `bootstrap_connected()` alone false-positives every health interval on healthy sessions.
        client = getattr(consumer, "_client", None)
        conns = getattr(client, "_conns", None) if client is not None else None
        if isinstance(conns, Mapping):
            client_lock = getattr(client, "_lock", None)
            if client_lock is not None and hasattr(client_lock, "__enter__") and hasattr(client_lock, "__exit__"):
                with client_lock:
                    conn_snapshot = list(conns.values())
            else:
                conn_snapshot = list(conns.values())
            if conn_snapshot:
                if any(
                    callable(getattr(c, "connected", None)) and bool(c.connected())
                    for c in conn_snapshot
                ):
                    return
                raise ConnectionError("Kafka news consumer lost all broker connections")
        conn_fn = getattr(consumer, "bootstrap_connected", None)
        if callable(conn_fn) and not bool(conn_fn()):
            raise ConnectionError("Kafka news consumer lost bootstrap broker connection")

    def check_news_feeder_health_once(self) -> Optional[bool]:
        """Checks configured `news_feeder_health_url`; returns True/False or None if unconfigured."""
        url = str(self._config.news_feeder_health_url or "").strip()
        if not url:
            return None
        try:
            payload = self._health_http_get(
                url, float(self._config.news_feeder_health_timeout_secs)
            )
            if isinstance(payload, Mapping) and payload.get("status") == "degraded":
                raise RuntimeError(f"news-feeder reported degraded health: {payload!r}")
            release_feeder = False
            with self._lock:
                self._news_feeder_healthy = True
                self._consecutive_news_feeder_errors = 0
                if self._news_feeder_degraded_latched:
                    self._news_feeder_degraded_latched = False
                    release_feeder = True
            if release_feeder:
                self._freeze_coordinator.release(
                    REASON_NEWS_FEEDER_UNAVAILABLE,
                    updated_by=SOURCE_INTRADAY_DEFENSE,
                )
            return True
        except Exception as exc:
            should_latch = False
            with self._lock:
                self._news_feeder_healthy = False
                self._errors_count += 1
                self._consecutive_news_feeder_errors += 1
                self._last_error = f"news-feeder health failed: {exc}"
                if (
                    not self._news_feeder_degraded_latched
                    and self._consecutive_news_feeder_errors
                    >= int(self._config.kafka_max_consecutive_failures_before_freeze)
                ):
                    self._news_feeder_degraded_latched = True
                    should_latch = True
            if should_latch:
                self._freeze_coordinator.acquire(
                    REASON_NEWS_FEEDER_UNAVAILABLE,
                    updated_by=SOURCE_INTRADAY_DEFENSE,
                )
                self._alert_emitter(
                    event_type=ALERT_EVENT_NEWS_FEEDER_UNAVAILABLE,
                    title="Standalone news-feeder Unavailable — ENTRY_FREEZE Latched",
                    body=f"news-feeder /healthz failed ({url}): {exc}",
                    payload={"url": url, "error": str(exc)},
                    dedup_key=f"{ALERT_EVENT_NEWS_FEEDER_UNAVAILABLE}:{uuid.uuid4().hex[:12]}",
                    source=SOURCE_INTRADAY_DEFENSE,
                )
            return False

    def _run_kafka_consumer(self) -> None:
        consumer = self._consumer_factory(self._config)
        with self._lock:
            self._active_consumer = consumer
        last_kafka_check = float(self._now_fn())
        last_feeder_check = last_kafka_check
        try:
            self._mark_kafka_connected()
            poll_fn = getattr(consumer, "poll", None)
            if callable(poll_fn):
                timeout_ms = int(self._config.kafka_consumer_timeout_ms)
                while not self._stop_event.is_set():
                    records_by_tp = poll_fn(timeout_ms=timeout_ms)
                    if self._stop_event.is_set():
                        break
                    if isinstance(records_by_tp, Mapping):
                        for batch in records_by_tp.values():
                            for rec in batch or ():
                                if self._stop_event.is_set():
                                    break
                                self.process_news_payload(rec)
                    now_ts = float(self._now_fn())
                    if (now_ts - last_kafka_check) >= float(
                        self._config.kafka_health_check_interval_secs
                    ):
                        last_kafka_check = now_ts
                        self._check_kafka_liveness(consumer)
                    if self._config.news_feeder_health_url and (
                        now_ts - last_feeder_check
                    ) >= float(self._config.news_feeder_health_check_interval_secs):
                        last_feeder_check = now_ts
                        self.check_news_feeder_health_once()
            else:
                while not self._stop_event.is_set():
                    for rec in consumer:
                        if self._stop_event.is_set():
                            break
                        self.process_news_payload(rec)
                    self._check_kafka_liveness(consumer)
        finally:
            with self._lock:
                if self._active_consumer is consumer:
                    self._active_consumer = None
            self._close_consumer_obj(consumer)

    def _worker_loop(self) -> None:
        backoff = float(self._config.kafka_reconnect_initial_backoff_secs)
        max_backoff = float(self._config.kafka_reconnect_max_backoff_secs)
        try:
            while not self._stop_event.is_set():
                try:
                    if self._message_iterator_factory is not None:
                        self._run_injected_iterator()
                    else:
                        self._run_kafka_consumer()
                    backoff = float(self._config.kafka_reconnect_initial_backoff_secs)
                except Exception as exc:
                    if self._stop_event.is_set():
                        break
                    self._handle_kafka_error(exc)
                    if self._stop_event.wait(timeout=backoff):
                        break
                    backoff = min(max_backoff, backoff * 2.0)
        finally:
            with self._lock:
                self._kafka_connected = False
            self._startup_settled_event.set()

    def start(self, *, trading_date: Optional[date | str] = None) -> None:
        """Starts macro calendar scheduling and event-driven Kafka consumer thread."""
        if not self._config.enabled:
            return
        with self._lock:
            if self._running:
                return
            self._stopped = False
            self._running = True
            self._stop_event.clear()
            self._startup_settled_event.clear()
        self._macro_scheduler.reset_for_start()

        if trading_date is not None:
            self.refresh_macro_calendar_for_date(trading_date)
        else:
            self._freeze_coordinator.reconcile_backend_reasons(updated_by=SOURCE_INTRADAY_DEFENSE)
        if self._config.news_feeder_health_url:
            self.check_news_feeder_health_once()

        has_kafka_source = (
            self._message_iterator_factory is not None or bool(self._config.kafka_brokers)
        )
        if not has_kafka_source:
            logger.info(
                "IntradayCatalystDefenseConsumer started without KAFKA_BROKERS; Kafka news stream disabled"
            )
            self._startup_settled_event.set()
            return

        worker = threading.Thread(
            target=self._worker_loop,
            name="nautilus-intraday-catalyst-defense",
            daemon=True,
        )
        with self._lock:
            self._worker = worker
        worker.start()
        settle_secs = max(0.0, float(self._config.startup_settle_timeout_secs))
        if settle_secs > 0.0:
            self._startup_settled_event.wait(timeout=settle_secs)

    def stop(self, timeout_secs: float = 5.0) -> None:
        """Stops the Kafka consumer thread, cancels macro timers, and clears runtime callbacks."""
        with self._lock:
            self._stopped = True
            self._running = False
            self._stop_event.set()
            consumer = self._active_consumer
            worker = self._worker
            self._worker = None

        wakeup_fn = getattr(consumer, "wakeup", None)
        if callable(wakeup_fn):
            try:
                wakeup_fn()
            except Exception:
                pass

        if worker is not None and worker.is_alive() and threading.current_thread() is not worker:
            worker.join(timeout=max(0.1, float(timeout_secs)))

        self._macro_scheduler.stop()
        with self._lock:
            self._kafka_connected = False
            release_degraded = self._kafka_degraded_latched
            self._kafka_degraded_latched = False
            release_feeder = self._news_feeder_degraded_latched
            self._news_feeder_degraded_latched = False
        if release_degraded:
            self._freeze_coordinator.release(
                REASON_NEWS_CONSUMER_DEGRADED,
                updated_by=SOURCE_INTRADAY_DEFENSE,
            )
        if release_feeder:
            self._freeze_coordinator.release(
                REASON_NEWS_FEEDER_UNAVAILABLE,
                updated_by=SOURCE_INTRADAY_DEFENSE,
            )
        self.clear_runtime_callbacks()

    def status_snapshot(self) -> Dict[str, Any]:
        """Returns structured health & operational telemetry for `:8015/healthz`."""
        with self._lock:
            running = self._running
            kafka_connected = self._kafka_connected
            last_event_utc = self._last_event_utc
            exits_triggered = self._exits_triggered
            errors_count = self._errors_count + self._macro_scheduler.errors_count
            last_error = self._last_error or self._macro_scheduler.last_error
            kafka_configured = bool(
                self._config.kafka_brokers or self._message_iterator_factory is not None
            )
            online = bool(
                self._config.enabled
                and running
                and (kafka_connected if kafka_configured else False)
            )
        return {
            "online": online,
            "enabled": bool(self._config.enabled),
            "kafka_configured": kafka_configured,
            "kafka_connected": kafka_connected,
            "kafka_topic": self._config.kafka_topic,
            "macro_windows_loaded": self._macro_scheduler.macro_windows_loaded,
            "macro_events_count": len(self._macro_scheduler.scheduled_events),
            "active_freeze_reasons": list(self._freeze_coordinator.active_reasons()),
            "preserved_external_freeze_reasons": list(
                self._freeze_coordinator.preserved_external_reasons()
            ),
            "last_event_utc": last_event_utc,
            "exits_triggered": exits_triggered,
            "errors_count": errors_count,
            "last_error": last_error,
            "news_feeder_healthy": self._news_feeder_healthy,
        }


__all__ = [
    "ALERT_EVENT_CATALYST_EXIT_TRIGGERED",
    "ALERT_EVENT_MACRO_CALENDAR_UNAVAILABLE",
    "ALERT_EVENT_NEWS_CONSUMER_DEGRADED",
    "ALERT_EVENT_NEWS_FEEDER_UNAVAILABLE",
    "FreezeReasonCoordinator",
    "IntradayCatalystClassifier",
    "IntradayCatalystDefenseConsumer",
    "IntradayDefenseConfig",
    "MacroCalendarEvent",
    "MacroCalendarWindowScheduler",
    "REASON_MACRO_CALENDAR_UNAVAILABLE",
    "REASON_MACRO_PRE_RELEASE_PREFIX",
    "REASON_NEWS_CONSUMER_DEGRADED",
    "REASON_NEWS_FEEDER_UNAVAILABLE",
    "emit_intraday_critical_alert",
]
