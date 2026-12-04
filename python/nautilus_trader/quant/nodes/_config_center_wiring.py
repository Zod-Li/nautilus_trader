"""Internal ConfigCenterPort wiring helpers shared by M2 nodes and MCP server."""

from __future__ import annotations

import threading
from collections.abc import Callable
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from dataclasses import field

from evolution_engine.contracts.config_center import ConfigCenterPort
from evolution_engine.contracts.config_center import ConfigSnapshot
from evolution_engine.contracts.config_center import ConfigState
from evolution_engine.contracts.config_center import ConfigUnavailableError
from evolution_engine.contracts.config_center import SystemConfig
from evolution_engine.contracts.config_center import create_config_center_loader


_EXIT_ONLY_CARRY_OVER_STATUSES = frozenset(
    {
        "CARRY_OVER_EXIT_ONLY",
        "THESIS_INVALIDATED_EXIT",
        "EXIT_AT_OPEN",
        "FORCE_EXIT",
        "IMMEDIATE_EXIT",
    }
)


def resolve_port_snapshot(
    config_port: ConfigCenterPort | None,
    port_ownership: str = "bound",
) -> ConfigSnapshot | None:
    """Resolve current snapshot from `config_port`, refreshing once when loader is owned."""
    if config_port is None:
        return None
    snap = config_port.current()
    if port_ownership == "owned" and (
        snap.loaded_at is None or snap.state is not ConfigState.OK
    ):
        snap = config_port.refresh()
    return snap


def resolve_system_config_for_calibrator(
    config_port: ConfigCenterPort | None,
    explicit_cfg: SystemConfig | None,
    port_ownership: str = "bound",
) -> SystemConfig:
    """Resolve active `SystemConfig` from explicit override or `config_port` fail-closed."""
    if explicit_cfg is not None:
        return explicit_cfg
    if config_port is not None:
        snap = resolve_port_snapshot(config_port, port_ownership)
        if snap is None or snap.state is not ConfigState.OK or snap.config is None:
            err = snap.error if snap is not None else "Configuration unavailable"
            raise ConfigUnavailableError(err or "Configuration unavailable (fail-closed)")
        return snap.config
    return SystemConfig()


def _config_block_reason(snap: ConfigSnapshot) -> str | None:
    if snap.state is not ConfigState.OK or snap.config is None:
        return f"CONFIG_UNAVAILABLE: {snap.error or 'active configuration unavailable'}"
    if not snap.is_entry_allowed():
        return "CONFIG_ENTRIES_DISABLED: trading.entries_enabled is false"
    return None


@dataclass
class _PlanGateConfigBridge:
    backend: object
    config_port: ConfigCenterPort
    lock: threading.Lock = field(default_factory=threading.Lock)
    config_frozen: bool = False

    def on_snapshot(self, snap: ConfigSnapshot) -> None:
        reason = _config_block_reason(snap)
        set_cfg = getattr(self.backend, "set_config_freeze", None)
        with self.lock:
            if reason is not None:
                self.config_frozen = True
                if callable(set_cfg):
                    set_cfg(reason)
                return
            if not self.config_frozen:
                return
            self.config_frozen = False
            if callable(set_cfg):
                set_cfg(None)


def bind_plan_gate_to_config_port(
    plan_gate_backend: object,
    config_port: ConfigCenterPort,
) -> Callable[[], None]:
    """Subscribe `PostgresPlanGateBackend` to `config_port` to block ENTRY/ADD when disabled."""
    bridge = _PlanGateConfigBridge(backend=plan_gate_backend, config_port=config_port)
    unsubscribe = config_port.subscribe(bridge.on_snapshot)
    bridge.on_snapshot(config_port.current())

    close_callbacks = getattr(plan_gate_backend, "_close_callbacks", None)
    if isinstance(close_callbacks, list):
        close_callbacks.append(unsubscribe)
    return unsubscribe


def _is_exit_only_item(
    raw_item: Mapping[str, object],
    co_dec_map: Mapping[str, Mapping[str, object]],
) -> bool:
    sym = str(raw_item.get("symbol", "")).strip().upper()
    matched = co_dec_map.get(sym)
    if not isinstance(matched, Mapping):
        return False
    status = str(
        matched.get("decision")
        or matched.get("lifecycle_state")
        or matched.get("action")
        or matched.get("status")
        or ""
    ).strip().upper()
    return status in _EXIT_ONLY_CARRY_OVER_STATUSES


def _mcp_lock_rejected_error(message: str) -> Exception:
    from nautilus_trader.quant.mcp.schemas import McpPlanLockRejectedError  # noqa: PLC0415

    return McpPlanLockRejectedError(message)


def _validate_entry_items_against_snapshot(
    snap: ConfigSnapshot,
    validated_items: Sequence[Mapping[str, object]],
    co_dec_map: Mapping[str, Mapping[str, object]],
) -> None:
    entry_items = [
        item for item in validated_items if not _is_exit_only_item(item, co_dec_map)
    ]
    if entry_items and not snap.is_entry_allowed():
        raise _mcp_lock_rejected_error(
            "Config trading.entries_enabled is false: ENTRY/ADD compilation rejected (fail-closed)"
        )
    for item in entry_items:
        sym = str(item.get("symbol", "")).strip().upper()
        if sym and snap.is_symbol_blacklisted(sym):
            raise _mcp_lock_rejected_error(
                f"Symbol {sym} is blacklisted in active config (fail-closed)"
            )


def validate_mcp_compile_config(
    config_port: ConfigCenterPort | None,
    port_ownership: str,
    validated_items: Sequence[Mapping[str, object]],
    co_dec_map: Mapping[str, Mapping[str, object]],
) -> SystemConfig | None:
    """Enforce fail-closed config availability and entry-enablement during MCP plan lock."""
    snap = resolve_port_snapshot(config_port, port_ownership)
    if snap is None:
        return None
    entry_items = [
        item for item in validated_items if not _is_exit_only_item(item, co_dec_map)
    ]
    if snap.state is not ConfigState.OK or snap.config is None:
        if entry_items:
            detail = snap.error or "active configuration unavailable (fail-closed)"
            raise _mcp_lock_rejected_error(f"CONFIG_UNAVAILABLE: {detail}")
        return None
    _validate_entry_items_against_snapshot(snap, validated_items, co_dec_map)
    return snap.config


def create_calibrator_config_port(
    dsn: str | None,
    system_config: SystemConfig | None,
) -> tuple[ConfigCenterPort | None, str]:
    """Initialize owned `ConfigCenterPort` for PG calibrator unless explicit config given."""
    if dsn is None or system_config is not None:
        return None, "bound"
    return create_config_center_loader(dsn), "owned"


def create_mcp_config_port(dsn: str | None) -> tuple[ConfigCenterPort | None, str]:
    """Initialize owned `ConfigCenterPort` when `dsn` is configured."""
    if dsn is None:
        return None, "bound"
    return create_config_center_loader(dsn), "owned"


_MCP_ACTIVE_CONFIG_OVERRIDE: ContextVar[SystemConfig | None] = ContextVar(
    "mcp_active_config_override",
    default=None,
)


@contextmanager
def mcp_active_config_scope(cfg: SystemConfig) -> Iterator[None]:
    """Temporarily bind an explicit `SystemConfig` for `resolve_mcp_active_config`."""
    token = _MCP_ACTIVE_CONFIG_OVERRIDE.set(cfg)
    try:
        yield
    finally:
        _MCP_ACTIVE_CONFIG_OVERRIDE.reset(token)


def resolve_live_system_config(
    config_port: ConfigCenterPort | None,
    fallback_cfg: SystemConfig | None,
) -> SystemConfig | None:
    """Resolve current `SystemConfig` from `config_port` when OK, else `fallback_cfg`."""
    if config_port is not None:
        snap = config_port.current()
        if snap.state is ConfigState.OK and snap.config is not None:
            return snap.config
    return fallback_cfg


def should_route_broker_exec(
    client_cfg: object | None,
    system_config: SystemConfig | None,
    broker_name: str,
) -> bool:
    """Return True when client config is provided and broker is enabled in `system_config`."""
    if client_cfg is None:
        return False
    if system_config is None:
        return True
    key = broker_name.strip().lower()
    return bool(system_config.brokers.enabled.get(key, True))


def resolve_mcp_active_config(
    config_port: ConfigCenterPort | None,
    port_ownership: str,
    fallback_cfg: SystemConfig,
) -> SystemConfig:
    """Resolve active `SystemConfig` from override scope, `config_port`, or fallback."""
    scoped_cfg = _MCP_ACTIVE_CONFIG_OVERRIDE.get()
    if scoped_cfg is not None:
        return scoped_cfg
    if config_port is None:
        return fallback_cfg
    snap = resolve_port_snapshot(config_port, port_ownership)
    if snap is None or snap.state is not ConfigState.OK or snap.config is None:
        err = snap.error if snap is not None else "Configuration unavailable"
        raise ConfigUnavailableError(err or "Configuration unavailable (fail-closed)")
    return snap.config


def resolve_mcp_compile_config(
    config_port: ConfigCenterPort | None,
    port_ownership: str,
    validated_items: Sequence[Mapping[str, object]],
    co_dec_map: Mapping[str, Mapping[str, object]],
    fallback_cfg: SystemConfig,
) -> SystemConfig:
    """Resolve active `SystemConfig` for `compile_and_lock_trading_plan` fail-closed."""
    resolved = validate_mcp_compile_config(
        config_port, port_ownership, validated_items, co_dec_map
    )
    return resolved if resolved is not None else fallback_cfg


def validate_mcp_falsification_config(
    config_port: ConfigCenterPort | None,
    port_ownership: str,
) -> SystemConfig | None:
    """Fail closed during stress falsification when `config_port` is unavailable."""
    snap = resolve_port_snapshot(config_port, port_ownership)
    if snap is None:
        return None
    if snap.state is not ConfigState.OK or snap.config is None:
        raise ConfigUnavailableError(
            snap.error or "Configuration unavailable during stress falsification (fail-closed)"
        )
    return snap.config
