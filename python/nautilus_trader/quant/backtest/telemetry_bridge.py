"""Isomorphic telemetry, Collared TWAP, and OCO monitor bridge for `BacktestEngine` (`W2-09`)."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.quant.backtest.reanchor_adapter import BacktestMultiCycleReanchorAdapter
from nautilus_trader.quant.backtest.requests import BacktestProtectiveStopPolicy
from nautilus_trader.quant.backtest.requests import BacktestRunnerConfig
from nautilus_trader.quant.contracts.execution_seams import FreezeLatchRequest
from nautilus_trader.quant.contracts.execution_seams import PersistenceMode
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.execution_algorithms.collared_twap import COLLARED_TWAP_EXEC_ALGORITHM_ID
from nautilus_trader.quant.execution_algorithms.collared_twap import CollaredTwapExecAlgorithm
from nautilus_trader.quant.execution_algorithms.collared_twap import CollaredTwapExecAlgorithmConfig
from nautilus_trader.quant.governance.plan_gate_backend import InProcessPlanGate
from nautilus_trader.quant.governance.protective_oco_monitor import OcoMonitorConfig
from nautilus_trader.quant.governance.protective_oco_monitor import ProtectiveOcoMonitor
from nautilus_trader.quant.governance.tca_context import OrderTcaContextRegistry
from nautilus_trader.quant.governance.telemetry_actor import PostgresTelemetryActor
from nautilus_trader.quant.governance.telemetry_actor import PostgresTelemetryActorConfig


PlanGateBackendLike = InProcessPlanGate | BacktestMultiCycleReanchorAdapter


@dataclass(slots=True)
class BacktestTelemetryWiring:
    """Owns OCO monitor, `CollaredTwapExecAlgorithm`, and `PostgresTelemetryActor` lifecycle."""

    plan_gate_backend: PlanGateBackendLike
    oco_monitor: ProtectiveOcoMonitor
    collared_twap: CollaredTwapExecAlgorithm
    telemetry_actor: PostgresTelemetryActor
    tca_registry: OrderTcaContextRegistry

    @classmethod
    def attach_to_engine(
        cls,
        engine: BacktestEngine,
        plan_gate_backend: PlanGateBackendLike,
        cloned_primary: PlanItemContract,
        config: BacktestRunnerConfig,
        stop_policy: BacktestProtectiveStopPolicy,
    ) -> BacktestTelemetryWiring:
        """Wire Rust `PreTradeRiskGate`, `CollaredTwapExecAlgorithm`, and `PostgresTelemetryActor` onto `engine`."""
        def _on_oco_freeze(sym: str, reason: str) -> None:
            eff_reason = str(reason or "").strip() or f"PROTECTIVE_OCO_BREACH for {sym}"
            plan_gate_backend.latch_entry_freeze(
                FreezeLatchRequest(reason=eff_reason, updated_by=f"nautilus:protective_oco_monitor:{sym}")
            )

        oco_monitor = ProtectiveOcoMonitor(
            OcoMonitorConfig(persistence=PersistenceMode.MEMORY_ONLY),
            store=None,
            on_entry_freeze_callback=_on_oco_freeze,
        )
        tca_registry = OrderTcaContextRegistry()
        primary_exec_spec = getattr(cloned_primary, "execution_spec", None)
        twap_config = CollaredTwapExecAlgorithmConfig(
            exec_algorithm_id=COLLARED_TWAP_EXEC_ALGORITHM_ID,
            horizon_secs=float(getattr(primary_exec_spec, "twap_horizon_secs", 900) or 900.0),
            interval_secs=float(getattr(primary_exec_spec, "twap_interval_secs", 60) or 60.0),
            default_collar_pct=Decimal(str(cloned_primary.risk_envelope.collar.limit_collar_pct)),
            default_collar_atr=Decimal(str(cloned_primary.risk_envelope.collar.limit_collar_atr)),
            fee_schedule=config.fee_profile.fee_schedule,
            tca_registry=tca_registry,
            log_events=False,
            log_commands=False,
        )
        collared_twap = CollaredTwapExecAlgorithm(config=twap_config)
        enforce_oco = stop_policy is BacktestProtectiveStopPolicy.ATTACH_ON_ENTRY
        telemetry_actor = PostgresTelemetryActor(
            config=PostgresTelemetryActorConfig(
                dsn=None,
                broker_profile=config.fee_profile.broker_profile,
                shadow_broker_profile=config.fee_profile.shadow_broker_profile,
                quote_stale_ms=max(1, int(round(twap_config.quote_stale_secs * 1000.0))),
                persist_to_db=False,
                enforce_protective_oco_on_position_events=enforce_oco,
            ),
            oco_monitor=oco_monitor,
            plan_gate_backend=plan_gate_backend,
            cancel_symbol_entries_callback=collared_twap.cancel_symbol_entries,
            tca_registry=tca_registry,
        )
        engine.set_pre_trade_risk_gate(plan_gate_backend.as_pre_trade_risk_gate())
        engine.add_actor(telemetry_actor)
        engine.add_exec_algorithm(collared_twap)
        return cls(
            plan_gate_backend=plan_gate_backend,
            oco_monitor=oco_monitor,
            collared_twap=collared_twap,
            telemetry_actor=telemetry_actor,
            tca_registry=tca_registry,
        )

    def release(self) -> None:
        """Release circular runtime references and close in-memory gate handles."""
        self.collared_twap._schedules_by_primary.clear()
        self.collared_twap._primary_by_child.clear()
        self.collared_twap._primary_by_timer.clear()
        self.collared_twap._primaries_by_symbol.clear()
        self.telemetry_actor.close()
        self.telemetry_actor.detach_runtime_dependencies()
        self.plan_gate_backend.close()
