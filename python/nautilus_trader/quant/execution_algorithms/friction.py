"""
Nautilus `FeeModel` Adapter for IBKR Pro Fixed US Equity commissions (`W1-05`).

All pure commission, regulatory fee, market-impact, and fee-policy math lives
in Layer-0 `quant_kernel.contracts`; this module exposes strictly the
`BacktestEngine` / `LiveNode` Nautilus `FeeModel` adapter.
"""

from __future__ import annotations

from decimal import ROUND_HALF_EVEN
from decimal import Decimal

from quant_kernel.contracts import IbkrProFeeSchedule
from quant_kernel.contracts import PriorFillState
from quant_kernel.contracts import compute_ibkr_pro_fixed_commission
from quant_kernel.contracts import is_sell_side

from nautilus_trader.execution import FeeModel
from nautilus_trader.model import Currency
from nautilus_trader.model import Money
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity


CENT_QUANT = Decimal("0.01")


class IbkrProFixedUsEquityFeeModel(FeeModel):
    """Nautilus `FeeModel` adapter delegating to `quant_kernel.contracts`."""

    def __init__(
        self,
        schedule: IbkrProFeeSchedule | None = None,
        *,
        sec_section_31_rate: Decimal | float | str | None = None,
        fee_multiplier: float = 1.0,
    ) -> None:
        """Initialize the IBKR Pro Fixed US Equity fee model adapter."""
        base = schedule or IbkrProFeeSchedule()
        if sec_section_31_rate is not None:
            base = IbkrProFeeSchedule(
                per_share_usd=base.per_share_usd,
                min_per_order_usd=base.min_per_order_usd,
                max_notional_pct=base.max_notional_pct,
                sec_section_31_rate=sec_section_31_rate,  # type: ignore[arg-type]
                finra_taf_per_share_usd=base.finra_taf_per_share_usd,
                finra_taf_max_per_order_usd=base.finra_taf_max_per_order_usd,
            )
        self._schedule = base
        self._fee_multiplier = max(0.0, float(fee_multiplier))

    @property
    def schedule(self) -> IbkrProFeeSchedule:
        """Return the active IBKR Pro fee schedule."""
        return self._schedule

    @property
    def fee_multiplier(self) -> float:
        """Return the commission multiplier applied to computed fees."""
        return self._fee_multiplier

    def get_commission(
        self,
        order: object,
        fill_quantity: Quantity,
        fill_px: Price,
        instrument: object,
    ) -> Money:
        """Compute Nautilus `Money` commission for an equity fill via Layer-0 kernel."""
        qty_dec = (
            fill_quantity.as_decimal()
            if hasattr(fill_quantity, "as_decimal")
            else Decimal(str(fill_quantity))
        )
        px_dec = (
            fill_px.as_decimal()
            if hasattr(fill_px, "as_decimal")
            else Decimal(str(fill_px))
        )
        prior_filled_attr = getattr(order, "filled_qty", None)
        prior_filled = (
            prior_filled_attr.as_decimal()
            if prior_filled_attr is not None and hasattr(prior_filled_attr, "as_decimal")
            else (
                Decimal(str(prior_filled_attr))
                if prior_filled_attr is not None
                else Decimal(0)
            )
        )
        avg_px_attr = getattr(order, "avg_px", None)
        prior_avg_px = Decimal(str(avg_px_attr)) if avg_px_attr is not None else None
        order_side = "SELL" if is_sell_side(getattr(order, "side", OrderSide.BUY)) else "BUY"

        commission_dec = compute_ibkr_pro_fixed_commission(
            side=order_side,
            quantity=qty_dec,
            fill_px=px_dec,
            schedule=self._schedule,
            prior_fill=PriorFillState(
                prior_filled_qty=prior_filled,
                prior_avg_px=prior_avg_px,
            ),
        )
        if self._fee_multiplier != 1.0:
            commission_dec = (
                commission_dec * Decimal(str(self._fee_multiplier))
            ).quantize(CENT_QUANT, rounding=ROUND_HALF_EVEN)

        quote_ccy = getattr(instrument, "quote_currency", None) or Currency.from_str("USD")
        return Money.from_decimal(commission_dec, quote_ccy)
