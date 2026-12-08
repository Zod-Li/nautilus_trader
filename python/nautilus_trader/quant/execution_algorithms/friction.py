"""
Nautilus `FeeModel` Adapter delegating to Layer-0 `ExecutionFeePolicy` (`W2-09`).

All pure commission, regulatory fee, market-impact, and fee-policy math lives
in Layer-0 `quant_kernel.contracts`; this module exposes strictly the
canonical `BrokerProfileFeeModel` Nautilus `FeeModel` adapter.
"""

from __future__ import annotations

import math
from decimal import ROUND_HALF_EVEN
from decimal import Decimal

from quant_kernel.contracts import ExecutionFeePolicy
from quant_kernel.contracts import is_sell_side

from nautilus_trader.execution import FeeModel
from nautilus_trader.model import Currency
from nautilus_trader.model import Money
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity


CENT_QUANT = Decimal("0.01")


def _extract_decimal(raw: object, default: Decimal = Decimal(0)) -> Decimal:
    if raw is None:
        return default
    if hasattr(raw, "as_decimal"):
        return raw.as_decimal()  # type: ignore[no-any-return]
    return Decimal(str(raw))


class BrokerProfileFeeModel(FeeModel):
    """Single canonical Nautilus `FeeModel` delegating to `quant_kernel.contracts.ExecutionFeePolicy`."""

    def __init__(
        self,
        policy: ExecutionFeePolicy,
        *,
        fee_multiplier: float = 1.0,
    ) -> None:
        """Initialize the broker-profile fee model adapter with a Layer-0 fee policy."""
        if not isinstance(policy, ExecutionFeePolicy):
            raise TypeError(f"policy must be an ExecutionFeePolicy, got {type(policy).__name__}")
        mult = float(fee_multiplier)
        if not math.isfinite(mult) or mult < 0.0:
            raise ValueError(f"fee_multiplier must be finite and >= 0, got {fee_multiplier}")
        self._policy = policy
        self._fee_multiplier = mult

    @property
    def policy(self) -> ExecutionFeePolicy:
        """Return the active Layer-0 `ExecutionFeePolicy`."""
        return self._policy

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
        """Compute incremental Nautilus `Money` commission for an equity fill."""
        qty_dec = _extract_decimal(fill_quantity)
        px_dec = _extract_decimal(fill_px)
        quote_ccy = getattr(instrument, "quote_currency", None) or Currency.from_str("USD")
        if qty_dec <= Decimal(0) or px_dec <= Decimal(0):
            return Money.from_decimal(Decimal("0.00"), quote_ccy)

        prior_q = max(Decimal(0), _extract_decimal(getattr(order, "filled_qty", None)))
        avg_px_attr = getattr(order, "avg_px", None)
        prior_px = _extract_decimal(avg_px_attr, px_dec) if avg_px_attr is not None else px_dec
        if prior_px <= Decimal(0):
            prior_px = px_dec

        side = "SELL" if is_sell_side(getattr(order, "side", OrderSide.BUY)) else "BUY"
        prior_total = (
            self._policy.compute_cumulative_fees(
                side=side,
                cumulative_qty=prior_q,
                avg_fill_px=prior_px,
            ).total_fee_usd
            if prior_q > Decimal(0)
            else Decimal("0.00")
        )
        cum_q = prior_q + qty_dec
        cum_avg_px = ((prior_q * prior_px) + (qty_dec * px_dec)) / cum_q
        after_total = self._policy.compute_cumulative_fees(
            side=side,
            cumulative_qty=cum_q,
            avg_fill_px=cum_avg_px,
        ).total_fee_usd
        commission_dec = max(Decimal("0.00"), after_total - prior_total).quantize(
            CENT_QUANT, rounding=ROUND_HALF_EVEN
        )
        if self._fee_multiplier != 1.0:
            commission_dec = (
                commission_dec * Decimal(str(self._fee_multiplier))
            ).quantize(CENT_QUANT, rounding=ROUND_HALF_EVEN)
        return Money.from_decimal(commission_dec, quote_ccy)
