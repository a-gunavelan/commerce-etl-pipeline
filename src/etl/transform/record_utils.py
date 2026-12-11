"""Shared source-record validation, canonicalization and sales calculations."""
from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timezone, timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Mapping, Sequence


def _json_default(value: Any) -> str:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    return str(value)


def canonical_json(value: Mapping[str, Any]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=_json_default)


def attribute_hash(row: Mapping[str, Any], *, excluded: Sequence[str] = ()) -> str:
    ignored = {"batch_id", "extracted_at", "updated_at", *excluded}
    stable = {key: value for key, value in row.items() if key not in ignored}
    return hashlib.sha256(canonical_json(stable).encode("utf-8")).hexdigest()


def require_columns(rows: Sequence[Mapping[str, Any]], *, entity: str, required: Sequence[str]) -> list[dict[str, Any]]:
    normalized = []
    for number, row in enumerate(rows, start=1):
        if not isinstance(row, Mapping):
            raise TypeError(f"{entity} row {number} must be a mapping")
        missing = [column for column in required if column not in row]
        if missing:
            raise ValueError(f"{entity} row {number} missing required columns: {missing}")
        normalized.append(dict(row))
    return normalized


def as_decimal(value: Any, *, field: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except Exception as exc:
        raise ValueError(f"{field} must be numeric; received {value!r}") from exc
    if not result.is_finite():
        raise ValueError(f"{field} must be finite")
    return result


def calculate_sales(quantity: Any, unit_price: Any, discount_pct: Any = 0) -> tuple[Decimal, Decimal, Decimal]:
    qty = int(quantity)
    price = as_decimal(unit_price, field="unit_price")
    discount = as_decimal(discount_pct or 0, field="discount_pct")
    if qty <= 0:
        raise ValueError("quantity must be greater than zero")
    if price < 0:
        raise ValueError("unit_price cannot be negative")
    if discount < 0 or discount > 100:
        raise ValueError("discount_pct must be between 0 and 100")
    cents = Decimal("0.01")
    gross = (Decimal(qty) * price).quantize(cents, rounding=ROUND_HALF_UP)
    net = (gross * (Decimal("1") - discount / Decimal("100"))).quantize(cents, rounding=ROUND_HALF_UP)
    return gross, net, discount


def calculate_sales_from_discount_amount(
    quantity: Any, unit_price: Any, discount_amount: Any = 0
) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    """Calculate sales when discount_amount is an absolute line-level amount.

    Returns (gross, discount_amount, net, derived_discount_pct).
    """
    qty = int(quantity)
    price = as_decimal(unit_price, field="unit_price")
    discount = as_decimal(discount_amount or 0, field="discount_amount")
    if qty <= 0:
        raise ValueError("quantity must be greater than zero")
    if price < 0:
        raise ValueError("unit_price cannot be negative")
    cents = Decimal("0.01")
    gross = (Decimal(qty) * price).quantize(cents, rounding=ROUND_HALF_UP)
    discount = discount.quantize(cents, rounding=ROUND_HALF_UP)
    if discount < 0:
        raise ValueError("discount_amount cannot be negative")
    if discount > gross:
        raise ValueError("discount_amount cannot exceed gross line sales")
    net = (gross - discount).quantize(cents, rounding=ROUND_HALF_UP)
    discount_pct = (
        (discount / gross * Decimal("100")).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
        if gross > 0 else Decimal("0.0000")
    )
    return gross, discount, net, discount_pct
