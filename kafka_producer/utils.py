
from __future__ import annotations

import json
import random
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def ensure_parent_dir(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)


def serialize_json(data: dict[str, Any]) -> str:
    return json.dumps(
        data,
        sort_keys=True,
        separators=(",", ":")
    )


def validate_json_payload(payload: dict[str, Any]) -> bool:
    try:
        json.dumps(payload)
        return True
    except (TypeError, ValueError):
        return False

# customer_id = generate_id("CUST", 25, width=25)  CUST000025 CUST + 4TIMES0 + 25
def generate_id(
    prefix: str,
    index: int,
    width: int = 6
) -> str:
    return f"{prefix}{index:0{width}d}"


def clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def weighted_choice(options: list[tuple[Any, float]]) -> Any:
    if not options:
        raise ValueError("Options cannot be empty")

    if any(weight < 0 for _, weight in options):
        raise ValueError("Weights cannot be negative")

    total = sum(weight for _, weight in options)

    if total <= 0:
        raise ValueError("Total weight must be positive")

    rand = random.uniform(0, total)
    cumulative = 0.0

    for option, weight in options:
        cumulative += weight

        if rand <= cumulative:
            return option

    return options[-1][0]
