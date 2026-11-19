"""Schema contract: expected columns, clean names and expected types."""
from __future__ import annotations

import re
from dataclasses import dataclass
from functools import lru_cache

import yaml

from common.config import CONFIG_DIR


@dataclass(frozen=True)
class ColumnSpec:
    source: str  # name in the raw CSV, e.g. "Distance(mi)"
    name: str  # clean name, e.g. "distance_mi"
    type: str  # expected logical type: string | int | double | timestamp | boolean


@lru_cache(maxsize=1)
def load_contract() -> tuple[ColumnSpec, ...]:
    with open(CONFIG_DIR / "schema.yml", encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    return tuple(ColumnSpec(**c) for c in raw["columns"])


def normalize_name(raw: str) -> str:
    """Fallback snake_case conversion for columns that are not in the contract.

    "Distance(mi)" -> "distance_mi", "Humidity(%)" -> "humidity_pct", "Foo Bar" -> "foo_bar"
    """
    name = raw.strip().replace("%", "_pct")
    name = re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()
    return name or "col"


def rename_map(raw_columns: list[str]) -> tuple[dict[str, str], list[str], list[str]]:
    """Map raw CSV column names to clean names.

    Returns (mapping, missing, extra):
      mapping: raw name -> clean name, for every column present in the CSV
      missing: contract columns absent from the CSV
      extra:   CSV columns that are not in the contract (renamed with normalize_name)
    """
    by_source = {c.source: c.name for c in load_contract()}
    mapping: dict[str, str] = {}
    extra: list[str] = []
    for col in raw_columns:
        if col in by_source:
            mapping[col] = by_source[col]
        else:
            mapping[col] = normalize_name(col)
            extra.append(col)
    missing = [c.source for c in load_contract() if c.source not in raw_columns]

    clean = list(mapping.values())
    duplicates = {n for n in clean if clean.count(n) > 1}
    if duplicates:
        raise ValueError(f"Column names collide after normalisation: {sorted(duplicates)}")
    return mapping, missing, extra
