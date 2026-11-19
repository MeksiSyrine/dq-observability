"""Project configuration loading."""
from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

import yaml

# Project root: /app inside the container, the repo root otherwise. Can be overridden for tests.
PROJECT_ROOT = Path(os.getenv("DQ_ROOT", Path(__file__).resolve().parents[2]))
CONFIG_DIR = PROJECT_ROOT / "config"


@lru_cache(maxsize=1)
def load_settings() -> dict:
    """Return the content of config/settings.yml."""
    with open(CONFIG_DIR / "settings.yml", encoding="utf-8") as f:
        return yaml.safe_load(f)


def path_from_settings(key: str) -> Path:
    """Resolve a path declared under `paths:` in settings.yml against the project root."""
    return PROJECT_ROOT / load_settings()["paths"][key]
