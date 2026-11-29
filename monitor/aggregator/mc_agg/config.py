"""Shared configuration (monitor/config.yaml)."""
from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path

import yaml

DEFAULT_CONFIG = Path(__file__).resolve().parents[2] / "config.yaml"


@dataclass
class Config:
    raw: dict
    sha256: str
    path: Path

    @property
    def root(self) -> Path:
        return Path(self.raw["data_root"])

    @property
    def agg(self) -> dict:
        return self.raw["aggregator"]

    @property
    def ages(self) -> list[float]:
        return [float(a) for a in self.raw["m1"]["ages_s"]]

    @property
    def window_ns(self) -> int:
        return int(self.raw["storage"]["file_window_s"]) * 1_000_000_000

    @property
    def clients(self) -> list[str]:
        return list(self.agg["clients"])


def load(path: str | Path | None = None) -> Config:
    p = Path(path) if path else DEFAULT_CONFIG
    data = p.read_bytes()
    return Config(raw=yaml.safe_load(data), sha256=hashlib.sha256(data).hexdigest(), path=p)
