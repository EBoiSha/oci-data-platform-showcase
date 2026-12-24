"""Table configuration: which tables, their keys and their window."""
from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import yaml

KINDS = ("stamp", "created", "key_range", "full")
_IDENT = re.compile(r"^[A-Z][A-Z0-9_$#]{0,127}$")


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Window:
    kind: str
    column: str | None = None
    overlap_minutes: int = 0             # stamp
    days: int | None = None              # created
    keys_back: int | None = None         # key_range
    full_every_minutes: int | None = None


@dataclass(frozen=True)
class TableConfig:
    owner: str
    name: str
    key: tuple[str, ...]
    window: Window
    phase_b_batch: int = 500
    phase_b_max: int = 50_000            # most rows Phase B fetches in one cycle; the rest follows in the next cycles
    bootstrap_hours: int = 24
    bootstrap_emit: bool = True          # False: the first cycle writes the snapshot only, no changes
    enabled: bool = True                 # False: the table is skipped (status DISABLED), the source is not read

    @property
    def fqn(self) -> str:
        return f"{self.owner}.{self.name}"


def _ident(value: str, what: str) -> str:
    v = str(value).strip().upper()
    if not _IDENT.match(v):
        raise ConfigError(f"{what}: not a plain Oracle identifier: {value!r}")
    return v


def _window(raw: dict, fqn: str) -> Window:
    kind = raw.get("kind")
    if kind not in KINDS:
        raise ConfigError(f"{fqn}: window.kind must be one of {KINDS}, got {kind!r}")
    col = _ident(raw["column"], f"{fqn} window.column") if raw.get("column") else None
    w = Window(kind=kind, column=col, overlap_minutes=int(raw.get("overlap_minutes", 0)),
               days=raw.get("days"), keys_back=raw.get("keys_back"),
               full_every_minutes=raw.get("full_every_minutes"))
    if kind != "full" and not col:
        raise ConfigError(f"{fqn}: window.kind {kind} needs window.column")
    if kind == "stamp" and w.overlap_minutes < 0:
        raise ConfigError(f"{fqn}: overlap_minutes must be >= 0")
    if kind == "created" and not (isinstance(w.days, int) and w.days > 0):
        raise ConfigError(f"{fqn}: window.kind created needs days > 0")
    if kind == "key_range" and not (isinstance(w.keys_back, int) and w.keys_back > 0):
        raise ConfigError(f"{fqn}: window.kind key_range needs keys_back > 0")
    if w.full_every_minutes is not None and not (isinstance(w.full_every_minutes, int) and w.full_every_minutes > 0):
        raise ConfigError(f"{fqn}: full_every_minutes must be a positive integer")
    return w


def load(path: str | Path) -> list[TableConfig]:
    doc = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    defaults = doc.get("defaults") or {}
    out, seen = [], set()
    for raw in doc.get("tables") or []:
        owner, _, name = str(raw.get("table", "")).partition(".")
        owner, name = _ident(owner, "table owner"), _ident(name, "table name")
        fqn = f"{owner}.{name}"
        if fqn in seen:
            raise ConfigError(f"{fqn}: listed twice")
        seen.add(fqn)
        key = tuple(_ident(k, f"{fqn} key") for k in raw.get("key") or [])
        if not key:
            raise ConfigError(f"{fqn}: key is required")
        w = _window(raw.get("window") or {}, fqn)
        if w.kind == "key_range" and (len(key) != 1 or key[0] != w.column):
            raise ConfigError(f"{fqn}: key_range needs a single-column key equal to window.column")
        phase_b_max = int(raw.get("phase_b_max", defaults.get("phase_b_max", 50_000)))
        if phase_b_max <= 0:
            raise ConfigError(f"{fqn}: phase_b_max must be > 0")
        out.append(TableConfig(owner=owner, name=name, key=key, window=w,
                               phase_b_batch=int(raw.get("phase_b_batch", defaults.get("phase_b_batch", 500))),
                               phase_b_max=phase_b_max,
                               bootstrap_hours=int(raw.get("bootstrap_hours", defaults.get("bootstrap_hours", 24))),
                               bootstrap_emit=bool(raw.get("bootstrap_emit", defaults.get("bootstrap_emit", True))),
                               enabled=bool(raw.get("enabled", True))))
    if not out:
        raise ConfigError(f"{path}: no tables")
    return out
