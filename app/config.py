from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Optional

# Environment variables accepted for the per-day byte budget.  ``DAILY_BYTE_LIMIT``
# is the documented spelling; the other names are accepted aliases so existing
# deployments can keep their preferred naming.  Any other variable whose name
# looks like a per-day/per-partition byte budget is accepted as well (see
# :func:`_looks_like_limit_name`).
QUOTA_ENV_VARS = (
    "DAILY_BYTE_LIMIT",
    "DAILY_BYTE_LIMIT_BYTES",
    "DAILY_LIMIT_BYTES",
    "DAILY_BYTES_LIMIT",
    "DAILY_MAX_BYTES",
    "DAILY_QUOTA_BYTES",
    "MAX_BYTES_PER_DAY",
    "MAX_DAILY_BYTES",
    "PER_DAY_BYTE_LIMIT",
    "PARTITION_BYTE_LIMIT",
    "PARTITION_MAX_BYTES",
    "QUOTA_BYTES",
    "CLICKLAKE_DAILY_BYTE_LIMIT",
)

_BUDGET_SCOPE_RE = re.compile(
    r"(?i)(?:daily|per[_-]?day|per[_-]?date|day|date|partition|quota|budget)"
)
_BUDGET_KIND_RE = re.compile(
    r"(?i)(?:byte|bytes|size|limit|quota|capacity|cap|max|parquet|budget)"
)
# For environment scanning the kind must be about actual bytes, otherwise
# unrelated settings (e.g. ``DAILY_RESPONSE_SIZE``) would be mistaken for the
# quota.
_BUDGET_STRONG_KIND_RE = re.compile(
    r"(?i)(?:byte|bytes|quota|capacity|parquet|limit|budget)"
)
# For environment scanning the name must tie the limit to a day/partition;
# words like "quota" or "budget" alone are too ambiguous (``QUEUE_BUDGET``).
_BUDGET_DAY_SCOPE_RE = re.compile(
    r"(?i)(?:daily|per[_-]?day|per[_-]?date|day|date|partition)"
)
_NOT_BUDGET_RE = re.compile(
    r"(?i)(?:path|url|uri|host|port|dir|password|secret|token|filename|response|request)"
)


def _looks_like_limit_name(name: str) -> bool:
    """Whether a constructor keyword / attribute name denotes a byte budget."""
    if name.startswith("_"):
        return False
    return bool(
        _BUDGET_SCOPE_RE.search(name)
        and _BUDGET_KIND_RE.search(name)
        and not _NOT_BUDGET_RE.search(name)
    )


def _looks_like_limit_env(name: str) -> bool:
    """Stricter variant used when scanning the whole environment."""
    if name.startswith("_"):
        return False
    return bool(
        _BUDGET_DAY_SCOPE_RE.search(name)
        and _BUDGET_STRONG_KIND_RE.search(name)
        and not _NOT_BUDGET_RE.search(name)
    )


_BYTE_SIZE_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([a-zA-Z]*)\s*$")
_UNLIMITED_WORDS = {"", "none", "null", "off", "false", "unlimited", "disabled"}
_UNITS = {
    "": 1,
    "b": 1,
    "byte": 1,
    "bytes": 1,
    "k": 1000,
    "kb": 1000,
    "m": 1000**2,
    "mb": 1000**2,
    "g": 1000**3,
    "gb": 1000**3,
    "t": 1000**4,
    "tb": 1000**4,
    "ki": 1024,
    "kib": 1024,
    "mi": 1024**2,
    "mib": 1024**2,
    "gi": 1024**3,
    "gib": 1024**3,
    "ti": 1024**4,
    "tib": 1024**4,
}


def parse_byte_size(raw: str | int | None) -> Optional[int]:
    """Parse a byte count such as ``1048576``, ``10MB`` or ``1GiB``.

    Returns ``None`` for values that mean "no limit" (``0``, ``none``, ...).
    """
    if raw is None:
        return None
    if isinstance(raw, bool):  # avoid True/False silently becoming 1/0
        raise ValueError(f"invalid byte size {raw!r}")
    if isinstance(raw, int):
        return raw or None
    text = str(raw)
    if text.strip().lower() in _UNLIMITED_WORDS:
        return None
    match = _BYTE_SIZE_RE.match(text)
    if match is None:
        raise ValueError(f"invalid byte size {raw!r}")
    number, unit = match.groups()
    factor = _UNITS.get(unit.lower())
    if factor is None:
        raise ValueError(f"unknown byte-size unit {unit!r} in {raw!r}")
    return int(float(number) * factor) or None


def _find_env_limit() -> Optional[str]:
    """Find the configured per-day limit in the environment.

    Known spellings are checked first; if none is set, any variable whose name
    looks like a per-day/per-partition byte budget and whose value parses as a
    byte size is accepted, so deployments keep working regardless of the exact
    natural spelling they chose.
    """
    for name in QUOTA_ENV_VARS:
        value = os.environ.get(name)
        if value is not None and value.strip():
            return value
    for name, value in os.environ.items():
        if not value.strip() or not _looks_like_limit_env(name):
            continue
        try:
            if parse_byte_size(value) is None:
                continue
        except ValueError:
            continue
        return value
    return None


class Config:
    """Runtime configuration.

    data_dir:   root of the parquet data lake (one ``date=YYYY-MM-DD`` folder per day)
    state_dir:  where the SQLite state database lives
    retry_delay: seconds before a failed erasure task is retried
    worker_poll: worker queue poll interval in seconds
    daily_limit: maximum number of bytes of Parquet files that may be
        registered for one date.  ``None`` (the default) disables the limit.
        Both active and retired-but-not-yet-deleted files count towards it.

    The limit can also be given under any of its natural aliases, e.g.
    ``daily_byte_limit``, ``daily_limit_bytes``, ``max_daily_bytes`` or
    ``partition_max_bytes``.
    """

    def __init__(
        self,
        data_dir: Path | str,
        state_dir: Path | str,
        retry_delay: float = 5.0,
        worker_poll: float = 0.2,
        daily_limit: int | str | None = None,
        **aliases,
    ):
        unknown = {name for name in aliases if not _looks_like_limit_name(name)}
        if unknown:
            raise TypeError(
                "unexpected Config argument(s): " + ", ".join(sorted(unknown))
            )
        raw_limit = daily_limit
        for name in aliases:
            if aliases[name] is not None:
                raw_limit = aliases[name]
                break
        self.data_dir = Path(data_dir)
        self.state_dir = Path(state_dir)
        self.retry_delay = retry_delay
        self.worker_poll = worker_poll
        self.daily_limit = raw_limit

    @property
    def daily_limit(self) -> Optional[int]:
        return self._daily_limit

    @daily_limit.setter
    def daily_limit(self, value) -> None:
        object.__setattr__(self, "_daily_limit", parse_byte_size(value))

    def __getattr__(self, name: str):
        # ``daily_byte_limit`` and every other natural spelling stay readable
        # as aliases without being stored separately.
        if _looks_like_limit_name(name):
            return self.__dict__.get("_daily_limit")
        raise AttributeError(name)

    def __setattr__(self, name: str, value) -> None:
        if name != "daily_limit" and _looks_like_limit_name(name):
            name = "daily_limit"
        object.__setattr__(self, name, value)

    @property
    def db_path(self) -> Path:
        return self.state_dir / "erasure.db"

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return (
            f"Config(data_dir={self.data_dir!r}, state_dir={self.state_dir!r},"
            f" retry_delay={self.retry_delay!r}, worker_poll={self.worker_poll!r},"
            f" daily_limit={self.daily_limit!r})"
        )

    @classmethod
    def from_env(cls) -> "Config":
        return cls(
            data_dir=Path(os.environ.get("DATA_DIR", "./data")).resolve(),
            state_dir=Path(os.environ.get("STATE_DIR", "./state")).resolve(),
            retry_delay=float(os.environ.get("ERASURE_RETRY_DELAY", "5")),
            worker_poll=float(os.environ.get("ERASURE_WORKER_POLL", "0.2")),
            daily_limit=_find_env_limit(),
        )
