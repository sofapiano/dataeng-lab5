"""Замер пика памяти внутри контейнера. Только стандартная библиотека.

Три независимые оценки:
  * cgroup peak   — пик глазами ядра (именно с ним сравнивается OOM-killer);
  * sampled       — максимум мгновенных значений memory.current (шаг 50 мс);
  * process rss   — resource.getrusage(RUSAGE_SELF).ru_maxrss.

В cgroup v2 пик доступен с Linux 5.19 (memory.peak), в v1 — memory.max_usage_in_bytes.
"""

from __future__ import annotations

import threading
from pathlib import Path

try:
    import resource  # только Linux/macOS; на Windows модуля нет
except ImportError:
    resource = None

_CG_CURRENT = ("/sys/fs/cgroup/memory.current",
               "/sys/fs/cgroup/memory/memory.usage_in_bytes")
_CG_PEAK = ("/sys/fs/cgroup/memory.peak",
            "/sys/fs/cgroup/memory/memory.max_usage_in_bytes")


def _read_int(paths) -> int | None:
    for p in paths:
        try:
            return int(Path(p).read_text().strip())
        except (OSError, ValueError):
            continue
    return None


class PeakMemory(threading.Thread):
    """Фоновый сэмплер memory.current, помнит максимум."""

    def __init__(self, interval: float = 0.05):
        super().__init__(daemon=True)
        self.interval = interval
        self.peak = 0
        self._done = threading.Event()

    def run(self):
        while not self._done.is_set():
            cur = _read_int(_CG_CURRENT)
            if cur:
                self.peak = max(self.peak, cur)
            self._done.wait(self.interval)

    def stop(self):
        self._done.set()
        self.join(timeout=2)


def suggest_limits(p_mib: float) -> tuple[int, int]:
    """limit = ceil(1.25*P до 64Mi), request = ceil(0.7*P до 32Mi)."""
    limit = int(-(-p_mib * 1.25 // 64) * 64)
    request = int(-(-p_mib * 0.7 // 32) * 32)
    return max(limit, 64), max(request, 32)


def report_peak(sampled_bytes: int = 0, log=print) -> dict:
    out = {}
    cg = _read_int(_CG_PEAK)
    if cg is not None:
        out["cgroup_peak_mib"] = round(cg / 2**20, 1)
    if sampled_bytes:
        out["sampled_mib"] = round(sampled_bytes / 2**20, 1)
    if resource is not None:
        out["rss_mib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)
    p = max(out.values()) if out else 0.0
    out["P_mib"] = round(p, 1)
    log("  ЗАМЕР ПАМЯТИ:")
    for k, v in out.items():
        log(f"    {k:<18} {v}")
    limit, request = suggest_limits(p)
    log(f"  ФОРМУЛА: limit=ceil(1.25*P до 64Mi)={limit}Mi, "
        f"request=ceil(0.7*P до 32Mi)={request}Mi")
    out["suggested_limit_mi"] = limit
    out["suggested_request_mi"] = request
    return out