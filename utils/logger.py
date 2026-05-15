"""Four-stream logging: system, error, trade, gap.

Each stream uses size-based rotation so no single log file grows unbounded.
Total disk budget per stream = max_bytes * (backup_count + 1).

  gap.log    — every tick (~2 k lines/sec) → 5 MB × 3 files = 15 MB max
  system.log — INFO from all modules       → 5 MB × 3 files = 15 MB max
  error.log  — WARNING+                   → 2 MB × 5 files = 12 MB max
  trade.log  — signals + orders           → 2 MB × 5 files = 12 MB max
"""
import logging
import os
from logging.handlers import RotatingFileHandler

_MB = 1024 * 1024


def setup_logging(log_dir: str, level: int = logging.INFO) -> None:
    os.makedirs(log_dir, exist_ok=True)

    fmt = logging.Formatter(
        "%(asctime)s.%(msecs)03d %(levelname)-7s %(name)-10s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    def make_handler(filename: str, file_level: int,
                     max_mb: int = 5, backups: int = 3) -> RotatingFileHandler:
        h = RotatingFileHandler(
            os.path.join(log_dir, filename),
            maxBytes=max_mb * _MB,
            backupCount=backups,
            encoding="utf-8",
        )
        h.setFormatter(fmt)
        h.setLevel(file_level)
        return h

    # Root logger → system.log (INFO+) + error.log (WARNING+)
    root = logging.getLogger()
    root.setLevel(level)
    root.handlers.clear()
    root.addHandler(make_handler("system.log", logging.INFO,  max_mb=5, backups=3))
    root.addHandler(make_handler("error.log",  logging.WARNING, max_mb=2, backups=5))

    # Trade logger — signals, order open/close
    trade = logging.getLogger("trade")
    trade.setLevel(logging.INFO)
    trade.propagate = False
    trade.handlers.clear()
    trade.addHandler(make_handler("trade.log", logging.INFO, max_mb=2, backups=5))

    # Gap logger — every gap snapshot (high-volume)
    gap = logging.getLogger("gap")
    gap.setLevel(logging.INFO)
    gap.propagate = False
    gap.handlers.clear()
    gap.addHandler(make_handler("gap.log", logging.INFO, max_mb=5, backups=3))

    # Quieter third-party libraries
    logging.getLogger("telegram").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("asyncio").setLevel(logging.WARNING)
