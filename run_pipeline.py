"""Convenience launcher so the CLI works on any OS without setting PYTHONPATH.

    python run_pipeline.py run --date 2026-12-01 --offline
    python run_pipeline.py backfill --start 2026-12-01 --end 2026-12-07 --offline
    python run_pipeline.py report
    python run_pipeline.py contracts check --now 2026-12-08T06:00:00+05:30
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from aq_pipeline.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
