#!/usr/bin/env python3
"""CLI: validate every manifest (or paths / --survey --release).

  uv run ingest/validate_manifest.py
  uv run ingest/validate_manifest.py --survey lsst --release dp1 --table SSObject
  uv run ingest/validate_manifest.py --strict
"""

from manifest import main

if __name__ == "__main__":
    raise SystemExit(main())
