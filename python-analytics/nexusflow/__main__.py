"""Module entrypoint for `python -m nexusflow`."""

from __future__ import annotations

import sys

from nexusflow.cli import main

if __name__ == "__main__":
    sys.exit(main())
