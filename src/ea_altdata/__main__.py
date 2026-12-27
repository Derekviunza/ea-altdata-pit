"""Module entrypoint for `python -m ea_altdata`."""

from __future__ import annotations

import sys

from .cli import main

if __name__ == "__main__":
    sys.exit(main())
