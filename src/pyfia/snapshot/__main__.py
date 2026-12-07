"""Run ``python -m pyfia.snapshot``, the same as ``pyfia-snapshot``."""

import sys

from pyfia.snapshot.cli import main

sys.exit(main())
