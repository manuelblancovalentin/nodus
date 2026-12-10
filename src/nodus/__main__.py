"""`python -m nodus`: same as the `nodus` command (bare, in a terminal, opens the panel)."""

import sys

from .cli import main

sys.exit(main())
