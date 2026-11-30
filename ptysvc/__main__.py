"""Run the control service: ``python -m ptysvc --home ... --port ...``."""

import sys

from . import control

if __name__ == "__main__":
    sys.exit(control.main(sys.argv[1:]))
