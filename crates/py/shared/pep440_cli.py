"""`pep440_cli.py <cargo version>` prints its PEP 440 spelling, for the CI's
shell scripts (publish-pypi.sh), so that `pep440.py` stays the one
implementation."""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pep440 import pep440  # noqa: E402

print(pep440(sys.argv[1]))
