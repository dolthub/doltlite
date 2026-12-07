#!/usr/bin/env python3
import os
import sys

_TEST_DIR = os.path.dirname(os.path.abspath(__file__))
if _TEST_DIR not in sys.path:
    sys.path.insert(0, _TEST_DIR)

from lib.vc_stateful_fuzzer import *  # noqa: F401,F403
from lib.vc_stateful_fuzzer import _FixedRng, __all__  # noqa: F401
from lib.vc_stateful_fuzzer.driver import main

if __name__ == "__main__":
    sys.exit(main())
