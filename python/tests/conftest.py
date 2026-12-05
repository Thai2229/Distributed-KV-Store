import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import gen_stubs

gen_stubs.generate()  # always: it is cheap, and stale stubs must not pass tests
