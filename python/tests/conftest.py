import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

if not (ROOT / "_gen" / "kv_pb2_grpc.py").exists():
    import gen_stubs

    gen_stubs.generate()
