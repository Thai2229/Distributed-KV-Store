"""Generate kv_pb2*.py from ../proto/kv.proto into the git-ignored python/_gen directory."""
from pathlib import Path

from grpc_tools import protoc

OUT = Path(__file__).resolve().parent / "_gen"
PROTO = Path(__file__).resolve().parent.parent / "proto"


def generate() -> None:
    OUT.mkdir(exist_ok=True)
    args = ["protoc", f"-I{PROTO}", f"--python_out={OUT}", f"--grpc_python_out={OUT}", str(PROTO / "kv.proto")]
    if protoc.main(args) != 0:
        raise RuntimeError("protoc failed")


if __name__ == "__main__":
    generate()
