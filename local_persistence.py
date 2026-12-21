"""Real local Linux process-crash/atomic replacement exercise.

Only one writer, same-directory temporary file, complete bytes with fsync,
atomic replace and parent directory fsync. Not a power-loss test.
"""
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def replace_file(path, data, stop=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = tempfile.NamedTemporaryFile(dir=path.parent, prefix=".pending-", delete=False)
    try:
        with tmp:
            tmp.write(data)
            tmp.flush()
            os.fsync(tmp.fileno())
        if stop == "before_replace":
            os._exit(71)
        os.replace(tmp.name, path)
        if stop == "after_replace":
            os._exit(72)
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        if os.path.exists(tmp.name):
            os.unlink(tmp.name)


def crash_trial(stage):
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "snapshot"
        replace_file(path, b"old")
        child = subprocess.run([sys.executable, str(Path(__file__).resolve()),
                                str(path), stage], capture_output=True)
        return {"stage":stage, "child_exit":child.returncode,
                "observed":path.read_bytes().decode()}


if __name__ == "__main__":
    replace_file(sys.argv[1], b"new", sys.argv[2])
