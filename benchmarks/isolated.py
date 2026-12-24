import shutil
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def server(directory, *, persistent=True):
    binary = shutil.which("redis-server")
    if not binary:
        raise RuntimeError("redis-server is required")
    path = Path(directory) / "redis.sock"
    path.unlink(missing_ok=True)
    proc = subprocess.Popen(
        [
            binary,
            "--port",
            "0",
            "--unixsocket",
            str(path),
            "--dir",
            directory,
            "--save",
            "",
            "--appendonly",
            "yes" if persistent else "no",
            "--appendfsync",
            "always",
        ],
        stdout=subprocess.DEVNULL,
    )
    try:
        for _ in range(200):
            if path.exists():
                break
            assert proc.poll() is None
            time.sleep(0.01)
        assert path.exists()
        yield str(path), proc
    finally:
        proc.terminate()
        proc.wait(timeout=5)
