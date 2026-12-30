"""Local Apple Silicon installer. Download only two pinned public ClickHouse artifacts."""
import hashlib
import os
import platform
import subprocess
import tempfile
from pathlib import Path

from .cluster import BIN, OLD

RELEASES = [
    (BIN,"26.8.75.5","3631fb036fe87de30bcc69b0ea5c8e3a81b129ed0e00710714a60f3c5ed5e7a4",
     "958157d007381832772568c3d70bec9ad476dbffefa9b216bebc28a536d65e03"),
    (OLD,"26.8.74.6","13cb36b49e31d0ee542233b5ceba4ad755828fa2b139d4e678c8bd9cdbda583b",
     "dad20789caf3989238a5cf119c6cc1816e2dab56431c4e7858fc7b818df4948c"),
]


def digest(p):
    sig=hashlib.sha256()
    with p.open("rb") as f:
        for b in iter(lambda:f.read(1024*1024), b""):
            sig.update(b)
    return sig.hexdigest()


def install(path,version,compressed,expanded):
    path.parent.mkdir(parents=True,exist_ok=True)
    if not path.exists():
        url=f"https://github.com/ClickHouse/ClickHouse/releases/download/v{version}-lts/clickhouse-macos-aarch64"
        print("Fetching",version,flush=True)
        with tempfile.TemporaryDirectory(dir=path.parent) as d:
            tmp=Path(d)/"download"
            subprocess.run(["/usr/bin/curl","--proto","=https","--proto-redir","=https","-fsSL",
                            "--retry","2","--max-time","240","-o",str(tmp),url],check=True)
            if digest(tmp)!=compressed:
                raise RuntimeError("release checksum mismatch")
            tmp.chmod(0o700)
            tmp.replace(path)
    elif path.is_symlink() or digest(path) not in (compressed,expanded):
        raise RuntimeError(f"Unexpected executable at {path}. Leaving it untouched.")
    result = subprocess.check_output([str(path),"server","--version"],text=True)
    if version not in result:
        raise RuntimeError("unexpected version")
    print(result.strip())


def main():
    if (platform.system(),platform.machine())!=("Darwin","arm64"):
        raise SystemExit("The cluster drills currently support Apple Silicon macOS only. The topology and plan commands work anywhere.")
    os.umask(0o077)
    for release in RELEASES:
        install(*release)
    return 0
