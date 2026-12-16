import gzip
import os
from tempfile import NamedTemporaryFile


class RawLander:
    def __init__(self, raw):
        self.raw = raw

    def write(self, ep, at, body, sha):
        folder = self.raw / f"endpoint={ep.name}/ingest_date={at:%Y-%m-%d}"
        if ep.kind == "realtime":
            folder /= f"ingest_hour={at:%H}"
        folder /= ep.suffix
        folder.mkdir(parents=True, exist_ok=True)
        ext = "zip" if ep.parser == "zip" else ep.parser + ".gz"
        dest = folder / f"{ep.name}_{at:%Y%m%dT%H%M%SZ}_{sha[:8]}.{ext}"
        if not dest.exists():
            with NamedTemporaryFile(dir=folder, suffix=".tmp", delete=False) as tmp:
                try:
                    tmp.write(
                        body
                        if ep.parser == "zip"
                        else gzip.compress(body, compresslevel=3, mtime=0)
                    )
                    tmp.flush()
                    os.fsync(tmp.fileno())
                    os.replace(tmp.name, dest)
                finally:
                    if os.path.exists(tmp.name):
                        os.unlink(tmp.name)
        return dest.relative_to(self.raw).as_posix()
