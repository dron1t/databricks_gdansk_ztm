"""Upload immutable landing files via the standalone Databricks CLI."""
from datetime import date
from pathlib import Path
DEFAULT_VOLUME = '/Volumes/workspace/ztm_raw/landing'

def upload(raw: Path, volume: str, since: date | None, dry_run: bool=False) -> dict[Path, str]:
    """Return local-to-remote paths. The optional lower bound is inclusive."""
    raise NotImplementedError

def main():
    raise NotImplementedError
if __name__ == '__main__':
    main()
