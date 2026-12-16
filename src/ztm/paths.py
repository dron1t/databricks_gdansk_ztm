from dataclasses import dataclass, field
from pathlib import Path

from ztm.config import Settings


@dataclass(frozen=True)
class LakePaths:
    root: Path = field(default_factory=lambda: Settings().data_root)

    def raw(self, endpoint=None):
        return self.root / "raw" / (f"endpoint={endpoint}" if endpoint else "")

    def bronze(self, table):
        return self.root / "bronze" / table

    def silver(self, table):
        return self.root / "silver" / table

    def gold(self, table, model="star"):
        if model not in ("star", "snow"):
            raise ValueError(model)
        return self.root / f"gold_{model}" / table

    def checkpoint(self, stream):
        return self.root / "_checkpoints" / stream

    def quarantine(self, table):
        return self.root / "_quarantine" / table
