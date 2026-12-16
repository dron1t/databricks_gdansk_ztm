from pathlib import Path

import yaml
from pydantic_settings import BaseSettings, SettingsConfigDict

ROOT = Path(__file__).resolve().parents[2]


def config(name):
    with (ROOT / "config" / f"{name}.yaml").open() as stream:
        return yaml.safe_load(stream)


_defaults = config("default")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="ZTM_")
    data_root: Path = ROOT / _defaults["data_root"]
    tz: str = _defaults["tz"]
    spark: dict[str, str] = _defaults["spark"]
    contact: str = ""
