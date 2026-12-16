"""CLI-only Databricks client. Authentication stays in the CLI profile."""
from ztm.config import ROOT
BUNDLE = ROOT / 'databricks'

class Workspace:

    def __init__(self):
        raise NotImplementedError

    def cli(self, *args):
        raise NotImplementedError

    def json(self, *args):
        raise NotImplementedError

    def deploy(self, target='dev', force=False):
        raise NotImplementedError

    def sql(self, statement):
        raise NotImplementedError

    def wait(self, fetch, terminal, cancel):
        """Bounded polling for CLI operations with no synchronous waiter."""
        raise NotImplementedError
