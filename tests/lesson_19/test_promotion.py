import subprocess

import pytest

from lessons.lesson_19 import solution
from tests.invariants.l19 import assert_deployment


def test_dirty_tree_blocks_production(tmp_path):
    subprocess.run(["git", "init", "--quiet", str(tmp_path)], check=True)
    (tmp_path / "untracked").touch()
    with pytest.raises(PermissionError):
        solution.deploy(None, "prod", root=tmp_path)
    solution.guard("prod", tmp_path, force=True)
    solution.guard("dev", tmp_path)


@pytest.mark.databricks
def test_validate_targets_and_query_dev_dashboard():
    assert_deployment(*solution.promote())
