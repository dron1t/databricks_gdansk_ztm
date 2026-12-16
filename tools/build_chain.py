"""Regenerate the linear course trunk from the solved working tree.

The trunk is the single source of truth: one bootstrap commit, then two commits per
lesson (`lesson NN: task`, then `lesson NN: answer`). Public branches are pointers
into it, published by lessonctl. Rerunning this script rebuilds the whole chain, so
a change to an early lesson never requires rebasing the later ones.
"""

import argparse
import ast
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# Each lesson owns the library modules it teaches. The task commit ships them stubbed,
# the answer commit fills them in. Verified acyclic and forward-respecting: every module
# depends only on modules owned by earlier lessons.
OWNERSHIP = {
    1: ["src/ztm/lib/bronze.py"],
    2: ["src/ztm/lib/ingestion.py"],
    3: ["src/ztm/lib/observations.py"],
    4: ["src/ztm/lib/timeutil.py"],
    5: ["src/ztm/lib/nested.py"],
    6: ["src/ztm/lib/freshness.py"],
    7: ["src/ztm/lib/scd2.py"],
    8: ["src/ztm/lib/dims.py", "src/ztm/lib/facts.py"],
    9: ["src/ztm/lib/windows.py"],
    10: ["src/ztm/lib/streaming.py"],
    11: ["src/ztm/lib/watermarks.py"],
    12: ["src/ztm/lib/evolution.py", "src/ztm/lib/quality.py"],
    13: ["src/ztm/lib/snowflake.py"],
    14: ["src/ztm/lib/cdf.py"],
    15: ["src/ztm/lib/maintenance.py"],
    16: ["src/ztm/lib/cloud.py", "src/ztm/collector/uploader.py"],
    17: [],
    18: [],
    19: [],
}
LESSONS = sorted(OWNERSHIP)
SCRATCH = "_rebuild"

# Learner-facing constants are reference data, not an exercise, so they ship solved.
KEEP_SOLVED = {"constants.py", "README.md", "hints.txt", "__init__.py"}


def git(*args, **kw):
    return subprocess.run(["git", *args], cwd=ROOT, check=True, text=True, **kw)


def git_ok(*args):
    """Run git, ignoring failure. For cleanup of refs that may not exist."""
    return subprocess.run(
        ["git", *args], cwd=ROOT, check=False, text=True, capture_output=True
    ).returncode == 0


def stub_source(source: str) -> str:
    """Replace every function body with `raise NotImplementedError`, keeping the API.

    Signatures, decorators, docstrings, classes and module constants survive so the
    module still imports and pytest can collect against it. Imports left unused by the
    stubbing are dropped to keep ruff clean on the task branch.
    """
    tree = ast.parse(source)

    def stub_body(node):
        doc = ast.get_docstring(node, clean=False)
        body = [node.body[0]] if doc is not None else []
        return body + [ast.Raise(exc=ast.Name(id="NotImplementedError", ctx=ast.Load()), cause=None)]

    def walk(container):
        for node in container:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                node.body = stub_body(node)
            elif isinstance(node, ast.ClassDef):
                walk(node.body)

    walk(tree.body)

    # Drop imports whose bound names no longer appear anywhere in the stubbed tree.
    bound = {}
    for node in tree.body:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                bound[(alias.asname or alias.name).split(".")[0]] = node
    used = {
        n.id for n in ast.walk(tree) if isinstance(n, ast.Name)
    } | {
        n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            root = node
            while isinstance(root, ast.Attribute):
                root = root.value
            if isinstance(root, ast.Name):
                used.add(root.id)
    keep = []
    for node in tree.body:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            if isinstance(node, ast.ImportFrom) and node.module == "__future__":
                keep.append(node)
                continue
            node.names = [a for a in node.names if (a.asname or a.name).split(".")[0] in used]
            if node.names:
                keep.append(node)
        else:
            keep.append(node)
    tree.body = keep
    return ast.unparse(ast.fix_missing_locations(tree)) + "\n"


def lesson_paths(n):
    """Files introduced by lesson n: its exercise, its tests, its invariant helper."""
    return {
        "exercise": ROOT / f"lessons/lesson_{n:02}",
        "tests": ROOT / f"tests/lesson_{n:02}",
        "invariant": ROOT / f"tests/invariants/l{n:02}.py",
        "owned": [ROOT / p for p in OWNERSHIP[n]],
    }


def copy_from(snapshot: Path, relative: Path):
    src, dst = snapshot / relative, ROOT / relative
    dst.parent.mkdir(parents=True, exist_ok=True)
    if src.is_dir():
        shutil.copytree(src, dst, dirs_exist_ok=True)
    else:
        shutil.copy2(src, dst)


def remove(path: Path):
    if path.is_dir():
        shutil.rmtree(path)
    elif path.exists():
        path.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trunk", default="course")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory() as tmp:
        snapshot = Path(tmp) / "solved"
        # Snapshot the solved tree. Everything the chain is built from comes from here.
        shutil.copytree(
            ROOT,
            snapshot,
            ignore=shutil.ignore_patterns(
                ".git", ".venv", ".jdk21", "data", "logs", "__pycache__",
                ".pytest_cache", ".ruff_cache", ".mypy_cache", ".claude",
            ),
        )

        # Build on a fresh root. `checkout -B` keeps HEAD, which would stack a second
        # chain on top of the previous one instead of replacing it.
        git_ok("branch", "-D", SCRATCH)
        git("checkout", "--orphan", SCRATCH)

        # --- bootstrap commit: everything except per-lesson material ---
        for n in LESSONS:
            paths = lesson_paths(n)
            remove(paths["exercise"])
            remove(paths["tests"])
            remove(paths["invariant"])
            for owned in paths["owned"]:
                remove(owned)
        git("add", "-A")
        git("commit", "-q", "-m", "course: bootstrap, collector and invariants")

        for n in LESSONS:
            paths = lesson_paths(n)

            # --- task commit: brief, tests, stubbed exercise and stubbed owned modules ---
            copy_from(snapshot, paths["exercise"].relative_to(ROOT))
            copy_from(snapshot, paths["tests"].relative_to(ROOT))
            if (snapshot / paths["invariant"].relative_to(ROOT)).exists():
                copy_from(snapshot, paths["invariant"].relative_to(ROOT))
            # Owned modules are absent from the bootstrap, so restore them before stubbing:
            # the learner must see the API they have to implement, not a missing file.
            for target in [*paths["owned"], paths["exercise"] / "solution.py"]:
                rel = target.relative_to(ROOT)
                if not (snapshot / rel).exists():
                    continue
                copy_from(snapshot, rel)
                if target.name not in KEEP_SOLVED:
                    target.write_text(stub_source(target.read_text()))
            git("add", "-A")
            git("commit", "-q", "-m", f"lesson {n:02}: task")

            # --- answer commit: the real implementation, never touching tests ---
            for target in [*paths["owned"], paths["exercise"] / "solution.py"]:
                rel = target.relative_to(ROOT)
                if (snapshot / rel).exists():
                    copy_from(snapshot, rel)
            git("add", "-A")
            git("commit", "-q", "-m", f"lesson {n:02}: answer")

        # Replace the trunk with the freshly built chain.
        git("branch", "-M", args.trunk)

        # main is the bootstrap tip, as the brief specifies.
        base = subprocess.run(
            ["git", "rev-list", "--max-parents=0", args.trunk],
            cwd=ROOT, check=True, text=True, capture_output=True,
        ).stdout.strip()
        git("branch", "-f", "main", base)
        print(f"built {len(LESSONS) * 2} lesson commits on {args.trunk}")


if __name__ == "__main__":
    main()
