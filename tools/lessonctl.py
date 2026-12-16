"""Author and verify the linear local course. Never push refs."""

import argparse
import ast
import os
import re
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def lint_tests():
    problems = []
    for path in sorted((ROOT / "tests").rglob("*.py")):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Constant)
                and isinstance(node.value, (float, int, complex))
                and node.value not in (0, 1)
            ):
                problems.append(f"{path}:{node.lineno} numeric literal {node.value}")
            if isinstance(node, ast.Assert) and "invariants" not in path.parts:
                problems.append(f"{path}:{node.lineno} put assertions in tests/invariants")
    if problems:
        raise SystemExit("\n".join(problems))


def chain():
    # Resolve from subjects after autosquash. Tags may still reference the old commits.
    records = git("log", "--first-parent", "--reverse", "--format=%H %s", "course").splitlines()
    pairs = {}
    for line in records[1:]:
        sha, subject = line.split(" ", 1)
        n = len(pairs) // 2 + 1
        role = "answer" if len(pairs) % 2 else "task"
        if (
            subject != f"lesson {n:02}: {role}"
            or len(git("rev-list", "--parents", "-n", "1", sha).split()) != 2
        ):
            raise SystemExit(f"Unexpected commit {line}")
        pairs[f"l{n:02}-{role}"] = sha
        if role == "answer" and git("diff", "--name-only", sha + "^", sha, "--", "tests"):
            raise SystemExit(f"Tests changed in answer {n}")
    if not pairs or len(pairs) % 2:
        raise SystemExit("Incomplete course")
    return pairs


def publish():
    for tag, sha in chain().items():
        git("tag", "-f", tag, sha)
        branch = "lesson-" + tag[1:3] + ("-answer" if tag.endswith("-answer") else "")
        git("branch", "-f", branch, tag)
        print(branch, sha[:8])


def run_tests(folder, env, paths, red=False):
    report = folder.parent / "result.xml"
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "--tb=short", f"--junitxml={report}", *paths],
        cwd=folder,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if red and result.returncode == 1 and report.exists():
        tree = ET.parse(report)
        failures = tree.findall(".//failure")
        if (
            failures
            and not tree.findall(".//error")
            and all(
                re.search(
                    "NotImplementedError|AssertionError|assert ",
                    (f.text or "") + f.get("message", ""),
                )
                for f in failures
            )
        ):
            return
    if red or result.returncode:
        raise SystemExit(
            f"Unexpected result for {paths} (exit {result.returncode})\n{result.stdout}\n{result.stderr}"
        )


def verify(number=None, quick=False):
    lint_tests()
    pairs = chain()
    env = os.environ.copy()
    env.setdefault("ZTM_DATA_ROOT", str(ROOT / "data"))
    env["ZTM_DATA_ROOT"] = str(Path(env["ZTM_DATA_ROOT"]).resolve())
    local = next((ROOT / ".jdk21").glob("**/Contents/Home/bin/java"), None)
    if local:
        env["JAVA_HOME"] = str(local.parents[1])
    for tag, sha in pairs.items():
        n = int(tag[1:3])
        if number and number != n:
            continue
        if git("rev-parse", tag) != sha:
            raise SystemExit(f"Run publish to refresh {tag}")
        print(f"Checking {tag}", flush=True)
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp) / "work"
            git("worktree", "add", "--quiet", "--detach", str(folder), tag)
            try:
                env["PYTHONPATH"] = os.pathsep.join([str(folder / "src"), str(folder)])
                lesson = f"tests/lesson_{n:02}"
                if tag.endswith("-task"):
                    run_tests(folder, env, [lesson, *(["-x"] if quick else [])], red=True)
                    if not quick:
                        run_tests(folder, env, [f"--ignore={lesson}", "tests"])
                elif quick:
                    run_tests(folder, env, ["--collect-only", "tests"])
                else:
                    run_tests(folder, env, ["tests"])
            finally:
                git("worktree", "remove", "--force", str(folder))
    if number and f"l{number:02}-task" not in pairs:
        raise SystemExit("Unknown lesson")
    if quick:
        run_tests_at_head(env)
    print("Verified", flush=True)


def run_tests_at_head(env):
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp) / "work"
        git("worktree", "add", "--quiet", "--detach", str(folder), "course")
        try:
            env["PYTHONPATH"] = os.pathsep.join([str(folder / "src"), str(folder)])
            run_tests(folder, env, ["tests"])
        finally:
            git("worktree", "remove", "--force", str(folder))


def new(n, title):
    if git("branch", "--show-current") != "course" or git("status", "--porcelain"):
        raise SystemExit("Start on a clean course branch")
    if n != len(chain()) // 2 + 1:
        raise SystemExit("Use the next lesson number")
    lesson = f"lesson_{n:02}"
    directory = ROOT / "lessons" / lesson
    tests = ROOT / "tests" / lesson
    directory.mkdir()
    tests.mkdir()
    (directory / "README.md").write_text(
        f"# {title}\n\n30 minutes. Replace the example contract and solve it.\n"
    )
    (directory / "hints.txt").write_text("Inspect the input schema first.\n")
    (tests / "test_solution.py").write_text(
        f"from lessons.{lesson}.solution import run\nfrom tests.invariants.determinism import assert_recompute_agrees\n\ndef test_identity(spark):\n    df=spark.range(0)\n    assert_recompute_agrees(df,run(df))\n"
    )
    for role, body in (("task", "raise NotImplementedError"), ("answer", "return df")):
        (directory / "solution.py").write_text(f"def run(df):\n    {body}\n")
        git("add", str(directory), str(tests))
        git("commit", "-m", f"lesson {n:02}: {role}")
        git("tag", f"l{n:02}-{role}")


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ["lint", "lint-tests", "publish"]:
        sub.add_parser(action)
    check = sub.add_parser("verify")
    check.add_argument("number", type=int, nargs="?")
    check.add_argument(
        "--quick",
        action="store_true",
        help="Red smoke, answer collection and full course tip suite",
    )
    for action in ["lesson", "answer", "hint", "new"]:
        cmd = sub.add_parser(action)
        cmd.add_argument("number", type=int)
        if action == "new":
            cmd.add_argument("--title", required=True)
    args = parser.parse_args()
    action = args.action
    if action == "lint-tests":
        lint_tests()
    elif action == "lint":
        lint_tests()
        chain()
    elif action == "publish":
        publish()
    elif action == "verify":
        verify(args.number, args.quick)
    elif action == "new":
        new(args.number, args.title)
    else:
        n = f"{args.number:02}"
        if action == "lesson":
            git("switch", f"lesson-{n}")
        elif action == "answer":
            subprocess.run(["git", "diff", f"lesson-{n}..lesson-{n}-answer"], check=True)
        else:
            hints = git("show", f"lesson-{n}:lessons/lesson_{n}/hints.txt").splitlines()
            state = ROOT / "logs" / f"hint_{n}"
            state.parent.mkdir(exist_ok=True)
            index = int(state.read_text()) if state.exists() else 0
            print(hints[min(index, len(hints) - 1)])
            state.write_text(str(index + 1))


if __name__ == "__main__":
    main()
