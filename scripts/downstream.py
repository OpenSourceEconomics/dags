"""Run the tests of a project that builds on dags with the dags of this checkout.

    pixi run -e py314 downstream ttsim
    pixi run -e py314 downstream pylcm

The project's `main` branch is cloned into `.downstream/` and tested in its own pixi
environment, with this checkout in front of the installed dags. If tests fail, they run
again with the installed release of dags. Only tests that pass there count against this
checkout.
"""

import argparse
import os
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).parents[1]
SOURCE = ROOT / "src"
# Exit codes of pytest for failed tests and for test files that cannot be imported.
TESTS_FAILED = (1, 2)


@dataclass(frozen=True)
class Project:
    """A project that builds on dags, and how to test it."""

    url: str
    environment: str
    tests: tuple[str, ...] = ()
    """The test files to run, all if empty."""


PROJECTS: Mapping[str, Project] = {
    "ttsim": Project(url="https://github.com/ttsim-dev/ttsim", environment="py314"),
    # The whole suite takes many hours. These tests build models, check annotations,
    # and solve and simulate a small model.
    "pylcm": Project(
        url="https://github.com/OpenSourceEconomics/pylcm",
        environment="tests-cpu",
        tests=(
            "tests/regime_building/test_create_regime_params_template.py",
            "tests/regime_building/test_regime_processing.py",
            "tests/regime_building/test_required_phase_annotations.py",
            "tests/test_analytical_solution.py",
            "tests/test_argument_annotations.py",
            "tests/test_benchmark_models_construct.py",
            "tests/test_role_annotations.py",
        ),
    ),
}


def main() -> int:
    """Test the project named on the command line; return the exit code."""
    parser = argparse.ArgumentParser(description=__doc__.partition("\n")[0])
    parser.add_argument("project", choices=PROJECTS)
    project = PROJECTS[parser.parse_args().project]
    checkout = ROOT / ".downstream" / Path(project.url).name
    shutil.rmtree(checkout, ignore_errors=True)
    subprocess.run(
        ["git", "clone", "--quiet", "--depth=1", project.url, str(checkout)], check=True
    )
    fail_if_other_dags_is_used(project, checkout)

    report = checkout / "downstream.xml"
    code = run_tests(project, checkout, report, with_checkout=True)
    if code == 0:
        return 0
    if code not in TESTS_FAILED:
        print(f"pytest stopped with exit code {code}.")
        return 1

    print("\nRunning the failed tests again with the released dags.\n", flush=True)
    report.unlink()
    run_tests(project, checkout, report, "--last-failed", with_checkout=False)
    broken = passed_tests(report)
    if broken:
        print("\nThese tests pass with the released dags, but not with this checkout:")
        print("\n".join(f"  {test}" for test in broken))
        return 1
    print("\nThese tests fail with the released dags, too.")
    return 0


def fail_if_other_dags_is_used(project: Project, checkout: Path) -> None:
    """Stop unless the project imports the dags of this checkout."""
    code = "import dags; print(dags.__file__)"
    path = run(
        project, checkout, "python", "-c", code, with_checkout=True, capture=True
    ).stdout.strip()
    if not Path(path).is_relative_to(SOURCE):
        sys.exit(f"The tests would use {path} instead of the dags in {SOURCE}.")


def run_tests(
    project: Project, checkout: Path, report: Path, *options: str, with_checkout: bool
) -> int:
    """Run the project's tests and return pytest's exit code."""
    return run(
        project,
        checkout,
        "pytest",
        "-n=4",
        "-m=not slow and not manual" if project.tests else "-v",
        f"--junitxml={report}",
        *options,
        *project.tests,
        with_checkout=with_checkout,
    ).returncode


def run(
    project: Project,
    checkout: Path,
    *command: str,
    with_checkout: bool,
    capture: bool = False,
) -> subprocess.CompletedProcess[str]:
    """Run a command in the project's pixi environment."""
    # The variables of the pixi environment that runs this script would get in the way.
    env = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(("PIXI_", "CONDA_", "PYTHON"))
    }
    if with_checkout:
        env["PYTHONPATH"] = str(SOURCE)
    return subprocess.run(
        ["pixi", "run", "--frozen", f"--environment={project.environment}", *command],
        cwd=checkout,
        env=env,
        check=capture,
        stdout=subprocess.PIPE if capture else None,
        text=True,
    )


def passed_tests(report: Path) -> tuple[str, ...]:
    """Return the names of the tests that passed according to a JUnit report."""
    return tuple(
        f"{case.get('classname')}::{case.get('name')}"
        for case in ET.parse(report).iter("testcase")  # noqa: S314 - our own file
        if not {child.tag for child in case} & {"failure", "error", "skipped"}
    )


if __name__ == "__main__":
    sys.exit(main())
