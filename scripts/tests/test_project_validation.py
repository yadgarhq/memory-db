"""`projectValidation` (memory M3, MO17 (a)): `orgGrants` is required with no
default, rendered as PROJECT_VALIDATION_ORG_GRANTS, and refused by name unless
it is "counting" or "enforcing". `mode` is deprecated and ignored (ADR-1894,
yaadgaar #1170): the schema accepts it, nothing renders it.

Every render starts from `chart/ci/values.yaml`, as the shared gates do, and
overrides `projectValidation` alone.

Run: python3 -m pytest scripts/tests/ -q
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
CHART = REPO / "chart"
CI_VALUES = CHART / "ci" / "values.yaml"


def render(body: str, tmp_path: Path) -> subprocess.CompletedProcess[str]:
    helm = shutil.which("helm")
    assert helm, "helm is required (ADR-0650): these tests assert what the chart renders"
    values = tmp_path / "values.yaml"
    values.write_text(body)
    return subprocess.run(
        [helm, "template", "memory-db", str(CHART), "-f", str(CI_VALUES), "-f", str(values)],
        capture_output=True,
        text=True,
    )


def env_of(rendered: str) -> dict[str, str]:
    for doc in yaml.safe_load_all(rendered):
        if doc and doc.get("kind") == "Deployment":
            container = doc["spec"]["template"]["spec"]["containers"][0]
            return {e["name"]: e.get("value") for e in container.get("env", [])}
    raise AssertionError("no Deployment rendered")


def test_the_ci_baseline_renders_counting_and_no_mode() -> None:
    helm = shutil.which("helm")
    assert helm
    result = subprocess.run(
        [helm, "template", "memory-db", str(CHART), "-f", str(CI_VALUES)],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    env = env_of(result.stdout)
    assert env["PROJECT_VALIDATION_ORG_GRANTS"] == "counting"
    assert "PROJECT_VALIDATION_MODE" not in env


@pytest.mark.parametrize("grants", ["enforcing", "counting"])
def test_each_stated_value_renders_verbatim(grants: str, tmp_path: Path) -> None:
    result = render(f'projectValidation:\n  orgGrants: "{grants}"\n', tmp_path)
    assert result.returncode == 0, result.stderr
    assert env_of(result.stdout)["PROJECT_VALIDATION_ORG_GRANTS"] == grants


@pytest.mark.parametrize("mode", ['"enforcing"', '"counting"', '"Enforcing"', "true", '""'])
def test_a_stated_mode_is_accepted_and_never_rendered(mode: str, tmp_path: Path) -> None:
    """ADR-1851 step 1: a parent that still sets `mode` must render. Any value,
    even one the old check refused, is ignored."""
    result = render(
        f'projectValidation:\n  mode: {mode}\n  orgGrants: "enforcing"\n', tmp_path
    )
    assert result.returncode == 0, result.stderr
    env = env_of(result.stdout)
    assert "PROJECT_VALIDATION_MODE" not in env
    assert env["PROJECT_VALIDATION_ORG_GRANTS"] == "enforcing"


@pytest.mark.parametrize("value", ['"on"', '""', "true", '"Enforcing"'])
def test_any_other_org_grants_is_refused_naming_the_key(value: str, tmp_path: Path) -> None:
    result = render(f"projectValidation:\n  orgGrants: {value}\n", tmp_path)
    assert result.returncode != 0, result.stdout
    assert "projectValidation.orgGrants" in result.stderr, result.stderr


def test_an_absent_org_grants_is_refused_naming_the_key(tmp_path: Path) -> None:
    result = render('projectValidation:\n  mode: "enforcing"\n  orgGrants: null\n', tmp_path)
    assert result.returncode != 0, result.stdout
    assert "orgGrants" in result.stderr, result.stderr


def test_an_absent_block_is_refused_naming_it(tmp_path: Path) -> None:
    result = render("projectValidation: null\n", tmp_path)
    assert result.returncode != 0, result.stdout
    assert "projectValidation" in result.stderr, result.stderr
