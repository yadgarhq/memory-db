"""`projectValidation` (memory M3, MO17 (a)): two required values with no
default, rendered as PROJECT_VALIDATION_MODE and PROJECT_VALIDATION_ORG_GRANTS,
and refused by name unless each is "counting" or "enforcing".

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


def test_the_ci_baseline_renders_counting_for_both() -> None:
    helm = shutil.which("helm")
    assert helm
    result = subprocess.run(
        [helm, "template", "memory-db", str(CHART), "-f", str(CI_VALUES)],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    env = env_of(result.stdout)
    assert env["PROJECT_VALIDATION_MODE"] == "counting"
    assert env["PROJECT_VALIDATION_ORG_GRANTS"] == "counting"


@pytest.mark.parametrize(
    ("mode", "grants"),
    [("enforcing", "enforcing"), ("enforcing", "counting"), ("counting", "enforcing")],
)
def test_each_stated_pair_renders_verbatim(mode: str, grants: str, tmp_path: Path) -> None:
    result = render(
        f'projectValidation:\n  mode: "{mode}"\n  orgGrants: "{grants}"\n', tmp_path
    )
    assert result.returncode == 0, result.stderr
    env = env_of(result.stdout)
    assert env["PROJECT_VALIDATION_MODE"] == mode
    assert env["PROJECT_VALIDATION_ORG_GRANTS"] == grants


@pytest.mark.parametrize(
    ("key", "body"),
    [
        ("mode", 'projectValidation:\n  mode: "Enforcing"\n  orgGrants: "counting"\n'),
        ("orgGrants", 'projectValidation:\n  mode: "counting"\n  orgGrants: "on"\n'),
        ("mode", 'projectValidation:\n  mode: true\n  orgGrants: "counting"\n'),
        ("orgGrants", 'projectValidation:\n  mode: "counting"\n  orgGrants: ""\n'),
    ],
)
def test_any_other_value_is_refused_naming_the_key(key: str, body: str, tmp_path: Path) -> None:
    result = render(body, tmp_path)
    assert result.returncode != 0, result.stdout
    assert f"projectValidation.{key}" in result.stderr, result.stderr


def test_an_absent_block_is_refused_naming_it(tmp_path: Path) -> None:
    result = render("projectValidation: null\n", tmp_path)
    assert result.returncode != 0, result.stdout
    assert "projectValidation" in result.stderr, result.stderr
