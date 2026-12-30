"""`retention.claimDays` and `retention.tombstoneDays`, declared OPTIONAL (plan M21,
ADR-1851 step 1; ADR-1721, ADR-1841).

The block is in the schema so the parent chart can set both keys. Neither is
`required`, `values.yaml` ships no default, and a key that is absent renders no
variable, so the binary starts no sweep for it. Step 3 makes both required.

Assertions name the key, never helm's own sentence, which differs across helm
releases (see `test_values_schema.py`).
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

CHART = Path(__file__).resolve().parents[2] / "chart"
CI_VALUES = CHART / "ci" / "values.yaml"


def render(*arguments: str) -> subprocess.CompletedProcess[str]:
    binary = shutil.which("helm")
    assert binary, "helm is not on PATH; this suite renders the chart (ADR-0650)"
    return subprocess.run(
        [binary, "template", "ret", str(CHART), "-f", str(CI_VALUES), *arguments],
        capture_output=True,
        text=True,
    )


def env_of(manifest: str) -> dict[str, str]:
    """Container env of the Deployment, as name -> value."""
    for doc in yaml.safe_load_all(manifest):
        if doc and doc.get("kind") == "Deployment":
            container = doc["spec"]["template"]["spec"]["containers"][0]
            return {e["name"]: e.get("value") for e in container["env"] if "value" in e}
    raise AssertionError("no Deployment rendered")


def test_a_render_without_either_key_succeeds_and_sets_no_variable() -> None:
    result = render()
    assert result.returncode == 0, result.stderr
    env = env_of(result.stdout)
    assert "RETENTION_CLAIM_DAYS" not in env
    assert "RETENTION_TOMBSTONE_DAYS" not in env


def test_an_empty_retention_block_renders_as_no_block(tmp_path: Path) -> None:
    values = tmp_path / "empty-retention.yaml"
    values.write_text("retention: {}\n")
    empty = render("-f", str(values))
    assert empty.returncode == 0, empty.stderr
    assert empty.stdout == render().stdout


def test_both_keys_render_their_variables() -> None:
    result = render("--set", "retention.claimDays=30", "--set", "retention.tombstoneDays=45")
    assert result.returncode == 0, result.stderr
    env = env_of(result.stdout)
    assert env["RETENTION_CLAIM_DAYS"] == "30"
    assert env["RETENTION_TOMBSTONE_DAYS"] == "45"


def test_one_key_renders_only_its_own_variable() -> None:
    result = render("--set", "retention.tombstoneDays=30")
    assert result.returncode == 0, result.stderr
    env = env_of(result.stdout)
    assert env["RETENTION_TOMBSTONE_DAYS"] == "30"
    assert "RETENTION_CLAIM_DAYS" not in env


@pytest.mark.parametrize("days", ["1", "3650"])
def test_the_tombstone_bounds_render(days: str) -> None:
    result = render("--set", f"retention.tombstoneDays={days}")
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("days", ["2", "3650"])
def test_the_claim_bounds_render(days: str) -> None:
    result = render("--set", f"retention.claimDays={days}")
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("bad", ["0", "-1", "3651"])
def test_a_tombstone_value_outside_the_bound_is_refused_naming_it(bad: str) -> None:
    result = render("--set", f"retention.tombstoneDays={bad}")
    assert result.returncode != 0
    assert "tombstoneDays" in result.stderr, result.stderr


@pytest.mark.parametrize("bad", ["0", "1", "3651"])
def test_a_claim_value_outside_the_bound_is_refused_naming_it(bad: str) -> None:
    result = render("--set", f"retention.claimDays={bad}")
    assert result.returncode != 0
    assert "claimDays" in result.stderr, result.stderr


@pytest.mark.parametrize("key", ["claimDays", "tombstoneDays"])
def test_a_string_is_refused_naming_the_key(key: str) -> None:
    result = render("--set-string", f"retention.{key}=thirty")
    assert result.returncode != 0
    assert key in result.stderr, result.stderr


def test_a_typo_under_retention_is_refused_naming_it() -> None:
    result = render("--set", "retention.tombstoneDay=30")
    assert result.returncode != 0
    assert "tombstoneDay" in result.stderr, result.stderr
