"""THE NETWORKPOLICY ON THE CNPG INSTANCE PODS (yaadgaar 1174).

`memory-db-ingress` selects `app: memory-db`. The instance pod CloudNativePG creates
carries no `app` label (its labels are `cnpg.io/cluster`, `cnpg.io/podRole=instance`
and `app.kubernetes.io/name=postgresql`), so no policy selected it and any pod in
the cluster reached PostgreSQL on 5432.

THE POLICY UNDER TEST selects the instance pods by `cnpg.io/cluster` and admits
exactly:
  1. namespace `cnpg-system` on TCP 8000 and 5432: the operator dials the instance
     manager's status port (8000) and PostgreSQL (5432). A policy that omits either
     cuts the operator off its instance. This mirrors `yadgarhq/platform`
     `scripts/tests/test_preflight.py`
     `test_no_policy_this_chart_renders_cuts_the_operator_off_an_instance_pod`.
  2. this chart's own pods (`app: memory-db`) on 5432.
  3. the instance pods themselves on 5432, for streaming replication.

Metrics (9187) are NOT admitted: this chart renders no PodMonitor and sets no
`enablePodMonitor`, so nothing here scrapes that port.

Run: python3 -m pytest scripts/tests/ -q
"""

from __future__ import annotations

from test_render_checks import (
    CHART,
    CHART_NAME,
    CNPG_API_VERSIONS,
    DATABASE_TOGGLE_ON,
    objects,
    render,
)

OPERATOR_NAMESPACE = "cnpg-system"
NAMESPACE_LABEL = "kubernetes.io/metadata.name"


def policies(stdout: str) -> list[dict]:
    return [o for o in objects(stdout) if o["kind"] == "NetworkPolicy"]


def instance_policy(rendered: list[dict]) -> dict:
    """The one policy whose podSelector names a CNPG cluster."""
    found = [
        p
        for p in rendered
        if "cnpg.io/cluster" in p["spec"].get("podSelector", {}).get("matchLabels", {})
    ]
    assert len(found) == 1, f"expected exactly one instance policy, found {len(found)}"
    return found[0]


def admitted(policy: dict) -> set[tuple[str, int]]:
    """Every (source, port) pair the policy admits, as a set, so 'nothing else' is checkable."""
    pairs: set[tuple[str, int]] = set()
    for rule in policy["spec"]["ingress"]:
        ports = [(p["protocol"], p["port"]) for p in rule["ports"]]
        for source in rule["from"]:
            assert len(source) == 1, f"a source mixing selectors is an AND, not expected: {source}"
            if "namespaceSelector" in source:
                labels = source["namespaceSelector"]["matchLabels"]
                assert set(labels) == {NAMESPACE_LABEL}, labels
                name = f"ns:{labels[NAMESPACE_LABEL]}"
            else:
                labels = source["podSelector"]["matchLabels"]
                name = "pod:" + ",".join(f"{k}={v}" for k, v in sorted(labels.items()))
            for protocol, port in ports:
                assert protocol == "TCP"
                pairs.add((name, port))
    return pairs


def test_the_default_render_has_no_instance_policy():
    result = render(CHART)
    assert result.returncode == 0, result.stderr
    assert policies(result.stdout) == []


def test_the_instance_policy_admits_the_operator_the_app_and_the_replicas_and_nothing_else():
    result = render(CHART, *DATABASE_TOGGLE_ON, *CNPG_API_VERSIONS)
    assert result.returncode == 0, result.stderr
    policy = instance_policy(policies(result.stdout))

    assert policy["spec"]["policyTypes"] == ["Ingress"]
    cluster = f"{CHART_NAME}-pg"
    assert policy["spec"]["podSelector"] == {"matchLabels": {"cnpg.io/cluster": cluster}}
    assert admitted(policy) == {
        (f"ns:{OPERATOR_NAMESPACE}", 8000),
        (f"ns:{OPERATOR_NAMESPACE}", 5432),
        (f"pod:app={CHART_NAME}", 5432),
        (f"pod:cnpg.io/cluster={cluster}", 5432),
    }
