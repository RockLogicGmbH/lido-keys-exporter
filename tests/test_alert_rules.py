from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
RULES = ROOT / "grafana" / "provisioning" / "alerting" / "lido-keys-exporter.yml"
RUNBOOK_PLACEHOLDER = "${LKE_EXIT_RUNBOOK_URL}"
RUNBOOK_RULES = {
    "lke-exit-request-not-handled",
    "lke-exit-request-overdue",
    "lke-exit-request-deadline",
    "lke-triggered-exit",
}


def _rules() -> dict[str, dict]:
    doc = yaml.safe_load(RULES.read_text())
    return {rule["uid"]: rule for group in doc["groups"] for rule in group["rules"]}


def test_runbook_url_only_on_exit_rules():
    with_runbook = {uid for uid, rule in _rules().items() if "runbook_url" in rule["annotations"]}
    assert with_runbook == RUNBOOK_RULES
    for uid in RUNBOOK_RULES:
        assert _rules()[uid]["annotations"]["runbook_url"] == RUNBOOK_PLACEHOLDER


def test_runbook_url_lines_can_be_removed():
    # The grafana entrypoint deletes every line with the placeholder when no URL is set,
    # so the placeholder must sit alone on its annotation line.
    lines = [line for line in RULES.read_text().splitlines() if RUNBOOK_PLACEHOLDER in line]
    assert lines and all(line.strip() == f'runbook_url: "{RUNBOOK_PLACEHOLDER}"' for line in lines)
    rendered = "\n".join(line for line in RULES.read_text().splitlines() if RUNBOOK_PLACEHOLDER not in line)
    for group in yaml.safe_load(rendered)["groups"]:
        for rule in group["rules"]:
            assert "runbook_url" not in rule["annotations"]


def test_entrypoint_renders_every_placeholder():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    grafana = compose["services"]["grafana"]
    script = grafana["entrypoint"][-1]
    text = RULES.read_text()
    body = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
    names = {part.split("}")[0] for part in body.split("${")[1:]}
    assert "LKE_EXIT_RUNBOOK_URL" in names
    for name in names:
        assert name in grafana["environment"]
        assert "{%s}" % name in script
