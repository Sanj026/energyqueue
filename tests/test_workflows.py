"""Deployment policy checks. Never invoke real cloud tools in these tests."""

import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_only_manual_workflow_can_deploy():
    workflows = ROOT / ".github/workflows"
    for path in workflows.glob("*.y*ml"):
        source = path.read_text()
        workflow = yaml.load(source, Loader=yaml.BaseLoader)
        if path.name == "aws.yml":
            assert set(workflow["on"]) == {"workflow_dispatch"}
            confirm = workflow["on"]["workflow_dispatch"]["inputs"]["confirm"]
            assert confirm["default"] == "false"
            job = workflow["jobs"]["benchmark"]
            assert job["environment"] == "aws-benchmark"
            assert "inputs.confirm" in job["if"]
            assert "github.ref == 'refs/heads/main'" in job["if"]
        else:
            for forbidden in (
                "id-token:",
                "configure-aws-credentials",
                "aws/run.sh",
                "terraform apply",
                "terraform destroy",
            ):
                assert forbidden not in source
    assert (workflows / "aws.yml").exists()


@pytest.mark.parametrize(
    "event,ref,attempt,confirm",
    [
        ("push", "main", "1", "true"),
        ("pull_request", "main", "1", "true"),
        ("schedule", "main", "1", "true"),
        ("workflow_dispatch", "feature", "1", "true"),
        ("workflow_dispatch", "main", "2", "true"),
        ("workflow_dispatch", "main", "1", "false"),
    ],
)
def test_script_rejects_unapproved_runs(tmp_path, event, ref, attempt, confirm):
    result = subprocess.run(
        ["/bin/bash", str(ROOT / "deploy/aws/run.sh")],
        env={
            "PATH": str(tmp_path),
            "GITHUB_ACTIONS": "true",
            "GITHUB_EVENT_NAME": event,
            "GITHUB_REF": f"refs/heads/{ref}",
            "GITHUB_RUN_ATTEMPT": attempt,
            "EQ_CONFIRMED": confirm,
        },
        check=False,
        text=True,
        capture_output=True,
    )
    assert result.returncode == 1
    assert "Refusing AWS deployment" in result.stderr
