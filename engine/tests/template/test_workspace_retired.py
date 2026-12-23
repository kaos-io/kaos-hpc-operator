"""The workspace disk is retired (PRD kaos#3183 F-09, AC-21): it was a workflow-level disk, left behind when a run
failed. A pipeline that asks for one, by the old annotation or by volumeClaimTemplates, fails the build.
Run:  python -m pytest tests/ -v
"""
import copy
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]  # engine/
sys.path.insert(0, str(ROOT))

from kubecore import authoring, enhance  # noqa: E402

BASE = yaml.safe_load((ROOT / "kubecore" / "local-dev" / "pipeline-context.yaml").read_text())
ANNOTATION = "platform.kubecore.io/workspace"


def _raw():
    with authoring.pipeline("t") as p:
        authoring.step("one", kind="evaluate")
    return yaml.safe_load(p.wt.to_yaml())


def _enhance(wft):
    ctx = copy.deepcopy(BASE)
    ctx["hpc"].update(controller="serve", followerImage="registry.example/kaos-hpc-operator:v1.2.3")
    return enhance.enhance(wft, ctx)


def test_workspace_annotation_refused():
    wft = _raw()
    step = next(t for t in wft["spec"]["templates"] if t["name"] == "one")
    step.setdefault("metadata", {}).setdefault("annotations", {})[ANNOTATION] = "50Gi"
    with pytest.raises(enhance.EnhanceError) as refused:
        _enhance(wft)
    message = str(refused.value)
    assert "step 'one'" in message and ANNOTATION in message and "run disk" in message
    assert "left behind after a failed run" in message
    assert "unknown" not in message


def test_raw_volume_claim_templates_refused():
    wft = _raw()
    wft["spec"]["volumeClaimTemplates"] = [{
        "metadata": {"name": "scratch"},
        "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "50Gi"}}},
    }]
    with pytest.raises(enhance.EnhanceError) as refused:
        _enhance(wft)
    message = str(refused.value)
    assert "volumeClaimTemplates" in message
    assert "Workflow-level disks are not supported" in message and "run disk" in message


def test_pipeline_without_them_unchanged():
    spec = _enhance(_raw())["spec"]
    assert "volumeClaimTemplates" not in spec
    step = next(t for t in spec["templates"] if t["name"] == "one")
    assert [m["mountPath"] for m in step["container"]["volumeMounts"] if m["name"] == "dshm"] == ["/dev/shm"]
    assert "/workspace" not in [m["mountPath"] for m in step["container"]["volumeMounts"]]
    assert "workspace" not in [v["name"] for v in step.get("volumes", [])]
