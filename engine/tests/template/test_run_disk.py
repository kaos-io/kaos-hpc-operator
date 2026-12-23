"""The run disk of a pipeline run (PRD kaos#3183 F-07): every template takes a `run-disk` parameter, empty by
default, which the platform owns.
Run:  python -m pytest tests/ -v
"""
import copy
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]  # engine/
sys.path.insert(0, str(ROOT))

from kubecore import authoring, derive_tree, enhance  # noqa: E402

BASE = yaml.safe_load((ROOT / "kubecore" / "local-dev" / "pipeline-context.yaml").read_text())


def _context():
    ctx = copy.deepcopy(BASE)
    ctx["hpc"].update(controller="serve", followerImage="registry.example/kaos-hpc-operator:v1.2.3")
    return ctx


def _enhanced(form_data=None):
    with authoring.pipeline("t") as p:
        authoring.step("one", kind="evaluate")
    return enhance.enhance(yaml.safe_load(p.wt.to_yaml()), _context(), form_data=form_data)


def test_run_disk_parameter_added():
    parameters = _enhanced()["spec"]["arguments"]["parameters"]
    assert [p for p in parameters if p["name"] == "run-disk"] == [
        {"name": "run-disk", "value": "",
         "description": "Size of the run disk, for example 600Gi. Empty means no disk."}]


def test_run_disk_parameter_is_platform_role():
    form_data = {}
    wft = _enhanced(form_data)
    steps = enhance.step_templates(wft["spec"])
    assert enhance.form_rank(wft["spec"], steps)["run-disk"]["role"] == "platform"
    assert form_data["rank"]["run-disk"]["role"] == "platform", "with the developer's own names given too"


def test_developer_setting_named_run_disk_refused(tmp_path, monkeypatch):
    (tmp_path / "config.yaml").write_text("defaults:\n  - _self_\n  - run\n")
    (tmp_path / "run.yaml").write_text("run:\n  disk: 5Gi\n")    # the form field of run.disk is run-disk
    monkeypatch.setattr(derive_tree, "CONFIG_DIR", tmp_path)
    with pytest.raises(enhance.EnhanceError) as refused:
        _enhanced()
    assert "run-disk" in str(refused.value) and "reserved" in str(refused.value)
