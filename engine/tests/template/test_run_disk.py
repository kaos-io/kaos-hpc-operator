"""The run disk of a pipeline run (PRD kaos#3183 F-07): every template takes a `run-disk` parameter, empty by
default, which the platform owns, and the developer's steps mount the run's disk only when it is set.
Run:  python -m pytest tests/ -v
"""
import copy
import json
import re
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]  # engine/
sys.path.insert(0, str(ROOT))

from kubecore import authoring, derive_tree, enhance  # noqa: E402
from kubecore.step_contract import TEMPLATE_CAP, template_bytes  # noqa: E402

BASE = yaml.safe_load((ROOT / "kubecore" / "local-dev" / "pipeline-context.yaml").read_text())


def _context():
    ctx = copy.deepcopy(BASE)
    ctx["hpc"].update(controller="serve", followerImage="registry.example/kaos-hpc-operator:v1.2.3")
    return ctx


_TOKEN = re.compile(r"""\s*(?:'(?P<text>(?:[^'\\]|\\.)*)'
    |(?P<lookup>(?:workflow|inputs)\.parameters)\['(?P<name>[^']+)'\]
    |(?P<symbol>workflow\.name|toJSON|matches|==|[?:+()]))""", re.VERBOSE)


def eval_patch(step: dict, workflow_params: dict, inputs: dict, workflow_name: str) -> dict:
    """The pod patch the workflow engine makes from a step's `podSpecPatch`: an evaluator for exactly the grammar the
    enhancer emits (string literals, `+`, the two parameter maps, `workflow.name`, `toJSON`, `==`, `matches`, `? :`).
    Raises when the text is anything else, or when the result is no patch."""
    source = step["podSpecPatch"]
    assert source.startswith("{{=") and source.endswith("}}")
    source = source[3:-2].strip()
    tokens, at = [], 0
    while at < len(source):
        found = _TOKEN.match(source, at)
        assert found, f"not in the grammar: {source[at:at + 60]!r}"
        at = found.end()
        if found["text"] is not None:
            tokens.append(("value", re.sub(r"\\(.)", r"\1", found["text"])))
        elif found["lookup"]:
            values = inputs if found["lookup"].startswith("inputs") else workflow_params
            tokens.append(("value", values[found["name"]]))
        elif found["symbol"] == "workflow.name":
            tokens.append(("value", workflow_name))
        else:
            tokens.append((found["symbol"], None))
    tokens.append(("end", None))

    def take(kind):
        assert tokens[0][0] == kind, f"expected {kind}, got {tokens[0]}"
        return tokens.pop(0)[1]

    def operand():
        if tokens[0][0] != "toJSON":
            return take("value")
        take("toJSON"), take("(")
        value = take("value")
        take(")")
        return json.dumps(value)

    def joined():
        value = operand()
        while tokens[0][0] == "+":
            take("+")
            value += operand()
        return value

    def choice():
        left = joined()
        if tokens[0][0] not in ("==", "matches"):
            return left
        operator = tokens.pop(0)[0]
        right = joined()
        # `$` is the end of the text in the workflow engine (Go); in Python it also matches before a last newline.
        holds = left == right if operator == "==" else bool(re.search(re.sub(r"\$$", r"\\Z", right), left))
        take("?")
        yes = choice()
        take(":")
        no = choice()
        return yes if holds else no

    text = choice()
    take("end")
    patch = json.loads(text)
    assert isinstance(patch, dict)
    return patch


def patch_without_disk(step: dict) -> dict:
    """The patch of a step in a run without a disk. Each input stands for itself as its tag, so a test sees which
    input each field reads."""
    tags = {p["name"]: "{{inputs.parameters.%s}}" % p["name"] for p in step["inputs"]["parameters"]}
    return eval_patch(step, {enhance.RUN_DISK_PARAM: ""}, tags, "wf-abc")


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


WITH_DISK = ("load", "train", "fixed")
INPUTS = {"cpu": "7", "mem": "25Gi", "disk": "33Gi", "gpus": "1"}


def _pipeline():
    load = authoring.step("load", kind="transform", produces=[authoring.dataset("clean")])
    fanned = authoring.step("tune", kind="evaluate", needs=[load], matrix={"lr": [1, 2]})
    authoring.step("train", kind="train", gpu=True, needs=[load, fanned], produces=[authoring.model("m")])
    authoring.step("fixed", kind="evaluate", needs=[load])


@pytest.fixture
def rendered(monkeypatch):
    """The templates of one pipeline by name: as they were just before the run-disk pass, and as released. The pass
    itself may change nothing but the patch of the steps that get the disk."""
    before = {}
    real = enhance.enhance_run_disk

    def recorded(spec, steps, ctx):
        before.update({t["name"]: copy.deepcopy(t) for t in spec["templates"]})
        real(spec, steps, ctx)
        for template in spec["templates"]:
            had = before[template["name"]]
            if template["name"] in WITH_DISK:
                had = {**had, "podSpecPatch": template["podSpecPatch"]}
            assert template == had, template["name"]
    monkeypatch.setattr(enhance, "enhance_run_disk", recorded)
    with authoring.pipeline("t") as p:
        _pipeline()
    raw = yaml.safe_load(p.wt.to_yaml())
    fixed = next(t for t in raw["spec"]["templates"] if t["name"] == "fixed")
    fixed["metadata"].setdefault("annotations", {})["platform.kubecore.io/compute-class"] = "cpu-standard"
    ctx = _context()
    ctx["promotion"] = "manual"
    wft = enhance.enhance(raw, ctx)
    return before, {t["name"]: t for t in wft["spec"]["templates"]}


def _names_the_disk(template):
    # `kaos-run-settings` is compose's older output, not the disk
    return re.search(r"kaos-run(?!-settings)|run-disk|KAOS_RUN_DISK", yaml.safe_dump(template))


def _todays_patch(step):
    text = step["podSpecPatch"]
    for name, value in INPUTS.items():
        text = text.replace("{{inputs.parameters.%s}}" % name, value)
    return yaml.safe_load(text)


@pytest.mark.parametrize("name", ["load", "train"])
def test_empty_parameter_gives_todays_patch(rendered, name):
    before, after = rendered
    today = _todays_patch(before[name])
    assert today["containers"][0]["resources"]["requests"]["cpu"] == "7"
    assert eval_patch(after[name], {"run-disk": ""}, INPUTS, "wf-abc") == today


def test_pinned_step_empty_parameter_gives_empty_patch(rendered):
    before, after = rendered
    assert "podSpecPatch" not in before["fixed"]
    assert eval_patch(after["fixed"], {"run-disk": ""}, {}, "wf-abc") == {}


@pytest.mark.parametrize("name", WITH_DISK)
def test_parameter_set_adds_disk(rendered, name):
    _, after = rendered
    without = eval_patch(after[name], {"run-disk": ""}, INPUTS, "wf-abc")
    main = {"name": "main",
            "volumeMounts": [{"name": "kaos-run", "mountPath": "/kaos-run"}],
            "env": [{"name": "KAOS_RUN_DISK", "value": "/kaos-run"},
                    {"name": "KAOS_RUN_DISK_SIZE", "value": "600Gi"},
                    {"name": "KUBECORE_CACHE_DIR", "value": "/kaos-run/cache"}]}
    if name != "fixed":
        main["resources"] = without["containers"][0]["resources"]
    assert eval_patch(after[name], {"run-disk": "600Gi"}, INPUTS, "wf-abc") == {
        "volumes": [{"name": "kaos-run", "persistentVolumeClaim": {"claimName": "wf-abc-run"}}],
        "securityContext": {"fsGroup": 2000, "fsGroupChangePolicy": "OnRootMismatch"},
        "containers": [main]}


def test_compose_gather_promote_follower_untouched(rendered):
    _, after = rendered
    platform = [n for n in after if n in ("compose-and-validate", "kaos-promote", "hpc-follower")
                or n.startswith("kaos-gather-")]
    assert sorted(platform) == ["compose-and-validate", "hpc-follower", "kaos-gather-tune", "kaos-promote"]
    for name in platform:
        assert not _names_the_disk(after[name]), name


def test_fan_out_step_untouched(rendered):
    before, after = rendered
    assert before["tune"]["podSpecPatch"] == after["tune"]["podSpecPatch"]
    assert not _names_the_disk(after["tune"]) and not _names_the_disk(after["kaos-matrix-tune"])


def test_no_double_closing_braces(rendered):
    _, after = rendered
    for name in WITH_DISK:
        patch = after[name]["podSpecPatch"]
        assert patch.endswith(" }}") and "}}" not in patch[:-2], name


@pytest.mark.parametrize("name", WITH_DISK)
@pytest.mark.parametrize("size", ['1Gi","x":"y', "{{workflow.parameters.other}}", "1Ti", "600", "0Gi", "10000Gi",
                                  "1Gi\n", " 1Gi"])
def test_hostile_size_cannot_add_keys(rendered, name, size):
    """Any value that is not a size makes no patch at all, so the workflow engine makes no pod."""
    _, after = rendered
    with pytest.raises(json.JSONDecodeError):
        eval_patch(after[name], {"run-disk": size}, INPUTS, "wf-abc")


@pytest.mark.parametrize("name", WITH_DISK)
@pytest.mark.parametrize("size", ["1Gi", "600Gi", "1000Gi", "9999Gi"])
def test_matching_sizes_accepted(rendered, name, size):
    _, after = rendered
    main = eval_patch(after[name], {"run-disk": size}, INPUTS, "wf-abc")["containers"][0]
    assert {"name": "KAOS_RUN_DISK_SIZE", "value": size} in main["env"]


def test_templates_stay_under_cap(rendered):
    _, after = rendered    # enhance() ran refuse_large_templates on them
    sizes = {name: template_bytes(after[name]) for name in WITH_DISK}
    assert all(size < TEMPLATE_CAP for size in sizes.values()), sizes


def test_patch_expression_keeps_quotes_and_backslashes():
    patch = {"a": "it's \\ \"quoted\"\n", "b": {"c": {"d": {}}}}
    assert eval_patch({"podSpecPatch": "{{= " + enhance.patch_expression(patch) + " }}"}, {}, {}, "wf-abc") == patch


def test_patch_expression_refuses_a_tag_it_does_not_know():
    with pytest.raises(enhance.EnhanceError, match="pod.name"):
        enhance.patch_expression({"a": "{{pod.name}}"})
