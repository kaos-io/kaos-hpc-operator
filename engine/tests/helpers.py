"""Helpers the engine tests share: running the runner in a subprocess (the way CI runs it), and reading what
the enhancer writes."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import yaml

from kubecore import enhance
from paths import APP, ENGINE

RAW = Path("out") / "raw-workflow-template.yaml"


def copy_app(dest: Path) -> Path:
    """A fresh copy of the fixture app (pipeline.py, config/, pyproject.toml) to mutate."""
    shutil.copytree(APP, dest, ignore=shutil.ignore_patterns("out", "__pycache__"))
    return dest


def run_render(repo: Path, profile: str = "hera", extra_args=(), extra_env=None, python: str = sys.executable):
    """Run `python -m kaos_engine.render pipeline.py` against repo; returns the CompletedProcess."""
    env = {k: v for k, v in os.environ.items() if not k.startswith(("KUBECORE_", "KAOS_ENGINE", "PYTHONPATH"))}
    env.update({"PYTHONPATH": str(ENGINE), "PYTHONDONTWRITEBYTECODE": "1"}, **(extra_env or {}))
    return subprocess.run([python, "-m", "kaos_engine.render", "pipeline.py", "--repo", str(repo), "--profile", profile,
                           "--engine", str(ENGINE), *extra_args], cwd=repo, env=env, capture_output=True, text=True)


def raw_template(repo: Path) -> dict:
    """The parsed out/raw-workflow-template.yaml the render wrote."""
    return yaml.safe_load((repo / RAW).read_text())


def evaluate(expression: str, settings: dict):
    """The value of a `{{=...}}` argument the engine renders for a number compose wrote (kaos-run-settings):
    the expressions use arithmetic, `int` and `fromJSON` of compose's output only, so Python can read them."""
    body = re.fullmatch(r"\{\{=(.*)\}\}", expression, re.S).group(1)
    body = re.sub(r'fromJSON\(tasks\["compose-and-validate"\]\.outputs\.parameters\["kaos-run-settings"\]\)',
                  f"json.loads({json.dumps(settings)!r})", body)
    return eval(body, {"json": json, "int": int})  # noqa: S307 - the engine's own output, in a test


def start_gate(step: str, *needs_of: str, later: tuple = ()) -> str:
    """The conditions every task has on the run form's `start-from-step` and `target-step`. The step runs when the form names
    no start, the step itself, or a step it needs (directly or not): `needs_of` is every step it needs, in the order the
    engine writes them. It runs when the form names no target, the step itself, or a step that needs it: `later` is every
    step that needs it (directly or not), in the pipeline's order."""
    names = ", ".join(f"'{n}'" for n in ("", step, *needs_of))
    after = ", ".join(f"'{n}'" for n in ("", step, *later))
    return f"workflow.parameters['start-from-step'] in [{names}] && workflow.parameters['target-step'] in [{after}]"


def gated(step: str, own: str = "", *needs_of: str, later: tuple = ()) -> str:
    """The whole `when` of a task: the gate of `start_gate`, and the step's own condition (without the braces) after it."""
    return "{{=" + start_gate(step, *needs_of, later=later) + (f" && ({own})" if own else "") + "}}"


def own_condition(when: str, step: str, *needs_of: str, later: tuple = ()) -> str:
    """The step's own condition as the engine writes it, `{{=...}}`, taken out of the whole `when` of its task."""
    head, tail = "{{=" + start_gate(step, *needs_of, later=later) + " && (", ")}}"
    assert when.startswith(head) and when.endswith(tail), when
    return "{{=" + when[len(head):-len(tail)] + "}}"


def valid(authoring, kind: str) -> dict:
    """The keywords that make a step of `kind` valid on its own: what its kind requires it to produce
    (docs/step-contract.md, "Step kinds")."""
    if kind == "ingest":
        return {"produces": [authoring.dataset("clean")]}
    if kind == "transform":
        return {"produces": [authoring.artifact("report")]}
    if kind == "train":
        return {"produces": [authoring.model("model")]}
    return {}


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
    tags = {p["name"]: "{{inputs.parameters." + p["name"] + "}}" for p in step["inputs"]["parameters"]}
    return eval_patch(step, {enhance.RUN_DISK_PARAM: ""}, tags, "wf-abc")
