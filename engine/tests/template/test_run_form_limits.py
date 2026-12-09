"""PRD-HPC-1461 D-84, F-59 (AC-107, AC-110): the person starting a run gives each HPC step a time limit and a lane in the
run form, never in pipeline code. The twin carries the limit (never above the project's cap), where it came from, the
lane and the cap; compose refuses a malformed value before any step starts. An empty value keeps today's behaviour.
Run:  python -m pytest tests/ -v
"""
import copy
import json
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]  # engine/
sys.path.insert(0, str(ROOT))

from kubecore import authoring, compose, enhance, meluxina  # noqa: E402
from kubecore.run_settings import (  # noqa: E402
    lane_problem,
    walltime_expression,
    walltime_minutes,
    walltime_problem,
    walltime_source_expression,
)
from helpers import valid  # noqa: E402

BASE = yaml.safe_load((ROOT / "kubecore" / "local-dev" / "pipeline-context.yaml").read_text())


def _enhanced(cap=None):
    ctx = copy.deepcopy(BASE)
    ctx["hpc"].update(controller="serve", followerImage="registry.example/kaos-hpc-operator:v1.2.3")
    if cap:
        ctx["stepCapMinutes"] = cap
    with authoring.pipeline("t") as p:
        authoring.step("one", kind="evaluate", **valid(authoring, "evaluate"))
    return enhance.enhance(yaml.safe_load(p.wt.to_yaml()), ctx)


def _twin(wft):
    task = next(t for t in next(t for t in wft["spec"]["templates"] if "dag" in t)["dag"]["tasks"] if t["name"] == "one-hpc")
    return {p["name"]: p["value"] for p in task["arguments"]["parameters"]}


@pytest.mark.parametrize("value,minutes", [("", 0), ("1", 1), ("20", 20), ("20m", 20), ("2h", 120), ("720h", 43200)])
def test_should_read_a_time_limit_as_minutes(value, minutes):
    assert walltime_minutes(value) == minutes


@pytest.mark.parametrize("value", ["0", "-5", "abc", "1.5", "2d", " 20", "20 ", "00", "05", "721h", "43201"])
def test_should_refuse_a_time_limit_that_is_not_minutes_hours_or_empty(value):
    with pytest.raises(ValueError):
        walltime_minutes(value)
    assert walltime_problem("one-walltime", value).startswith(f"one-walltime is {value!r}")


@pytest.mark.parametrize("value", ["", "auto", "dev", "test", "my_lane-2.x"])  # empty = auto
def test_should_accept_auto_or_a_lane_name(value):
    assert lane_problem("one-lane", value) == ""


@pytest.mark.parametrize("value", ["dev lane", "-dev", "dev;x", "a" * 64])
def test_should_refuse_a_lane_that_is_not_a_name(value):
    assert lane_problem("one-lane", value).startswith(f"one-lane is {value!r}")


def test_should_pass_the_run_forms_limit_never_above_the_cap_the_source_the_lane_and_the_cap_to_the_twin():
    args = _twin(_enhanced(cap=90))
    assert args["time-limit"] == walltime_expression("one", 90)
    assert args["time-limit"].startswith("{{=string(") and args["time-limit"].endswith(", 90) : 90)}}")
    assert "min(" in args["time-limit"], "the lower of the value and the cap"
    assert args["time-limit-source"] == walltime_source_expression("one") == args["time-limit-source"]
    assert args["time-limit-source"].endswith("> 0 ? 'run-form' : ''}}")
    assert args["hpc-lane"] == "{{workflow.parameters.one-lane}}" and args["step-cap"] == "90"


def test_should_keep_the_plain_cap_for_a_step_with_no_run_form_fields():
    wft = _enhanced(cap=90)
    wft["spec"]["arguments"]["parameters"] = [p for p in wft["spec"]["arguments"]["parameters"]
                                              if p["name"] not in ("one-walltime", "one-lane")]
    got = {a["name"]: a["value"] for a in meluxina.time_arguments(wft["spec"], "one", 90)}
    assert got == {"time-limit": "90", "time-limit-source": "", "step-cap": "90", "hpc-lane": "auto"}


def _compose(wft):
    return next(t for t in wft["spec"]["templates"] if t["name"] == "compose-and-validate")["container"]["args"]


def _steps(wft):
    args = _compose(wft)
    return json.loads(args[args.index("--steps") + 1])


def test_should_let_compose_pass_an_empty_or_valid_value():
    steps = _steps(_enhanced())
    compose.run_limits(steps, ["one="], ["one=auto"])
    compose.run_limits(steps, ["one=20m"], ["one=dev"])
    compose.run_limits(steps, [], ["one="])  # an empty lane is auto
    compose.run_limits(steps, [], [])


@pytest.mark.parametrize("walltimes,lanes,message", [
    (["one=abc"], [], "one-walltime is 'abc'"),
    (["one=0"], [], "one-walltime is '0'"),
    ([], ["one=a b"], "one-lane is 'a b'"),
    (["nope=20"], [], "nope-walltime: the pipeline has no step 'nope'"),
    ([], ["nope=dev"], "nope-lane: the pipeline has no step 'nope'"),
])
def test_should_refuse_a_malformed_value_before_any_step_starts(walltimes, lanes, message):
    with pytest.raises(compose.ComposeError, match=message):
        compose.run_limits(_steps(_enhanced()), walltimes, lanes)


def test_should_keep_pipeline_code_free_of_time():
    with authoring.pipeline("t"):
        with pytest.raises(Exception, match="walltime= is gone"):
            authoring.step("one", kind="evaluate", walltime="2h")


# ------------------------------------------------------------------ the expressions, evaluated

_EVALUATOR = '''package main

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/expr-lang/expr"
)

func main() {
	var in struct {
		Expr   string            `json:"expr"`
		Params map[string]string `json:"params"`
	}
	_ = json.NewDecoder(os.Stdin).Decode(&in)
	env := map[string]any{"workflow": map[string]any{"parameters": in.Params}}
	p, err := expr.Compile(in.Expr, expr.Env(env))
	if err == nil {
		var out any
		if out, err = expr.Run(p, env); err == nil {
			fmt.Print(out)
			return
		}
	}
	fmt.Print("ERR ", err)
	os.Exit(1)
}
'''


@pytest.fixture(scope="module")
def evaluate(tmp_path_factory):
    """Argo evaluates `{{= ... }}` with expr-lang. Build a one-file evaluator from the module cache (no network) and
    run the rendered expression through it; skip where Go or the library is not at hand."""
    import os
    import shutil
    import subprocess
    if not shutil.which("go"):
        pytest.skip("go is not installed")
    work = tmp_path_factory.mktemp("exprt")
    (work / "main.go").write_text(_EVALUATOR)
    (work / "go.mod").write_text("module exprt\ngo 1.22\nrequire github.com/expr-lang/expr v1.18.1\n")
    env = dict(os.environ, GOFLAGS="-mod=mod", GOPROXY="off", GOSUMDB="off")
    built = subprocess.run(["go", "build", "-o", "exprt", "."], cwd=work, env=env, capture_output=True, text=True)
    if built.returncode:
        pytest.skip("expr-lang is not in the Go module cache: " + built.stderr[-200:])

    def run(expression: str, **params) -> str:
        assert expression.startswith("{{=") and expression.endswith("}}")
        out = subprocess.run([str(work / "exprt")], cwd=work, capture_output=True, text=True,
                             input=json.dumps({"expr": expression[3:-2].strip(), "params": params}))
        assert out.returncode == 0, out.stdout
        return out.stdout
    return run


@pytest.mark.parametrize("value,limit,source", [
    ("", "90", ""),             # no value: the cap, as before, and no run-form source
    ("20", "20", "run-form"), ("20m", "20", "run-form"), ("1h", "60", "run-form"),
    ("2h", "90", "run-form"), ("9999", "90", "run-form"),    # never above the project's cap
])
def test_should_evaluate_the_time_limit_and_its_source(evaluate, value, limit, source):
    params = {"train-walltime": value}
    assert evaluate(walltime_expression("train", 90), **params) == limit
    assert evaluate(walltime_source_expression("train"), **params) == source
