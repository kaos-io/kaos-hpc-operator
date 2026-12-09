"""What the run form says about a step besides the app's config (docs/step-contract.md, "The run form").

The form has, for each dataset a step produces, `promote-<name>`, and for every step the
class it runs on, `<step>-class`. The platform sets the time of a step (the project's cap); the person starting a
run may give each HPC step a lower time limit, `<step>-walltime`, and a lane, `<step>-lane` (PRD-HPC-1461 D-84).
Pipeline code never sets either. The enhancer adds the fields and hands every value to compose as an argument; compose refuses a wrong one before any step starts and writes the numbers the steps need as one
output, `kaos-run-settings`, which the DAG reads. Nothing here needs more than the standard library: compose
imports it in an image without the render libraries.
"""

import json
import re

from kubecore.step_contract import IMAGES_PARAM, MATRIX_INT_LIMIT, wire

SETTINGS_PARAM = "kaos-run-settings"          # compose's output: {step: {"matrix": [...], "parallel": n}}
SETTINGS_PATH = "/work/kaos-run-settings.json"
PROMOTE_CHOICES = ("false", "true")
DEFAULT_STEP_CAP_MINUTES = 7 * 24 * 60   # the platform's cap on the total time of a step when the context names none


def step_cap_minutes(ctx: dict) -> int:
    """The platform's cap on the total time of one step, in minutes: `stepCapMinutes` of the pipeline context (the
    pool's setting), else seven days. A person who writes or starts a run sets nothing about time."""
    cap = ctx.get("stepCapMinutes", DEFAULT_STEP_CAP_MINUTES)
    if isinstance(cap, bool) or not isinstance(cap, int) or cap <= 0:
        raise ValueError("pipeline context stepCapMinutes=%r: expected a whole number of minutes above zero" % (cap,))
    return cap


def walltime_field(step: str) -> str:
    """The run form's time limit of an HPC step: empty (the platform's own limit), or minutes with an optional
    unit, `90`, `90m`, `2h`. The role name `walltime` is the one the run form's chart already knows."""
    return f"{step}-walltime"


def lane_field(step: str) -> str:
    """The run form's lane of an HPC step: `auto` (the controller chooses) or the name of a lane (a site QoS)."""
    return f"{step}-lane"


LANE_AUTO = "auto"
WALLTIME_MAX_MINUTES = 43200     # 30 days, the form's own maximum
_WALLTIME = re.compile(r"^([1-9][0-9]{0,5})([mh]?)$")
_LANE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$")
# The same shapes as the workflow engine's expression below reads them; keep the two in step.
_WALLTIME_MINUTES = "^[1-9][0-9]{0,5}m?$"
_WALLTIME_HOURS = "^[1-9][0-9]{0,5}h$"


def walltime_minutes(value: str) -> int:
    """The minutes of a run form time limit: 0 for none (empty). Raises ValueError for anything else than
    `<n>`, `<n>m` or `<n>h` with n from 1, and for more than the form's maximum."""
    if value == "":
        return 0
    found = _WALLTIME.match(value)
    if not found:
        raise ValueError("expected a number of minutes with an optional m or h, such as 90, 90m or 2h")
    minutes = int(found.group(1)) * (60 if found.group(2) == "h" else 1)
    if minutes > WALLTIME_MAX_MINUTES:
        raise ValueError(f"at most {WALLTIME_MAX_MINUTES} minutes (30 days)")
    return minutes


def walltime_problem(field: str, value: str) -> str:
    try:
        walltime_minutes(value)
    except ValueError as exc:
        return f"{field} is {value!r}: {exc}. Leave it empty to keep the platform's limit."
    return ""


def lane_problem(field: str, value: str) -> str:
    if value in ("", LANE_AUTO) or _LANE.match(value):  # empty is auto: a form left blank must not fail the run
        return ""
    return f"{field} is {value!r}. Choose auto or the name of a lane (letters, digits, dash, underscore, dot)."


def walltime_expression(step: str, cap: int) -> str:
    """The workflow expression for the time limit of the step's HPC job in minutes: the run form's value when it is
    set, never above the project's cap `cap`; the cap when the value is empty (what a run without a value gets)."""
    w = "workflow.parameters['%s']" % walltime_field(step)
    return "{{=string(%s > 0 ? min(%s, %d) : %d)}}" % (_walltime_minutes_expr(w), _walltime_minutes_expr(w), cap, cap)


def walltime_source_expression(step: str) -> str:
    """`run-form` when the run form gave the step a time limit, else empty: the controller then labels the limit's source."""
    w = "workflow.parameters['%s']" % walltime_field(step)
    return "{{=%s > 0 ? '%s' : ''}}" % (_walltime_minutes_expr(w), "run-form")


def _walltime_minutes_expr(w: str) -> str:
    return ("(%s matches '%s' ? int(trimSuffix(%s, 'm')) : %s matches '%s' ? int(trimSuffix(%s, 'h')) * 60 : 0)"
            % (w, _WALLTIME_MINUTES, w, w, _WALLTIME_HOURS, w))


def promote_field(dataset: str) -> str:
    return f"promote-{dataset}"


def class_field(step: str) -> str:
    return f"{step}-class"


def matrix_field(step: str) -> str:
    return f"{step}-matrix"


def parallel_field(step: str) -> str:
    return f"{step}-parallel"


def promote_problem(field: str, value) -> str:
    if str(value).strip().lower() in PROMOTE_CHOICES:
        return ""
    return f"{field} is {str(value)!r}. Choose true or false."


SETTINGS_DOC = 'tasks["compose-and-validate"].outputs.parameters[%s]' % json.dumps(SETTINGS_PARAM)
NESTED_SETTINGS_DOC = "inputs.parameters[%s]" % json.dumps(SETTINGS_PARAM)   # the same document inside a fan template
IMAGES_DOC = 'tasks["compose-and-validate"].outputs.parameters[%s]' % json.dumps(IMAGES_PARAM)
NESTED_IMAGES_DOC = "inputs.parameters[%s]" % json.dumps(IMAGES_PARAM)


def in_fan_template(expression: str) -> str:
    """`expression` as the steps of a fan template read it: the documents compose wrote are inputs of the template,
    where `tasks[...]` is not available."""
    return expression.replace(SETTINGS_DOC, NESTED_SETTINGS_DOC).replace(IMAGES_DOC, NESTED_IMAGES_DOC)


def matrix_setting(step: str, key: str) -> str:
    """The expression for the list or number compose wrote for the matrix step `step` (a JSON text)."""
    return "toJSON(fromJSON(%s)[%s][%s])" % (SETTINGS_DOC, json.dumps(step), json.dumps(key))


def calls(spec: dict, template: str):
    """Every place that runs `template`: its DAG tasks, and the steps of a steps template (the template of a
    matrix step's items). Yields (call, nested): `nested` is True for a step inside a steps template, where
    `tasks[...]` is not available."""
    for tpl in spec["templates"]:
        for task in (tpl.get("dag") or {}).get("tasks", []):
            if task.get("template") == template:
                yield task, False
        for group in tpl.get("steps") or []:
            for entry in group:
                if entry.get("template") == template:
                    yield entry, True


def class_problem(step: str, chosen: str, offer: dict) -> str:
    """The refusal for a class the form does not offer `step`, or ''. `offer` is what the enhancer wrote
    for the step (kubecore.enhance.class_offer): the classes offered, and a reason and a remedy for each
    class of the platform that it withholds."""
    if chosen in offer["offered"]:
        return ""
    reason, remedy = offer["refused"].get(chosen) or (
        "it is not a machine class of this cluster", f"Choose one of: {', '.join(offer['offered'])}.")
    return f"step '{step}' cannot run on class '{chosen}': {reason}. {remedy}"


def add_task_argument(spec: dict, template: str, name: str, expression: str) -> None:
    """Every call of `template` (calls) is given the argument `name` (unless it has one)."""
    for task, nested in calls(spec, template):
        params = task.setdefault("arguments", {}).setdefault("parameters", [])
        if not any(p.get("name") == name for p in params):
            params.append({"name": name, "value": in_fan_template(expression) if nested else expression})


# ----------------------------------------------------------------------------------------------------- matrix

MAX_ITEMS = 32
PARALLEL_ALL = "all"
DEFAULT_PARALLEL = 4   # the form's default: the 1-GPU steps one node holds, so an HPC class packs them on one node
_AXIS = re.compile(r"^[a-z][a-z0-9_]*$")
# What a text value of a combination may hold. The value travels inside the workflow system's expressions and
# the step's environment, where braces, $, &, < and > and quotes would be read as something else.
_SAFE_TEXT = re.compile(r"^[A-Za-z0-9 ._+/:=@,()\[\]#%^~*-]{1,64}\Z")
MATRIX_EXAMPLE = '[{"lr": 0.01, "batch": 16}, {"lr": 0.001, "batch": 32}]'


def axis_problem(step: str, axis) -> str:
    if isinstance(axis, str) and _AXIS.match(axis) and len(axis) <= 40:
        return ""
    return (f"step '{step}': matrix= holds the name {axis!r}. A name is lowercase letters, digits and _, starting "
            f"with a letter, at most 40 characters: it is how the step reads the value (step.params['lr']).")


def value_problem(where: str, value) -> str:
    """Why `value` cannot be a value of a combination, or ''. `where` says whose it is."""
    if isinstance(value, int) and not isinstance(value, bool) and abs(value) > MATRIX_INT_LIMIT:
        return (f"{where} is the number {value}, which is beyond {MATRIX_INT_LIMIT} (2 to the power 53): a number that "
                f"large cannot be kept exactly. Write it as text, for example \"{value}\".")
    if isinstance(value, bool) or (isinstance(value, (int, float)) and value == value and abs(value) != float("inf")):
        return ""
    if isinstance(value, str):
        if _SAFE_TEXT.match(value):
            return ""
        return (f"{where} is the text {value[:30]!r}. A text value is 1 to 64 letters, digits, spaces and "
                f"the characters . _ + / : = @ , ( ) [ ] # % ^ ~ * -")
    kind = {list: "a list", dict: "an object", type(None): "empty"}.get(type(value), type(value).__name__)
    return f"{where} is {kind}. A value is a number, true or false, or a short text."


def matrix_items(step: str, raw: str, axes: list) -> list:
    """The combinations of the run form's `<step>-matrix` as compose writes them for the step: [{"index", "of",
    "text"}], or ValueError with a refusal that names the field and the fix. `text` is the item's `matrix` field of
    its context, `{"index","of","values"}` in wire form: each value with the number and the text it was written
    with (`1.0` stays `1.0`), which the workflow system hands over unchanged as a text."""
    field = matrix_field(step)

    def refuse(text):
        raise ValueError(f"{field}: {text}")

    def no_constant(name):
        raise ValueError(f"{name} is not a JSON value")
    try:
        items = json.loads(raw, parse_constant=no_constant)
    except ValueError as exc:
        refuse(f"this is not valid JSON ({exc}). Write a list of combinations, for example {MATRIX_EXAMPLE}")
    if not isinstance(items, list) or not items:
        refuse(f"write a list with at least one combination, for example {MATRIX_EXAMPLE}")
    if len(items) > MAX_ITEMS:
        refuse(f"the list holds {len(items)} combinations; a step runs at most {MAX_ITEMS}. Remove {len(items) - MAX_ITEMS}.")
    out = []
    for i, item in enumerate(items):
        where = f"combination {i + 1}"
        if not isinstance(item, dict):
            refuse(f"{where} is not an object. Write each one as {{{', '.join(repr(a).replace(chr(39), chr(34)) + ': ...' for a in axes)}}}.")
        unknown = [k for k in item if k not in axes]
        if unknown:
            refuse(f"{where} has the name {unknown[0]!r}, which the step does not declare. The step declares: "
                   f"{', '.join(axes)}. Check the spelling.")
        missing = [a for a in axes if a not in item]
        if missing:
            refuse(f"{where} has no value for {missing[0]!r}. Every combination gives every name: {', '.join(axes)}.")
        for axis in axes:
            problem = value_problem(f"the value of '{axis}' in {where}", item[axis])
            if problem:
                refuse(problem)
        out.append({"index": i, "of": len(items), "values": {axis: item[axis] for axis in axes}})
    return [{"index": e["index"], "of": e["of"], "text": wire(e)} for e in out]


def parallel_count(step: str, raw: str, items: int) -> int:
    """How many items run at once: `all` or a whole number from 1 to 32 (more than there are items means all)."""
    text = str(raw).strip().lower()
    if text == PARALLEL_ALL:
        return items
    if text.isdigit() and 1 <= int(text) <= MAX_ITEMS:
        return min(int(text), items)
    raise ValueError(f"{parallel_field(step)} is {str(raw)!r}. Write a whole number from 1 to {MAX_ITEMS}, or {PARALLEL_ALL}.")


def combinations(matrix: dict) -> list:
    """Every combination of a step's matrix= values, the first name changing slowest: the default of `<step>-matrix`."""
    out = [{}]
    for axis, values in matrix.items():
        out = [{**done, axis: value} for done in out for value in values]
    return out
