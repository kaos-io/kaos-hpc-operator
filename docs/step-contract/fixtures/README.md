# Step contract fixtures

One JSON file per case of [the step contract](../../step-contract.md). Load them from tests; do not copy
them. Each `<name>.json` has its [wire form](../../step-contract.md#6-wire-form) beside it as
`<name>.wire`: the exact bytes that travel, with no newline at the end.

All fixtures describe one run, `hera-demo-x7k2p`, of the app `hera-demo` in the project `vision`:
`prepare` reads the dataset `raw` and produces the dataset `embeddings`; `train` reads `labels` and
`embeddings` and produces `model`; `export` is conditional and was skipped; `evaluate` needs `train` and
`export`.

Each context's `params` holds only the config sections its step names in `reads=`: here one section, named
after the step. Dataset references in config name the repository (`dataset-raw-images@latest`); they are
not in these fixtures, because an input is read through `ledger`, not through `params`.

| File | What it is |
|---|---|
| `context-no-upstream.json` | The context of `prepare`: one input, one produced dataset, no upstream. |
| `context-one-upstream.json` | The context of `train`: one upstream (`prepare`, whose result is `result-ok.json`). |
| `context-skipped-upstream.json` | The context of `evaluate`: `train` ran (`result-model.json`), `export` was skipped and is the sentinel. |
| `context-escapes.json` | A context whose strings hold `{{...}}`, `&`, `<`, `>`, a quote, a backslash and non-ASCII characters, and whose numbers a float would change. Its `.wire` file shows every escape. |
| `context-reused-upstream.json` | The context of `evaluate` in a later run, `hera-demo-y3m9d`, that does not run `train` again: `upstream.train` is `result-reused.json`. |
| `context-matrix-item.json` | The context of one item (index 1 of 4) of the matrix step `train`: `context-one-upstream` plus the field `matrix`. |
| `context-matrix-upstream.json` | The context of `pick-best`, which needs the matrix step `train`: `upstream.train` is `result-matrix.json`. |
| `result-ok.json` | The result of `prepare`: one read, one write (a dataset). |
| `result-mlflow.json` | A result of a step that logged to MLflow: `result-ok` plus the optional last field `mlflow_run_id`. |
| `result-mlflow-models.json` | `result-mlflow` plus the three entries kaos-lib adds for MLflow models: one logged, one registered (in `writes`) and one loaded (in `reads`). |
| `result-model.json` | The result of `train`: two reads (one of a dataset produced in the run), one write (a model). |
| `result-reused.json` | The result of `train` as a run that starts from a later step hands it on: `result-model` with `path` on the model's write, the folder of the run that wrote it (section 13). |
| `result-skipped.json` | The result of a step that ended itself as skipped with `step.skip("reason")`: no values, no reads, no writes. |
| `result-absent.json` | The sentinel: what stands in for a result that is missing. |
| `result-matrix.json` | The entry of a matrix step in `upstream`: four items in index order, one ok with a result, one failed, one skipped with a reason, one ok. |
| `ledger-two-reads.json` | A ledger with two reads, as compose writes it when the run starts. |
| `ledger-run-union.json` | The ledger of the whole run: the union of compose's reads and every step's result. |
| `record-train.json` | What `train` keeps as `kaos-runs/hera-demo-x7k2p/train.json`: the app, run, instance and step around `result-model` (section 13). |
| `run-plan.json` | The plan compose keeps for the fixtures' run as `kaos-runs/hera-demo-x7k2p/plan.json` (section 13): each step's definition, settings and class, and the commit of every input. |
| `hpc-job.json` | An `HPCArgoWorkflowJob` for `train` with the contract's fields: `spec.app`, `spec.inputs[]`, `spec.context` (equal to `context-one-upstream.wire`) and `status.result` (equal to `result-model.wire`). |

Every fixture is far below the size caps (a context may cost 96 KiB, a result 8 KiB; section 7 of the
contract). The cases at the caps are built by the checks, not stored here.

To change a fixture: edit the `.json` file, then

```bash
python3 hack/contract-checks/wire.py write-fixtures   # rewrites every .wire file and hpc-job.json
python3 hack/contract-checks/wire.py check-fixtures   # the same check hack/contract-checks/0-fixtures.sh runs
```
