"""The runner's attempt end to end against fakes: Slurm REST, the Kubernetes API, lakeFS, the stager.

Ported from the waiter's behaviour (submit-or-adopt by key, pull / wallet / lost-host resubmits, failure comment,
checkpoint check, on_term cancel) and the phase-1 contract: one attempt per runner, report to the job's status,
re-attach by key, never submit a continuation.
"""
import json
import time
import urllib.error
import urllib.parse
import urllib.request

import helpers
import pytest

from kaos_hpc_runner import logs as logsmod
from kaos_hpc_runner import reporter as rep
from kaos_hpc_runner import runner as runmod
from kaos_hpc_runner import slurm as slurmmod
from kaos_hpc_runner import staging as staging_mod

WF = "0b7f6c1e-1111-2222-3333-444455556666"
NAME = "kaos-%s-model-training" % WF
CID = "ab" * 32
REF = "scratch://kaos-ckpt/%s/model-training/000002.tar#%s" % (WF, CID)


def acc(state, rc=0, comment="", start=1762300800, end=1762304400):
    """One slurmdbd record."""
    return {"name": NAME, "state": {"current": state.split(",")}, "comment": {"job": comment},
            "exit_code": {"return_code": {"number": rc}}, "time": {"start": start, "end": end}}


class FakeSlurm:
    """slurmrestd + slurmdbd. jobs: id -> list of accounting records, one per poll (the last repeats)."""

    def __init__(self, jobs=None, active=None, live=None):
        self.jobs = {k: list(v) for k, v in (jobs or {}).items()}
        self.active, self.live_view = active, live or {}
        self.submitted, self.cancelled, self.next_id = [], [], 5000
        self.accounting_calls = []

    def find_active(self):
        return self.active

    # slurmdbd's search by job NAME: the real query and the real filtering, over the jobs listed in `finished`
    # (ids whose accounting record this fake shows to a name search; none by default, as before a submit).
    finished = ()
    cfg = None
    find_finished = slurmmod.Slurm.find_finished

    def get(self, url):
        assert "/jobs?job_name=" in url, url
        return {"jobs": [dict(self.jobs[str(i)][-1], job_id=int(i)) for i in self.finished]}

    def accounting(self, jid):
        self.accounting_calls.append(jid)
        recs = self.jobs.get(str(jid))
        if not recs:
            raise urllib.error.HTTPError("x", 404, "no job", {}, None)
        return recs.pop(0) if len(recs) > 1 else recs[0]

    def live(self, jid):
        v = self.live_view.get(str(jid), {})
        if isinstance(v, Exception):
            raise v
        recs = self.jobs.get(str(jid))
        if recs and "job_state" not in v:
            # slurmctld always names the state: the same one the accounting record of this poll carries
            v = dict(v, job_state=(recs[0].get("state") or {}).get("current") or [])
        return v

    def cancel(self, jid):
        self.cancelled.append(str(jid))
        return True

    def submit(self, body):
        self.next_id += 1
        self.submitted.append(body)
        return {"job_id": self.next_id, "errors": []}


class Net:
    """urllib.request.urlopen: the metadata server is absent; lakeFS has what the job handed back.

    handed: site job id -> the bytes of the result file the job uploaded, or None for "the step wrote none" (the
    record kaos-result.absent). A job that is not listed handed back a small result (OK) when ok_by_default,
    else nothing at all. fail: HTTP codes answered to the next fetches."""

    OK = b'{"version":1,"status":"ok","values":{},"reads":[],"writes":[]}'

    def __init__(self):
        self.objects, self.commits, self.deleted = {}, set(), []
        self.handed, self.ok_by_default, self.fail, self.fetched = {}, True, [], []
        self.branch_gone = False     # the hand-off branch was deleted: what the job handed back went with it

    def __call__(self, req, timeout=0, **kw):
        import io
        url = req.full_url if hasattr(req, "full_url") else req
        if "metadata.google.internal" in url or "/v2/" in url:
            raise OSError("no metadata server here")
        if "/branches/" in url and getattr(req, "method", "GET") == "DELETE":
            self.deleted.append(url)
            self.branch_gone = True
            return io.BytesIO(b"")
        if "/commits/" in url:
            cid = url.rsplit("/", 1)[1]
            if cid not in self.commits:
                raise urllib.error.HTTPError(url, 404, "nope", {}, io.BytesIO(b"{}"))
            return io.BytesIO(json.dumps({"id": cid}).encode())
        if "/objects?" in url:
            name = urllib.parse.unquote(url.split("path=", 1)[1])
            if name.startswith("hpc-outputs/"):
                assert "/repositories/outputs-yolo/refs/hpc-%s-model-training-0123456789abcdef0123/objects?" % WF in url, url   # lakeFS has no GET on branches/<b>/objects
                assert req.get_header("Authorization", "").startswith("Basic "), "fetched with the app's key"
                self.fetched.append(name)
                if self.fail:
                    raise urllib.error.HTTPError(url, self.fail.pop(0), "x", {}, io.BytesIO(b"{}"))
                if self.branch_gone:
                    raise urllib.error.HTTPError(url, 404, "nope", {}, io.BytesIO(b"{}"))
                wf, step, jid, what = name.split("/")[1:]
                assert (wf, step) == (WF, "model-training")
                raw = self.handed.get(jid, self.OK if self.ok_by_default else "nothing")
                if what == "kaos-result.json" and isinstance(raw, bytes):
                    return io.BytesIO(raw)
                if what == "kaos-result.absent" and raw is None:
                    return io.BytesIO(b"absent\n")
                raise urllib.error.HTTPError(url, 404, "nope", {}, io.BytesIO(b"{}"))
            if name not in self.objects:
                raise urllib.error.HTTPError(url, 404, "nope", {}, io.BytesIO(b"{}"))
            return io.BytesIO(self.objects[name])
        raise AssertionError(url)


class NoStager:
    """No staging key on the pod: dataset and image are staged in-job / pulled; logs are empty."""
    log_data = b""

    def have_key(self):
        return False

    def __call__(self, words, feed=None, quiet=False):
        if words[0] == "log":
            return 0, [{"event": "log", "offset": 0, "data": ""}]
        if words[0] == "version":
            return 0, [{"event": "version", "contract": runmod.staging.CONTRACT}]
        if words[0] == "key":
            record = list(feed)[0]
            self.keys = getattr(self, "keys", []) + [record]
            return 0, [{"event": "key", "tracker": True} if "tracker_token" in record else {"event": "key"}]
        raise AssertionError(words)


@pytest.fixture
def rig(monkeypatch):
    net = Net()
    monkeypatch.setattr(urllib.request, "urlopen", net)
    monkeypatch.setattr(runmod.time, "sleep", lambda s: None)
    monkeypatch.setattr(runmod, "POLL_S", 0)
    # No controller observation in these tests: the runner polls the site itself, at once (the waits
    # for the controller's first poll and between fallback polls are tested in test_observation.py).
    monkeypatch.setattr(runmod, "STALE_GRACE_S", 0)
    monkeypatch.setattr(runmod, "STALE_POLL_S", 0)
    monkeypatch.setattr(runmod, "REASON_POLL_S", 0)

    class Rig:
        pass
    r = Rig()
    r.net, r.monkeypatch = net, monkeypatch

    def make(slurm, status=None, wallet="wallet.jwt", stager=None, **env):
        cfg = helpers.settings(**env)
        r.cfg, r.slurm = cfg, slurm
        r.keys = helpers.FakeKeys()
        slurm.cfg = cfg
        r.kube = helpers.FakeKube(cfg, status=status)
        r.reporter = rep.Reporter(cfg, r.kube, sleep=lambda s: None)
        r.stager = stager or NoStager()
        r.out = []
        r.logs = logsmod.LogStreamer(cfg, r.stager, r.reporter, out=r.out.append)
        r.logs.start = lambda: None           # the tests drive the stream by hand
        r.runner = runmod.Runner(cfg, slurm=slurm, stager=r.stager, reporter=r.reporter, logs=r.logs,
                                 sleep=lambda s: None, mint=lambda: wallet, keys=r.keys)
        r.sigterm = []
        monkeypatch.setattr(runmod.signal, "signal", lambda s, h: r.sigterm.append((s, h)))
        return r
    r.make = make
    return r


# ---------------------------------------------------------------- the normal attempt

def test_a_successful_attempt_submits_once_reports_each_state_and_the_result(rig):
    slurm = FakeSlurm({"5001": [acc("PENDING", start=0), acc("RUNNING"), acc("COMPLETED")]},
                      live={"5001": {"state_reason": "Priority", "job_state": ["PENDING"]}})
    rig.make(slurm)
    rig.net.handed["5001"] = helpers.fixture("result-model.json").encode()     # as kaos-lib might write it: any JSON
    assert rig.runner.run() == 0
    assert len(slurm.submitted) == 1 and rig.runner.jid == 5001
    run, status = rig.kube.run, rig.kube.status
    assert run == {"attempt": 1, "siteJobID": "5001", "state": "COMPLETED", "exitCode": 0, "terminal": True,
                   "startTime": "2025-11-05T00:00:00Z", "endTime": "2025-11-05T01:00:00Z", "qos": "default"}
    assert status["result"] == helpers.fixture("result-model.wire"), "checked, and written again in wire form"
    assert "pendingReason" not in status, "cleared once the job left the queue"
    states = [c[2]["status"]["run"]["state"] for c in rig.kube.patches() if "run" in c[2]["status"]]
    assert states == ["PENDING", "PENDING", "RUNNING", "COMPLETED"]
    assert rig.net.deleted and "hpc-%s-model-training-0123456789abcdef0123" % WF in rig.net.deleted[0], "the hand-off branch is deleted"
    assert (signal_name(rig.sigterm[0][0]), rig.sigterm[0][1]) == ("SIGTERM", rig.runner.on_term)


def signal_name(n):
    import signal
    return signal.Signals(n).name


def test_the_pending_reason_is_reported_when_it_changes(rig):
    slurm = FakeSlurm({"5001": [acc("PENDING"), acc("PENDING"), acc("PENDING"), acc("RUNNING"), acc("COMPLETED")]})
    rig.make(slurm)
    slurm.live_view["5001"] = {"state_reason": "Priority"}
    seen = []
    orig = rig.reporter.pending_reason

    def pr(reason):
        seen.append(reason)
        orig(reason)
    rig.reporter.pending_reason = pr
    rig.runner.run()
    assert seen == ["Priority", None], "once while queued, cleared when it left the queue"


def test_a_failed_job_is_reported_and_the_runner_still_exits_zero(rig):
    slurm = FakeSlurm({"5001": [acc("FAILED", rc=2, comment="err2:boom|")]})
    rig.make(slurm)
    assert rig.runner.run() == 0, "the controller decides what a failed attempt means; the Job must not retry"
    assert rig.kube.run["state"] == "FAILED" and rig.kube.run["exitCode"] == 2 and rig.kube.run["terminal"]
    assert "result" not in rig.kube.status and rig.net.fetched == [], "a failed step publishes nothing"


def test_timeout_and_node_fail_are_terminal_states_too(rig):
    for state in ("TIMEOUT", "NODE_FAIL", "PREEMPTED", "OUT_OF_MEMORY", "CANCELLED"):
        slurm = FakeSlurm({"5001": [acc(state, rc=None)]})
        rig.make(slurm)
        assert rig.runner.run() == 0
        assert rig.kube.run["state"] == state and rig.kube.run["terminal"] is True


def test_the_submitted_job_is_the_proven_one(rig):
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm, KAOS_ATTEMPT="3", HPC_RESUMABLE_LEAD="20", HPC_RESUMABLE="1", KAOS_LIB_SUPPORT='{"a":1}', KAOS_RESUME_REF=REF,
             # what the engine set before the step contract: nothing reads it, so nothing passes it on
             CHECKPOINT_BUCKET="b", KUBECORE_RUN_ID="run-1", OUTPUTS_REPO="outputs-other")
    rig.runner.run()
    job = slurm.submitted[0]["job"]
    env = dict(e.split("=", 1) for e in job["environment"])
    assert (job["name"], job["partition"], job["account"], job["qos"], job["time_limit"]) == \
        (NAME + "-01234567-a3", "gpu", "p1", "default", 720)
    assert job["current_working_directory"] == "/home/u1" and job["requeue"] is True
    assert (env["KAOS_ATTEMPT"], env["KAOS_RESUMABLE"], env["KAOS_RESUME_REF"]) == ("3", "1", CID)
    assert env["KAOS_RESUME_PREFIX"] == "kaos-ckpt/%s/model-training/000002.tar" % WF and env["HPC_GPUS"] == "4"
    assert env["KAOS_PROJID"] == "1" and env["KAOS_CKPT_BUDGET_PCT"] == "10" and "CKPT_B64" in env
    assert "MLFLOW_TRACKING_TOKEN" not in env and "wallet.jwt" not in " ".join(env.values()) and "LAKEFS_BEARER_TOKEN" not in env
    assert env["LAKEFS_ENDPOINT"] == "https://lakefs.example" and env["KAOS_OUTPUTS_REPO"] == "outputs-yolo"
    assert env["KAOS_LIB_SUPPORT"] == '{"a":1}' and "HANDBACK_B64" in env and "STAGEIN_B64" in env
    # The step contract: the one value the step receives, unchanged; the inputs to present; nothing of before.
    assert env["KAOS_STEP_CONTEXT"] == helpers.fixture("context-one-upstream.wire")
    assert env["KAOS_INPUTS"] == "dataset|dataset-default|%s||" % helpers.COMMIT, "not staged from a login node: in-job"
    gone = ("CHECKPOINT_BUCKET", "CHECKPOINT_PREFIX", "KUBECORE_RUN_ID", "KUBECORE_WORKFLOW_NAME", "OUTPUTS_REPO",
            "OUTPUTS_REF", "STEP_OUTPUTS", "STAGEOUT_B64", "DATASET_REPO", "DATASET_COMMIT", "DATASET_STAGED",
            "KAOS_COMMIT", "KAOS_LIB_LOCK")
    assert not [k for k in gone if k in env], "after the wave nothing sets a variable nothing reads"
    assert "ZITADEL_MACHINE_KEY" not in " ".join(job["environment"]), "the machine key never reaches the site (T-03)"
    assert job["kill_warning_signal"] == "USR1" and job["kill_warning_delay"]["number"] == 20 * 60
    assert slurm.submitted[0]["script"].startswith("#!/bin/bash -l\n# kaos-job v2 scope=-\n")
    assert "SCR=/scr" in slurm.submitted[0]["script"]


# PRD kaos#1911 CON-04 (fail closed, before GPU). Before: a job without a wallet was submitted without its
# data-plane environment, ran, and its outputs were silently never staged out.
@pytest.mark.parametrize("make, said", [
    (dict(wallet=""), "no tracking token could be minted for this job"),
    (dict(LAKEFS_EXTERNAL_URL=None), "no the project's lakeFS endpoint"),
    (dict(KAOS_APP=None), "no the app's outputs repository"),
])
def test_a_run_that_cannot_hand_its_result_back_is_never_submitted(rig, capsys, make, said):
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm, **make)
    with pytest.raises(SystemExit) as e:
        rig.runner.run()
    assert e.value.code == 0, "reported: the pod ends cleanly"
    assert slurm.submitted == [], "nothing is submitted to the site"
    run = rig.kube.run
    assert (run["state"], run["exitCode"], run["terminal"]) == ("FAILED", 243, True) and not run.get("siteJobID")
    assert said in run["message"] and "Nothing was submitted" in run["message"]
    assert "ERROR: ResultNotHandedBack:" in capsys.readouterr().out and "result" not in rig.kube.status


@pytest.mark.parametrize("make, said", [
    (dict(wallet=""), "no tracking token could be minted for this job"),
    (dict(LAKEFS_EXTERNAL_URL=None), "no the project's lakeFS endpoint"),
    (dict(KAOS_APP=None), "no the app's outputs repository"),
])
def test_a_run_that_cannot_hand_its_result_back_is_found_before_anything_is_staged(rig, make, said):
    """The token, the endpoint and the app are found first: not after the datasets and the image were staged."""
    staged = []
    rig.monkeypatch.setattr(runmod.staging, "stage_dataset", lambda *a, **kw: staged.append("dataset") or "")
    rig.monkeypatch.setattr(runmod.imagemod, "stage_image", lambda *a, **kw: staged.append("image") or "")
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm, **make)
    with pytest.raises(SystemExit):
        rig.runner.run()
    assert staged == [] and slurm.submitted == [] and slurm.cancelled == []
    assert said in rig.kube.run["message"]


def test_a_resubmit_that_cannot_hand_its_result_back_cancels_nothing(rig):
    """The queued job is replaced only when its replacement can be submitted: no token, no cancel."""
    slurm = FakeSlurm({"5001": [acc("PENDING", start=0)]})
    rig.make(slurm)
    rig.runner.jid = 5001
    rig.runner._mint = lambda: ""
    with pytest.raises(SystemExit) as e:
        rig.runner.resubmit("pull token expired")
    assert e.value.code == 0
    assert slurm.cancelled == [] and slurm.submitted == []
    run = rig.kube.run
    assert (run["state"], run["exitCode"], run["terminal"]) == ("FAILED", 243, True)
    assert "no tracking token could be minted for this job" in run["message"]


def test_a_resubmit_with_a_token_cancels_the_queued_job_and_submits_the_next(rig):
    slurm = FakeSlurm({"5001": [acc("PENDING", start=0)]})
    rig.make(slurm)
    rig.runner.jid = 5001
    rig.runner.stage_tried = True
    rig.runner.resubmit("pull token expired")
    assert slurm.cancelled == ["5001"] and len(slurm.submitted) == 1 and rig.runner.jid == 5001


def test_a_refused_submit_stops_the_runner_with_the_reason_and_reports_nothing(rig, capsys):
    class Refusing(FakeSlurm):
        def submit(self, body):
            raise slurmmod.Refused("HTTP 500 {'errors': [{'description': 'Invalid qos specification'}]}")
    rig.make(Refusing())
    with pytest.raises(SystemExit) as e:
        rig.runner.run()
    assert e.value.code == 1 and "Invalid qos specification" in capsys.readouterr().out
    assert rig.kube.run == {}


def test_staging_that_does_not_fit_the_quota_ends_the_attempt_insufficient_quota_without_submitting(rig, capsys):
    """AC-33: no site job, one terminal report (FAILED, exit 237, a plain message); the run is not a fallback."""
    slurm = FakeSlurm()
    rig.make(slurm)

    def no_room(cfg, inp, stager, mint, **kw):
        raise staging_mod.InsufficientQuota("not enough room on the project's scratch for dataset d@c")
    rig.monkeypatch.setattr(runmod.staging, "stage_dataset", no_room)
    assert rig.runner.run() == 0
    assert slurm.submitted == []
    run = rig.kube.run
    assert run["state"] == "FAILED" and run["exitCode"] == 237 and run["terminal"] is True
    assert run["message"].startswith("not enough room") and not run.get("siteJobID")
    assert "InsufficientQuota" in capsys.readouterr().out


def test_a_staging_tool_of_another_contract_ends_the_attempt_staging_mismatch_without_submitting(rig, capsys):
    """PRD kaos#1911 F-04: no site job, one terminal report (FAILED, exit 241, a plain message); not a fallback."""
    slurm = FakeSlurm()
    rig.make(slurm)

    def mismatch(cfg, inp, stager, mint, **kw):
        raise staging_mod.StagingMismatch("the site's staging tool and this runner speak different staging contracts")
    rig.monkeypatch.setattr(runmod.staging, "stage_dataset", mismatch)
    assert rig.runner.run() == 0
    assert slurm.submitted == []
    run = rig.kube.run
    assert run["state"] == "FAILED" and run["exitCode"] == 241 and run["terminal"] is True
    assert run["message"].startswith("the site's staging tool") and not run.get("siteJobID")
    assert "StagingMismatch" in capsys.readouterr().out


def test_a_dataset_with_a_reserved_name_ends_the_attempt_reserved_name_without_submitting(rig, capsys):
    """No site job, one terminal report (FAILED, exit 242, the object and the rule); not a fallback."""
    slurm = FakeSlurm()
    rig.make(slurm)

    def reserved(cfg, inp, stager, mint, **kw):
        raise staging_mod.ReservedName("dataset d@c has an object named '.kaos-ready'")
    rig.monkeypatch.setattr(runmod.staging, "stage_dataset", reserved)
    assert rig.runner.run() == 0
    assert slurm.submitted == []
    run = rig.kube.run
    assert run["state"] == "FAILED" and run["exitCode"] == 242 and run["terminal"] is True
    assert ".kaos-ready" in run["message"] and not run.get("siteJobID")
    assert "ReservedName" in capsys.readouterr().out


def test_an_image_that_does_not_fit_the_quota_also_ends_insufficient_quota(rig):
    slurm = FakeSlurm()
    rig.make(slurm)
    rig.monkeypatch.setattr(runmod.staging, "stage_dataset", lambda cfg, inp, st, mint, **kw: "")

    def no_room(img, tok, st, strict=False):
        assert strict, "the first submit is strict"
        raise staging_mod.InsufficientQuota("not enough room for the step image")
    rig.monkeypatch.setattr(runmod.imagemod, "stage_image", no_room)
    assert rig.runner.run() == 0
    assert slurm.submitted == [] and rig.kube.run["exitCode"] == 237


# ---------------------------------------------------------------- sharing, leases

def test_a_sharing_gpu_job_is_a_host_with_an_offer_window_and_inputs_in_its_script(rig):
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5", SLURM_TIME_LIMIT="240")
    rig.runner.run()
    sub = slurm.submitted[0]
    job = sub["job"]
    assert job["name"] == "kaos-a1b2c3d4e5-%s-model-training-01234567-a1" % WF
    assert sub["script"].split("\n")[1] == "# kaos-job v2 scope=a1b2c3d4e5"
    assert [e.split("=")[0] for e in job["environment"]] == ["PATH", "HOME", "USER"], "secrets leave the Slurm environment"
    assert "LAKEFS_BEARER_TOKEN" not in sub["script"] and "wallet.jwt" not in sub["script"] and "export KAOS_SLOTS_B64=" in sub["script"]
    assert job["time_limit"] == 480, "twice the step, below the class cap"
    assert job["begin_time"]["set"] and "requeue" not in job
    slurm2 = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm2, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5", SLURM_TIME_LIMIT="2000")
    rig.runner.run()
    assert slurm2.submitted[0]["job"]["time_limit"] == 2880, "capped by the class"


def test_the_leases_ride_in_the_job_comment(rig, monkeypatch):
    commit = "c0ffee12" + "0" * 56
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm)
    monkeypatch.setattr(runmod.imagemod, "stage_image", lambda img, tok, st, **kw: "/scr/kaos/images/k.tar")
    rig.runner.run()
    key = runmod.imagemod.image_key(rig.cfg.image)
    assert slurm.submitted[0]["job"]["comment"] == \
        "kaos-commit=" + commit + " kaos-image=" + key + " kaos-ckpt-lease=%s/model-training" % WF
    env = dict(e.split("=", 1) for e in slurm.submitted[0]["job"]["environment"])
    assert env["IMAGE_STAGED"] == "/scr/kaos/images/k.tar" and env["KAOS_LEASES"] == "kaos-commit=" + commit
    # Two inputs: two leases, one word each (the staging tool finds every commit with one pattern).
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm, HPC_INPUTS=json.dumps([{"name": "labels", "repo": "dataset-labels", "ref": "v3", "commit": "2" * 64},
                                           {"name": "embeddings", "repo": "dataset-embeddings", "commit": "3" * 64}]))
    rig.runner.run()
    assert slurm.submitted[0]["job"]["comment"] == \
        "kaos-commit=%s kaos-commit=%s kaos-image=%s kaos-ckpt-lease=%s/model-training" % ("2" * 64, "3" * 64, key, WF)
    env = dict(e.split("=", 1) for e in slurm.submitted[0]["job"]["environment"])
    assert env["KAOS_LEASES"] == "kaos-commit=%s kaos-commit=%s" % ("2" * 64, "3" * 64)
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    # no input, nothing staged (the SIF may be resident): the image lease is still there (AC-65)
    rig.make(slurm, HPC_INPUTS="[]")
    monkeypatch.setattr(runmod.imagemod, "stage_image", lambda img, tok, st, **kw: "")
    rig.runner.run()
    env = dict(e.split("=", 1) for e in slurm.submitted[0]["job"]["environment"])
    assert env["KAOS_INPUTS"] == "" and "KAOS_LEASES" not in env
    assert slurm.submitted[0]["job"]["comment"] == "kaos-image=%s kaos-ckpt-lease=%s/model-training" % (key, WF)


def test_the_image_cleanup_runs_when_the_attempt_is_over_and_never_fails_it(rig, monkeypatch):
    """AC-65: after the job ends the runner asks the stager for its cleanup (tars of ended jobs, superseded
    SIFs); image.cleanup_images itself never raises (test_image.py)."""
    asked = []
    monkeypatch.setattr(runmod.imagemod, "cleanup_images", lambda stager: asked.append(stager))
    rig.make(FakeSlurm({"5001": [acc("COMPLETED")]}))
    assert rig.runner.run() == 0 and asked == [rig.runner.stager]


# ---------------------------------------------------------------- re-attach: never a second submission

def test_a_restarted_runner_adopts_the_active_job_by_key(rig):
    slurm = FakeSlurm({"5001": [acc("RUNNING"), acc("COMPLETED")]}, active=5001)
    rig.make(slurm, status={"run": {"attempt": 1, "siteJobID": "5001", "state": "PENDING", "logOffset": 77}})
    assert rig.runner.run() == 0
    assert slurm.submitted == [] and rig.kube.run["terminal"] is True and rig.kube.run["siteJobID"] == "5001"
    assert rig.logs.job == "5001"


def test_the_log_offset_of_the_adopted_job_is_where_the_stream_resumes(rig):
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]}, active=5001)
    stager = type("S", (), {"have_key": lambda s: False, "calls": [],
                            "__call__": lambda s, w, feed=None, quiet=False: (s.calls.append(w) or
                                                                              (0, [{"event": "log", "offset": 177, "data": ""}]))})()
    rig.make(slurm, status={"run": {"attempt": 1, "siteJobID": "5001", "logOffset": 77}}, stager=stager)
    rig.runner.run()
    assert ["log", "--job", "5001", "--offset", 77, "--max", logsmod.MAX_BYTES] in stager.calls


def test_a_job_that_ended_while_no_runner_watched_is_adopted_not_resubmitted(rig):
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]}, active=None)
    rig.make(slurm, status={"run": {"attempt": 1, "siteJobID": "5001", "state": "RUNNING"}})
    assert rig.runner.run() == 0
    assert slurm.submitted == [], "the previous runner reported 5001: that is this attempt's job, finished"
    assert rig.kube.run["state"] == "COMPLETED" and rig.kube.run["terminal"]


def test_a_job_this_runner_cancelled_for_a_resubmit_is_not_adopted(rig):
    slurm = FakeSlurm({"5001": [acc("CANCELLED")], "5002": [acc("COMPLETED")]}, active=None)
    slurm.next_id = 5001
    rig.make(slurm, status={"run": {"attempt": 1, "siteJobID": "5001", "state": "PENDING"}})
    rig.runner.run()
    assert len(slurm.submitted) == 1 and rig.kube.run["siteJobID"] == "5002"


def test_another_attempts_job_is_never_adopted(rig):
    slurm = FakeSlurm({"5001": [acc("COMPLETED")], "5002": [acc("COMPLETED")]}, active=None)
    slurm.next_id = 5001
    rig.make(slurm, KAOS_ATTEMPT="2", status={"run": {"attempt": 1, "siteJobID": "5001", "terminal": True}})
    rig.runner.run()
    assert len(slurm.submitted) == 1 and rig.kube.run["attempt"] == 2 and rig.kube.run["siteJobID"] == "5002"


def test_an_attempt_that_already_reported_its_end_does_nothing(rig):
    slurm = FakeSlurm({})
    rig.make(slurm, status={"run": {"attempt": 1, "siteJobID": "5001", "state": "COMPLETED", "terminal": True}})
    assert rig.runner.run() == 0
    assert slurm.submitted == [] and slurm.accounting_calls == [] and rig.kube.patches() == []


def test_a_deleted_job_means_nothing_to_run(rig, capsys):
    slurm = FakeSlurm({})
    r = rig.make(slurm)
    r.kube.job = None
    assert r.runner.run() == 0 and slurm.submitted == []
    assert "is gone" in capsys.readouterr().out


# ---------------------------------------------------------------- no continuation submission (D-44: the controller decides)

def _ckpt_comment(seq=3, info=None):
    note = "kaos-commit=c0ffee12 kaos-ckpt-lease=%s/model-training kaos-ckpt=%s kaos-ckpt-path=kaos-ckpt/%s/model-training/%06d.tar" % (
        WF, CID, WF, seq)
    info = {"p": [3, 40], "pt": "epoch=3 step=40", "d": "dd", "b": 1000, "sb": 2000, "pb": 9000} if info is None else info
    return note + " kaos-ckpt-info=" + urllib.parse.quote(json.dumps(info, separators=(",", ":")), safe="")


def test_a_checkpoint_copy_is_reported_and_the_runner_exits_without_submitting_the_continuation(rig):
    slurm = FakeSlurm({"5001": [acc("FAILED", rc=85, comment=_ckpt_comment())]})
    rig.make(slurm, HPC_RESUMABLE_LEAD="20")
    assert rig.runner.run() == 0
    assert len(slurm.submitted) == 1, "one attempt per runner: the next job is the controller's decision (D-44)"
    assert rig.kube.run["exitCode"] == 85 and rig.kube.run["terminal"] is True
    assert rig.kube.run["checkpointRef"] == "scratch://kaos-ckpt/%s/model-training/000003.tar#%s" % (WF, CID)
    assert rig.kube.run["checkpoint"] == {"progressValues": [3, 40], "progressText": "epoch=3 step=40", "digest": "dd",
                                          "bytes": 1000, "stepBytes": 2000, "projectBytes": 9000}
    assert "result" not in rig.kube.status and rig.net.fetched == [], "a failed step publishes nothing"


@pytest.mark.parametrize("state,rc", [("TIMEOUT", None), ("NODE_FAIL", None), ("PREEMPTED", None), ("BOOT_FAIL", None),
                                      ("REVOKED", None), ("FAILED", 236), ("FAILED", 85)])
def test_every_recoverable_end_reports_the_copy_the_job_left(rig, state, rc):
    slurm = FakeSlurm({"5001": [acc(state, rc=rc, comment=_ckpt_comment())]})
    rig.make(slurm)
    assert rig.runner.run() == 0
    assert rig.kube.run["checkpointRef"].endswith("#" + CID) and rig.kube.run["checkpoint"]["progressValues"] == [3, 40]


@pytest.mark.parametrize("state,rc", [("FAILED", 1), ("OUT_OF_MEMORY", None)])
def test_the_steps_own_error_is_reported_with_its_copy_for_a_retry(rig, capsys, state, rc):
    # PRD 2649 F-80, AC-114. The controller never continues it by itself (PRD kaos#1911 D-74).
    slurm = FakeSlurm({"5001": [acc(state, rc=rc, comment=_ckpt_comment())]})
    rig.make(slurm)
    rig.runner.run()
    assert len(slurm.submitted) == 1, "the runner repeats nothing"
    assert rig.kube.run["terminal"] is True and rig.kube.run["state"] == state
    assert rig.kube.run["checkpointRef"].endswith("#" + CID) and rig.kube.run["checkpoint"]["progressValues"] == [3, 40]
    out = capsys.readouterr().out
    assert "a Retry of the run continues from it" in out and "the controller decides whether" not in out


@pytest.mark.parametrize("state,rc", [("CANCELLED", 85), ("COMPLETED", 0)])
def test_a_cancel_or_a_success_is_never_reported_with_a_copy(rig, state, rc):
    slurm = FakeSlurm({"5001": [acc(state, rc=rc, comment=_ckpt_comment())]})
    rig.make(slurm)
    rig.runner.run()
    assert "checkpointRef" not in rig.kube.run


@pytest.mark.parametrize("comment, why", [
    ("kaos-commit=c0ffee12", "the job comment names no checkpoint copy"),
    ("kaos-ckpt=%s kaos-ckpt-path=kaos-ckpt/other-wf/model-training/000001.tar" % CID, "the job comment names no checkpoint copy"),   # another step's
    ("kaos-ckpt=nothex kaos-ckpt-path=kaos-ckpt/%s/model-training/000001.tar" % WF, "the job comment names no checkpoint copy"),
    ("kaos-ckpt=%s kaos-ckpt-path=../../etc/passwd" % CID, "the job comment names no checkpoint copy"),
])
def test_exit_85_without_a_valid_copy_of_this_step_reports_no_ref(rig, capsys, comment, why):
    slurm = FakeSlurm({"5001": [acc("FAILED", rc=85, comment=comment)]})
    rig.make(slurm, HPC_RESUMABLE_LEAD="20")
    assert rig.runner.run() == 0 and len(slurm.submitted) == 1
    assert rig.kube.run["terminal"] is True and "checkpointRef" not in rig.kube.run
    assert why in capsys.readouterr().out


def test_the_exit_85_message_does_not_blame_the_lead_when_the_comment_is_all_that_is_missing(rig, capsys):
    # Live job 5433318: the copy was made, only its comment words were lost. The message names both causes.
    rig.make(FakeSlurm({"5001": [acc("FAILED", rc=85, comment="kaos-commit=c0ffee12 kaos-image=e882f17eaa4ee41b")]}),
             HPC_RESUMABLE_LEAD="20")
    rig.runner.run()
    out = capsys.readouterr().out
    assert "only its entry in the job comment is missing" in out and "no copy was made in time" in out


def test_a_node_failure_with_no_copy_reports_no_ref_and_does_not_wait_for_one(rig):
    slurm = FakeSlurm({"5001": [acc("NODE_FAIL", rc=None, comment="kaos-commit=c0ffee12")]})
    rig.make(slurm)
    assert rig.runner.run() == 0 and "checkpointRef" not in rig.kube.run and rig.kube.run["state"] == "NODE_FAIL"


def test_lagging_accounting_is_covered_by_slurmctld(rig):
    slurm = FakeSlurm({"5001": [acc("FAILED", rc=85, comment="kaos-commit=c0ffee12")]},
                      live={"5001": {"comment": _ckpt_comment()}})
    rig.make(slurm, HPC_RESUMABLE_LEAD="20")
    rig.runner.run()
    assert "checkpointRef" in rig.kube.run


def test_the_submitted_comment_leases_the_steps_checkpoint_copies(rig):
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm)
    rig.runner.run()
    assert "kaos-ckpt-lease=%s/model-training" % WF in slurm.submitted[0]["job"]["comment"]


def test_a_skipped_periodic_copy_is_reported_while_the_job_runs(rig):
    info = {"sb": 10, "pb": 20, "sk": "skipped the periodic copy: it would take the project over 80% of its scratch space"}
    slurm = FakeSlurm({"5001": [acc("RUNNING", comment=_ckpt_comment(info=info)), acc("COMPLETED")]})
    rig.make(slurm)
    rig.runner.run()
    running = [c[2]["status"]["run"] for c in rig.kube.patches() if c[2]["status"].get("run", {}).get("state") == "RUNNING"]
    assert running and running[0]["checkpoint"]["skippedReason"].startswith("skipped the periodic copy")


# ---------------------------------------------------------------- resubmits inside one attempt

def test_a_pull_failure_resubmits_with_fresh_credentials_within_the_same_attempt(rig, capsys):
    slurm = FakeSlurm({"5001": [acc("FAILED", rc=231, comment="err231:pull|")], "5002": [acc("COMPLETED")]})
    rig.make(slurm)
    rig.runner.run()
    assert len(slurm.submitted) == 2 and rig.kube.run["siteJobID"] == "5002" and rig.kube.run["attempt"] == 1
    assert "pull failed - resubmitting" in capsys.readouterr().out
    first = next(c for c in rig.kube.patches() if c[2]["status"].get("run", {}).get("siteJobID") == "5001")
    assert first[2]["status"]["run"]["terminal"] is None, "a resubmit does not end the attempt"
    assert rig.kube.run["terminal"] is True and rig.kube.run["state"] == "COMPLETED"


def test_pull_resubmits_are_bounded(rig):
    slurm = FakeSlurm({str(5001 + i): [acc("FAILED", rc=231)] for i in range(5)})
    rig.make(slurm)
    rig.runner.run()
    assert len(slurm.submitted) == 1 + runmod.PULL_RESUBMITS
    assert rig.kube.run["terminal"] is True and rig.kube.run["exitCode"] == 231


def test_the_dataset_staging_record_is_reported_from_the_first_report_on(rig):
    """The follower prints it as one line: it must be in status.run while the job still queues."""
    slurm = FakeSlurm({"5001": [acc("PENDING"), acc("COMPLETED")]})
    rig.make(slurm)
    rec = {"repo": "ds", "commit": "c2" * 6, "kind": "delta", "files": 3, "bytes": 1234, "seconds": 12}
    rig.monkeypatch.setattr(runmod.staging, "stage_dataset",
                            lambda cfg, inp, st, mint, info=None, **kw: info.update(rec) or "/scr/kaos/p/datasets/ds/c2")
    rig.runner.run()
    runs = [c[2]["status"]["run"] for c in rig.kube.patches() if "run" in c[2]["status"]]
    assert runs[0]["state"] == "PENDING" and runs[0]["staged"] == [rec] and runs[-1]["staged"] == [rec]
    env = dict(e.split("=", 1) for e in slurm.submitted[0]["job"]["environment"])
    assert env["KAOS_INPUTS"] == "dataset|dataset-default|%s|/scr/kaos/p/datasets/ds/c2|" % helpers.COMMIT, \
        "the job is told where the resident copy of each input is"


def test_a_long_wait_in_the_queue_never_replaces_a_job_for_its_token(rig, monkeypatch):
    """D-76: the tracker's token is a file replaced while the job waits, so no wait however long replaces the job."""
    slurm = FakeSlurm({"5001": [acc("PENDING")] * 5 + [acc("COMPLETED")]})
    rig.make(slurm, SLURM_TIME_LIMIT="2880")
    clock = [100.0]
    monkeypatch.setattr(runmod.time, "time", lambda: clock[0])
    rig.runner.sleep = lambda s: clock.__setitem__(0, clock[0] + 6 * 3600)     # every poll takes six hours
    rig.runner.run()
    assert slurm.cancelled == [] and len(slurm.submitted) == 1 and not rig.kube.run.get("queueReplaced")


def test_the_replacement_of_a_queued_job_is_reported_with_both_ids_and_the_queued_seconds(rig, monkeypatch):
    """AC-35: the queue place lost to a replacement is recorded in status.run, not only in the log."""
    taken = acc("PENDING", comment="kaos-commit=c0ffee12 kaos-state=taken host=4000 slot=1 attempt=1")
    slurm = FakeSlurm({"5001": [taken], "5002": [acc("COMPLETED")]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    clock = [100.0]
    monkeypatch.setattr(runmod.time, "time", lambda: clock[0])
    monkeypatch.setattr(runmod, "host_gone", lambda slurm, host: True)
    rig.runner.sleep = lambda s: clock.__setitem__(0, clock[0] + 3600)
    rig.runner.run()
    assert slurm.cancelled == ["5001"] and rig.kube.run["siteJobID"] == "5002"
    (rec,) = rig.kube.run["queueReplaced"]
    assert (rec["oldSiteJobID"], rec["newSiteJobID"], rec["reason"]) == ("5001", "5002", "HostLost")
    assert rec["at"].endswith("Z") and rig.kube.run["queueReplacedCount"] == 1


def test_a_job_a_host_took_is_never_replaced_while_the_host_lives(rig, monkeypatch):
    taken = acc("PENDING", comment="kaos-commit=c0ffee12 kaos-state=taken host=4000 slot=1 attempt=1")
    done = acc("RUNNING", comment="kaos-state=done rc=0 host=4000")
    slurm = FakeSlurm({"5001": [taken, done], "4000": [acc("RUNNING")]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    rig.runner.run()
    assert slurm.cancelled == [] and len(slurm.submitted) == 1
    assert rig.kube.run["state"] == "COMPLETED" and rig.kube.run["exitCode"] == 0 and rig.kube.run["terminal"]
    patch = next(c for c in rig.kube.patches() if c[2]["status"].get("run", {}).get("hostSiteJobID"))
    assert patch[2]["status"]["run"]["hostSiteJobID"] == "4000" and patch[2]["status"]["run"]["slot"] == 1


def test_a_guest_that_never_started_reports_its_host_slot_and_an_end(rig, monkeypatch):
    """Live 2026-11-06: the guest's record had a NO_VAL start, no end, and a done comment naming the host."""
    taken = acc("PENDING", comment="kaos-state=taken host=5427313 slot=2 attempt=1")
    done = acc("CANCELLED", comment="kaos-state=done rc=0 host=5427313", start=4294967294, end=0)
    slurm = FakeSlurm({"5001": [taken, done], "5427313": [acc("RUNNING")]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    monkeypatch.setattr(runmod.time, "time", lambda: 1762304400.0)
    rig.runner.run()
    run = rig.kube.run
    assert run["terminal"] and run["hostSiteJobID"] == "5427313" and run["slot"] == 2
    assert "startTime" not in run, "NO_VAL is not a start"
    assert run["endTime"] == "2025-11-05T01:00:00Z", "no end from Slurm: when the runner saw it over"


def test_a_guest_reports_the_step_start_its_host_wrote(rig, monkeypatch):
    """D-67: a guest's own job never starts; the start its host wrote is its step's, so its run time is a sample."""
    taken = acc("PENDING", comment="kaos-state=taken host=5439966 slot=0 attempt=1")
    done = acc("CANCELLED", comment="kaos-state=done rc=0 host=5439966 start=1762300800", start=4294967294, end=1762301700)
    rig.make(FakeSlurm({"5001": [taken, done], "5439966": [acc("RUNNING")]}), HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    rig.runner.run()
    run = rig.kube.run
    assert (run["startTime"], run["endTime"], run["hostSiteJobID"]) == ("2025-11-05T00:00:00Z", "2025-11-05T00:15:00Z", "5439966")


def test_a_host_that_died_with_the_job_starts_it_over_bounded(rig):
    taken = acc("PENDING", comment="kaos-state=taken host=4000 slot=0 attempt=1")
    slurm = FakeSlurm({"5001": [taken], "5002": [acc("COMPLETED")], "4000": [acc("NODE_FAIL")]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    rig.runner.run()
    assert slurm.cancelled == ["5001"] and len(slurm.submitted) == 2 and rig.kube.run["siteJobID"] == "5002"


def test_a_resubmit_replaces_the_log_and_clears_its_offset(rig):
    files = {"5001": b"queued\n", "5002": b"new\n"}
    from test_logs import LogStager
    slurm = FakeSlurm({"5001": [acc("FAILED", rc=231)], "5002": [acc("COMPLETED")]})
    rig.make(slurm, stager=LogStager(files))
    rig.runner.run()
    msgs = [(json.loads(l)["hpc_job"], json.loads(l)["msg"]) for l in rig.out]
    assert msgs == [("5001", "queued"), ("5002", "new")]
    assert rig.kube.run["logOffset"] == 4, "the new job's offset, not the old job's"


# ---------------------------------------------------------------- outputs

# ---------------------------------------------------------------- the result hand-back (PRD kaos#1911 CON-04, X-2)
#
# Before the step contract a step's outputs came back through four places that each turned a failure into
# "no output": the job script ran the upload only when three variables were set and printed "stage-out failed"
# when it failed (jobscript.py), the upload skipped a file it did not find (payload/stageout.py), the runner
# skipped the fetch without a wallet or an endpoint and printed "not staged out (default {})" when a fetch
# failed (runner.py fetch_outputs), and the follower wrote "{}" for whatever was missing (follower/run.go
# writeOutputs). The job stayed COMPLETED and the next step read "{}". Each of these now fails the job.

def _ended_well(rig, **handed):
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm)
    rig.net.handed.update(handed)
    assert rig.runner.run() == 0
    return rig.kube.run, rig.kube.status


def test_a_step_that_ends_well_without_a_result_fails_the_job_naming_that(rig, capsys):
    """As on the cluster, where a step that succeeds without its result file fails: nothing stands in for it."""
    run, status = _ended_well(rig, **{"5001": None})      # the job handed back the record "the step wrote none"
    assert (run["state"], run["exitCode"], run["terminal"]) == ("FAILED", 243, True) and "result" not in status
    assert "wrote no result (/work/output/kaos-result.json)" in run["message"] and "kaos_lib.step.result()" in run["message"]
    assert [n.rsplit("/", 1)[1] for n in rig.net.fetched] == ["kaos-result.json", "kaos-result.absent"]
    assert rig.net.deleted, "the hand-off branch is deleted"


def test_a_result_that_did_not_arrive_fails_the_job_and_is_never_no_result(rig, capsys):
    rig.net.ok_by_default = False      # neither the file nor the record: the hand-back did not happen
    run, status = _ended_well(rig)
    assert (run["state"], run["exitCode"], run["terminal"]) == ("FAILED", 243, True) and "result" not in status
    assert "handed back neither a result nor the record that the step wrote none" in run["message"]
    assert "site job 5001" in run["message"] and "ERROR: ResultNotHandedBack:" in capsys.readouterr().out


def test_a_result_that_cannot_be_fetched_is_asked_again_and_then_fails_the_job(rig, capsys):
    rig.net.fail = [503] * 10
    rig.net.handed["5001"] = helpers.fixture("result-ok.wire").encode()
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm)
    assert rig.runner.run() == 0
    run = rig.kube.run
    assert (run["state"], run["exitCode"]) == ("FAILED", 243) and "result" not in rig.kube.status
    assert "could not be fetched from lakeFS after 4 tries (lakeFS answered HTTP 503)" in run["message"]
    assert len(rig.net.fetched) == runmod.RESULT_FETCH_TRIES
    # A blip is not a failure: the fourth try reads it.
    rig.net.fail, rig.net.fetched[:], rig.net.branch_gone = [503, 500, 502], [], False   # a new run: a new branch
    rig.make(FakeSlurm({"5001": [acc("COMPLETED")]}))
    assert rig.runner.run() == 0
    assert rig.kube.run["state"] == "COMPLETED" and rig.kube.status["result"] == helpers.fixture("result-ok.wire")


@pytest.mark.parametrize("raw, said", [
    (b"\xff\xfe not text", "is not JSON"),
    (b'{"version":1,"status":"ok"', "is not JSON"),
    (b"[]", "not a JSON object"),
    (b"{}", "has version None"),                                  # the old silent default, as a result file
    (b'{"version":2,"status":"ok","values":{},"reads":[],"writes":[]}', "has version 2"),
    (helpers.fixture("result-absent.wire").encode(), "has status 'absent'"),   # a step never writes the sentinel
    (b'{"version":1,"status":"ok","reads":[],"writes":[]}', "no `values`"),
    (b'{"version":1,"status":"ok","values":{},"reads":{},"writes":[]}', "no `reads`"),
    (b'{"version":1,"status":"ok","values":{},"reads":[]}', "no `writes`"),
    (b'{"version":1,"status":"ok","values":{"x":NaN},"reads":[],"writes":[]}', "is not JSON"),
    (json.dumps({"version": 1, "status": "ok", "values": {"blob": "x" * 9000}, "reads": [], "writes": []}).encode(),
     "more than the 8192 (8 KiB) a result may cost"),
])
def test_a_result_file_that_is_not_a_result_fails_the_job_naming_what_is_wrong(rig, capsys, raw, said):
    run, status = _ended_well(rig, **{"5001": raw})
    assert (run["state"], run["exitCode"], run["terminal"]) == ("FAILED", 244, True) and "result" not in status
    assert said in run["message"] and "No result was published" in run["message"]
    assert "ERROR: InvalidResult:" in capsys.readouterr().out
    assert rig.net.deleted, "the hand-off branch is deleted all the same"


def test_a_result_is_published_in_wire_form_whatever_the_step_wrote(rig):
    pretty = json.dumps(json.loads(helpers.fixture("result-ok.json")), indent=2, ensure_ascii=False).encode()
    run, status = _ended_well(rig, **{"5001": pretty})
    assert run["state"] == "COMPLETED" and status["result"] == helpers.fixture("result-ok.wire")


@pytest.mark.parametrize("state, rc", [("FAILED", 1), ("FAILED", 243), ("TIMEOUT", None), ("CANCELLED", None),
                                       ("OUT_OF_MEMORY", None)])
def test_a_step_that_did_not_end_well_publishes_nothing_whatever_it_wrote(rig, state, rc):
    slurm = FakeSlurm({"5001": [acc(state, rc=rc)]})
    rig.make(slurm)
    rig.net.handed["5001"] = helpers.fixture("result-ok.wire").encode()
    assert rig.runner.run() == 0
    assert rig.kube.run["state"] == state and "result" not in rig.kube.status
    assert rig.net.fetched == [], "the result of a step that did not end well is not even read"


def test_only_this_site_jobs_result_is_taken(rig):
    """A resubmit replaces the site job of the attempt (5001 -> 5002). What 5001 handed back is not 5002's."""
    rig.net.ok_by_default = False
    rig.net.handed["4999"] = helpers.fixture("result-ok.wire").encode()     # an earlier attempt's or a replaced job's
    run, status = _ended_well(rig)
    assert (run["state"], run["exitCode"]) == ("FAILED", 243) and "result" not in status
    assert all("/5001/" in n for n in rig.net.fetched)


def test_a_job_that_ended_243_on_the_node_is_reported_with_what_its_hand_back_said(rig):
    """The job script ends 243 when its hand-back program fails; that program's last line is in the job log."""
    slurm = FakeSlurm({"5001": [acc("FAILED", rc=243)]})

    class LogStager(NoStager):
        def __call__(self, words, feed=None, quiet=False):
            import base64
            if words[0] != "log":
                return super().__call__(words, feed, quiet)
            data = b"epoch 3 done\nresult hand-back: lakeFS did not take the step's result (POST https://l/x): HTTP 507 full\n"
            return 0, [{"event": "log", "offset": len(data), "data": base64.b64encode(data[int(words[4]):]).decode()}]
    rig.make(slurm, stager=LogStager())
    assert rig.runner.run() == 0
    run = rig.kube.run
    assert (run["state"], run["exitCode"]) == ("FAILED", 243) and "result" not in rig.kube.status
    assert "could not hand back its result: lakeFS did not take the step's result" in run["message"] and "HTTP 507" in run["message"]


def test_a_guest_on_a_shared_node_hands_its_result_back_like_a_job_alone(rig):
    """The host cancels the guest's job with the step's exit code in the comment; its result is under the guest's id."""
    done = "kaos-state=done host=7000 slot=1 rc=0 start=1762300800"
    slurm = FakeSlurm({"5001": [acc("PENDING", comment="kaos-state=taken host=7000 slot=1"), acc("CANCELLED", comment=done)]},
                      live={"5001": {"comment": done}})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    rig.net.handed["5001"] = helpers.fixture("result-model.wire").encode()
    rig.monkeypatch.setattr(runmod, "host_gone", lambda slurm, host: False)
    assert rig.runner.run() == 0
    assert rig.kube.run["state"] == "COMPLETED" and rig.kube.status["result"] == helpers.fixture("result-model.wire")


def test_a_long_job_gets_a_fresh_key_for_its_result(rig, monkeypatch):
    """The key obtained at submit ends in an hour; the hand-back of a 12 h job is read with a new one."""
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    r = rig.make(slurm)
    r.keys.expires = 100.0 + 1e9           # a key the clock below has passed by the end of the job
    clock = [100.0]
    r.runner.clock = lambda: clock[0]
    seen = []

    def handed(name):
        seen.append(r.runner.current_key().secret)
        return helpers.fixture("result-model.wire").encode() if name == "kaos-result.json" else None
    monkeypatch.setattr(r.runner, "handed_back", handed)
    r.runner.prepare_handback()
    first = r.runner.key.secret
    r.keys.expires = 1e12
    clock[0] = 100.0 + 1e9 + 1
    r.runner.fetch_result()
    assert seen and first not in seen, "the key obtained at submit had expired by the end of the job"


# ---------------------------------------------------------------- SIGTERM (the controller deleted the runner Job)

def _term(rig, slurm, cancel, state="PENDING"):
    r = rig.make(slurm)
    r.runner.jid = "5001"
    if cancel:
        r.kube.job["metadata"]["annotations"] = {"hpc.kaos.io/cancel-requested": "2026-11-06T10:00:00Z"}
    return r


@pytest.mark.parametrize("state", ["PENDING", "RUNNING"])
def test_sigterm_with_a_cancel_request_stops_the_site_job_and_leaves_its_end_to_the_sweep(rig, state):
    """PRD 2649 AC-119: the site has only taken the cancel. A terminal report now would erase the known start and
    end the controller's check before the site gave the job's times."""
    slurm = FakeSlurm({}, live={"5001": {"job_state": [state]}})
    r = _term(rig, slurm, True)
    known = {"attempt": 1, "siteJobID": "5001", "state": state, "startTime": "2025-11-05T00:00:00Z", "logOffset": 7,
             "checkpoint": {"digest": "d1"}, "gpuUtilization": [{"gpu": 0, "last": 10, "max": 90}]}
    r.kube.job["status"] = {"run": dict(known)}
    with pytest.raises(SystemExit) as e:
        r.runner.on_term(15, None)
    assert e.value.code == 143 and slurm.cancelled == ["5001"]
    run = r.kube.run
    assert run.pop("cancelAcceptedAt"), "the controller learns that the site took the cancel"
    assert run == known, "all other fields stay, and nothing says the job is over"


def test_the_accepted_cancel_of_an_attempt_that_never_reported_takes_nothing_from_the_earlier_attempt(rig):
    r = rig.make(FakeSlurm({}, live={"5002": {"job_state": ["RUNNING"]}}), KAOS_ATTEMPT="2")
    r.runner.jid = "5002"
    r.kube.job["metadata"]["annotations"] = {"hpc.kaos.io/cancel-requested": "2026-11-06T10:00:00Z"}
    r.kube.job["status"] = {"attempt": 2, "run": {"attempt": 1, "siteJobID": "5001", "state": "FAILED", "terminal": True,
                                                  "exitCode": 1, "startTime": "2025-11-05T00:00:00Z"}}
    with pytest.raises(SystemExit):
        r.runner.on_term(15, None)
    run = r.kube.run
    assert run.pop("cancelAcceptedAt")
    assert run == {"attempt": 2, "siteJobID": "5002"}


def test_a_runner_pod_started_after_the_stop_submits_nothing(rig):
    """The stopped pod cancelled the site job; a replacement of it must not start another one."""
    r = rig.make(FakeSlurm({}))
    r.kube.job["metadata"]["annotations"] = {"hpc.kaos.io/cancel-requested": "2026-11-06T10:00:00Z"}
    assert r.runner.run() == 0
    assert r.slurm.submitted == [] and r.kube.patches() == []


def test_sigterm_without_a_cancel_request_leaves_the_site_job_for_the_next_runner(rig):
    slurm = FakeSlurm({}, live={"5001": {"job_state": ["PENDING"]}})
    r = _term(rig, slurm, False)
    with pytest.raises(SystemExit) as e:
        r.runner.on_term(15, None)
    assert e.value.code == 143 and slurm.cancelled == [] and r.kube.run == {}, "no cancel, no terminal report"


def test_sigterm_with_an_unreadable_job_does_not_cancel(rig):
    slurm = FakeSlurm({}, live={"5001": {"job_state": ["PENDING"]}})
    r = _term(rig, slurm, True)
    r.kube.fail = [500, OSError("reset"), 503]       # the first read and both retries fail
    with pytest.raises(SystemExit) as e:
        r.runner.on_term(15, None)
    assert e.value.code == 143 and slurm.cancelled == [] and r.kube.run == {}
    assert len([c for c in r.kube.calls if c[0] == "GET"]) == 3


def test_a_cancel_check_that_works_on_a_retry_still_cancels(rig):
    slurm = FakeSlurm({}, live={})
    r = _term(rig, slurm, True)
    r.kube.fail = [500]
    with pytest.raises(SystemExit) as e:
        r.runner.on_term(15, None)
    assert e.value.code == 143 and slurm.cancelled == ["5001"]


def test_sigterm_during_staging_just_exits(rig):
    r = rig.make(FakeSlurm({}))
    with pytest.raises(SystemExit) as e:
        r.runner.on_term(15, None)
    assert e.value.code == 143


def test_sigterm_saves_the_log_offset_for_the_next_runner(rig):
    from test_logs import LogStager
    slurm = FakeSlurm({}, live={"5001": {"job_state": ["RUNNING"]}})
    r = rig.make(slurm, stager=LogStager({"5001": b"one\ntwo\npar"}))
    r.runner.jid = "5001"
    r.logs.attach("5001", 0)
    r.logs.poll()
    with pytest.raises(SystemExit):
        r.runner.on_term(15, None)
    assert r.kube.run["logOffset"] == len(b"one\ntwo\n")


def test_a_failing_state_poll_is_transient(rig, capsys):
    class Flaky(FakeSlurm):
        n = 0

        def accounting(self, jid):
            Flaky.n += 1
            if Flaky.n < 3:
                raise OSError("502")
            return super().accounting(jid)
    slurm = Flaky({"5001": [acc("COMPLETED")]})
    rig.make(slurm)
    assert rig.runner.run() == 0
    assert capsys.readouterr().out.count("poll error (transient)") == 2


def test_main_builds_the_runner_from_the_environment(monkeypatch):
    seen = {}
    monkeypatch.setattr(runmod.Runner, "run", lambda self: seen.setdefault("cfg", self.cfg) and 0)
    assert runmod.main(dict(helpers.BASE_ENV)) == 0
    assert seen["cfg"].job_name == "hpc-0123456789abcdef0123"


# ---------------------------------------------------------------- lanes (PRD-HPC-1461 D-68)

class LaneSlurm(FakeSlurm):
    """Refuses the first submits with the given texts; records a copy of every body."""

    def __init__(self, refusals=(), **kw):
        super().__init__(**kw)
        self.refusals = list(refusals)

    def submit(self, body):
        import copy
        self.submitted.append(copy.deepcopy(body))
        if self.refusals:
            raise slurmmod.Refused(self.refusals.pop(0))
        self.next_id += 1
        return {"job_id": self.next_id, "errors": []}


def test_a_lane_is_submitted_with_its_qos_and_reservation_and_reported(rig):
    slurm = LaneSlurm(jobs={"5001": [acc("COMPLETED")]})
    rig.make(slurm, HPC_QOS="dev", HPC_RESERVATION="gpudev", SLURM_TIME_LIMIT="120")
    rig.runner.run()
    assert len(slurm.submitted) == 1
    job = slurm.submitted[0]["job"]
    assert (job["qos"], job["reservation"], job["time_limit"]) == ("dev", "gpudev", 120)
    assert (rig.kube.run["qos"], rig.kube.run.get("reservation")) == ("dev", "gpudev")


def test_without_a_lane_the_class_qos_is_used_reported_and_no_reservation_is_sent(rig):
    slurm = LaneSlurm(jobs={"5001": [acc("COMPLETED")]})
    rig.make(slurm)
    rig.runner.run()
    assert "reservation" not in slurm.submitted[0]["job"] and slurm.submitted[0]["job"]["qos"] == "default"
    assert rig.kube.run["qos"] == "default" and rig.kube.run.get("reservation") is None


@pytest.mark.parametrize("text", [
    "HTTP 500 {'errors': [{'error': 'Job violates accounting/QOS policy (job submit limit, user's size and/or time limits)'}]}",
    "HTTP 500 {'errors': [{'error': 'Invalid qos specification'}]}",
    "HTTP 500 {'errors': [{'error': 'Requested reservation is invalid'}]}",
    "HTTP 500 {'errors': [{'error': 'Access denied to requested reservation'}]}",
    "HTTP 500 {'errors': [{'error': 'Requested time limit is invalid (missing or exceeds some limit)'}]}",
    "HTTP 500 {'errors': [{'error': 'QOSMaxJobsPerUserLimit'}]}",
])
def test_a_refused_lane_is_retried_once_on_the_class_default_without_a_reservation(rig, text, capsys):
    slurm = LaneSlurm([text], jobs={"5001": [acc("COMPLETED")]})
    rig.make(slurm, HPC_QOS="test", HPC_RESERVATION="gpudev")
    assert rig.runner.run() == 0
    first, second = (s["job"] for s in slurm.submitted)
    assert (first["qos"], first["reservation"]) == ("test", "gpudev")
    assert second["qos"] == "default" and "reservation" not in second
    assert "refused by the site" in capsys.readouterr().out
    assert rig.kube.run["qos"] == "default" and rig.kube.run.get("reservation") is None


def test_a_second_refusal_after_the_fallback_still_fails_loudly(rig):
    slurm = LaneSlurm(["HTTP 500 QOSMaxJobsPerUserLimit", "HTTP 500 Invalid account or account/partition"])
    rig.make(slurm, HPC_QOS="test")
    with pytest.raises(SystemExit) as e:
        rig.runner.run()
    assert e.value.code == 1 and len(slurm.submitted) == 2


def test_a_refusal_unrelated_to_the_lane_is_not_retried(rig):
    slurm = LaneSlurm(["HTTP 500 Invalid account or account/partition combination specified"])
    rig.make(slurm, HPC_QOS="test")
    with pytest.raises(SystemExit):
        rig.runner.run()
    assert len(slurm.submitted) == 1


def test_a_shared_node_host_pads_its_limit_only_up_to_the_lane_maximum(rig):
    slurm = LaneSlurm(jobs={"5001": [acc("COMPLETED")]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5", SLURM_TIME_LIMIT="20",
             HPC_QOS="test", HPC_QOS_MAX_MINUTES="30")
    rig.runner.run()
    assert slurm.submitted[0]["job"]["time_limit"] == 30, "2 x 20 shrinks to the test lane's 30"
    slurm = LaneSlurm(jobs={"5001": [acc("COMPLETED")]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5", SLURM_TIME_LIMIT="20")
    rig.runner.run()
    assert slurm.submitted[0]["job"]["time_limit"] == 40, "no lane: today's padding"


def test_a_guest_never_inherits_the_hosts_reservation(rig):
    slurm = LaneSlurm(jobs={"5001": [acc("COMPLETED")]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5", HPC_QOS="dev", HPC_RESERVATION="gpudev")
    rig.runner.run()
    sub = slurm.submitted[0]
    assert sub["job"]["reservation"] == "gpudev"
    assert "gpudev" not in sub["script"] and "reservation" not in sub["script"].lower()


def test_an_adopting_runner_leaves_the_reported_lane_alone(rig):
    slurm = LaneSlurm(jobs={"5001": [acc("COMPLETED")]}, active="5001")
    rig.make(slurm, status={"run": {"attempt": 1, "qos": "default"}}, HPC_QOS="test")
    rig.runner.run()
    assert slurm.submitted == [] and rig.kube.run["qos"] == "default"


# ---------------------------------------------------------------- D-72: the idle watchdog

def test_the_idle_window_defaults_to_20_and_zero_turns_it_off():
    assert helpers.settings().idle_timeout == 20
    assert helpers.settings(HPC_IDLE_TIMEOUT_MINUTES="45").idle_timeout == 45
    assert helpers.settings(HPC_IDLE_TIMEOUT_MINUTES="0").idle_timeout == 0
    assert helpers.settings(HPC_IDLE_TIMEOUT_MINUTES="junk").idle_timeout == 20


def test_the_job_carries_the_idle_window_and_the_watchdog_program(rig):
    rig.make(FakeSlurm({"5001": [acc("COMPLETED")]}), HPC_IDLE_TIMEOUT_MINUTES="35")
    rig.runner.run()
    env = dict(e.split("=", 1) for e in rig.slurm.submitted[0]["job"]["environment"])
    assert env["KAOS_IDLE_TIMEOUT_MIN"] == "35" and env["IDLEWATCH_B64"]
    assert "IDLEWATCH_B64" in rig.slurm.submitted[0]["script"]


def test_idle_window_0_sends_no_watchdog_program(rig):
    rig.make(FakeSlurm({"5001": [acc("COMPLETED")]}), HPC_IDLE_TIMEOUT_MINUTES="0")
    rig.runner.run()
    env = dict(e.split("=", 1) for e in rig.slurm.submitted[0]["job"]["environment"])
    assert env["KAOS_IDLE_TIMEOUT_MIN"] == "0" and "IDLEWATCH_B64" not in env


def test_an_idle_end_reports_exit_236_and_the_last_log_lines(rig):
    rig.make(FakeSlurm({"5001": [acc("FAILED", rc=236, comment="err236:idle|")]}))
    rig.logs.tail_text = lambda: "epoch 3 done\nwaiting for rank 1"
    assert rig.runner.run() == 0
    assert rig.kube.run["exitCode"] == 236 and rig.kube.run["state"] == "FAILED" and rig.kube.run["terminal"]
    assert rig.kube.run["lastLog"] == "epoch 3 done\nwaiting for rank 1"


def test_other_failures_report_no_last_log(rig):
    rig.make(FakeSlurm({"5001": [acc("FAILED", rc=2, comment="err2:boom|")]}))
    rig.logs.tail_text = lambda: "x"
    rig.runner.run()
    assert rig.kube.run.get("lastLog") is None


# ---------------------------------------------------------------- a host settles from its job's end

HOST_DONE = "kaos-state=done rc=0"


def terminal_reports(rig):
    return [c[2]["status"]["run"] for c in rig.kube.patches() if (c[2]["status"].get("run") or {}).get("terminal")]


def test_a_host_reports_its_step_at_once_and_its_job_end_when_the_job_ends(rig):
    """Live 2026-11-07 (job 5430776): the step ended, the job ran ~2 minutes more waiting for guests."""
    step_over = acc("RUNNING", comment=HOST_DONE, start=1762300800, end=0)
    job_over = acc("COMPLETED", comment=HOST_DONE, start=1762300800, end=1762300980)
    slurm = FakeSlurm({"5001": [step_over, step_over, job_over]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    rig.runner.run()
    first, last = terminal_reports(rig)[0], terminal_reports(rig)[-1]
    assert len(terminal_reports(rig)) == 2
    assert first["state"] == "COMPLETED" and first.get("hostSiteJobID") is None
    assert first["hostJobOpen"] is True, "D-26: the controller holds the host's booking until the job's end"
    assert last["hostJobEndTime"] == "2025-11-05T00:03:00Z", "the host job's own end, for the settlement"
    assert last["endTime"] == first["endTime"], "endTime stays the step's end: the learned limit's sample (D-67)"
    assert last["hostJobOpen"] is None and "hostJobOpen" not in rig.kube.run, "the job's end closes the host"
    same = ("hostJobEndTime", "hostJobOpen")
    assert {k: v for k, v in last.items() if k not in same} == {k: v for k, v in first.items() if k not in same}
    outputs_patches = [c for c in rig.kube.patches() if "outputs" in c[2]["status"]]
    assert len(outputs_patches) <= 1, "outputs ride with the step's report only"
    assert "outputs" not in rig.kube.patches()[-1][2]["status"]


def test_a_failed_host_keeps_the_start_an_earlier_poll_saw_when_its_end_record_has_none(rig):
    """Live 2026-11-08 (job 5435560): the terminal report carried no start, the controller settled 0 node-minutes."""
    running = acc("RUNNING", start=1762300800, end=0)
    step_over = acc("RUNNING", comment="kaos-state=done rc=1", start=0, end=0)
    job_over = acc("FAILED", comment="kaos-state=done rc=1", start=0, end=1762301400)
    slurm = FakeSlurm({"5001": [running, step_over, job_over]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    rig.runner.run()
    first, last = terminal_reports(rig)[0], terminal_reports(rig)[-1]
    assert first["startTime"] == "2025-11-05T00:00:00Z", "the start is the site's, from the earlier poll"
    assert last["startTime"] == first["startTime"], "the host job's end report keeps it too"


def test_a_resumable_host_that_saved_is_reported_once_when_its_slurm_job_ends(rig):
    """AC-73: the controller continues a checkpointed step at once and releases its booking, but the site charges the
    node until the host's job ends. The step's end is held back; the one terminal report carries the job's end, so
    the controller settles the node time the host held for its guests (and the continuation follows)."""
    running = acc("RUNNING", start=1762300800, end=0)
    step_saved = acc("RUNNING", comment=_ckpt_comment() + " kaos-state=done rc=85", start=1762300800, end=0)
    job_over = acc("FAILED", rc=85, comment=_ckpt_comment() + " kaos-state=done rc=85", start=1762300800, end=1762302000)
    slurm = FakeSlurm({"5001": [running, step_saved, step_saved, job_over]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5", HPC_RESUMABLE_LEAD="10")
    assert rig.runner.run() == 0
    reports = terminal_reports(rig)
    assert len(reports) == 1, "one terminal report, at the job's end - no early report with hostJobOpen"
    run = rig.kube.run
    assert (run["state"], run["exitCode"], run["endTime"]) == ("FAILED", 85, "2025-11-05T00:20:00Z")
    assert "hostJobOpen" not in run and run["checkpointRef"].endswith("#" + CID)


def test_a_resumable_host_job_is_not_padded_and_a_plain_one_is(rig):
    """AC-73: a plain host's job asks for twice its step so guests fit; a resumable host's guests are resumable
    steps that fit by their lead, and its job must end soon after its step."""
    plain, resumable = FakeSlurm({"5001": [acc("COMPLETED")]}), FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(plain, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5", SLURM_TIME_LIMIT="240")
    rig.runner.run()
    rig.make(resumable, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5", SLURM_TIME_LIMIT="240", HPC_RESUMABLE_LEAD="10")
    rig.runner.run()
    assert plain.submitted[0]["job"]["time_limit"] == 480 and resumable.submitted[0]["job"]["time_limit"] == 240


def test_a_start_is_never_carried_over_to_another_site_job(rig):
    rig.make(FakeSlurm({"5001": [acc("COMPLETED")]}))
    rig.runner.jid = "5001"
    assert rig.runner.start_of(acc("RUNNING", start=1762300800)) == "2025-11-05T00:00:00Z"
    rig.runner.jid = "5002"
    assert rig.runner.start_of(acc("RUNNING", start=0)) is None


def test_a_job_that_ended_by_itself_reports_its_end_once(rig):
    slurm = FakeSlurm({"5001": [acc("RUNNING"), acc("COMPLETED")]})
    rig.make(slurm)
    rig.runner.run()
    assert len(terminal_reports(rig)) == 1


def test_a_guest_never_follows_a_host_job(rig, monkeypatch):
    taken = acc("PENDING", comment="kaos-state=taken host=5427313 slot=2 attempt=1")
    done = acc("RUNNING", comment="kaos-state=done rc=0 host=5427313")
    slurm = FakeSlurm({"5001": [taken, done], "5427313": [acc("RUNNING")]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    rig.runner.run()
    assert len(terminal_reports(rig)) == 1
    assert rig.runner.host_job_open is False


def test_a_host_job_that_never_ends_is_given_up_after_its_limit_plus_margin(rig, monkeypatch):
    step_over = acc("RUNNING", comment=HOST_DONE, end=0)
    slurm = FakeSlurm({"5001": [step_over]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    clock = [1762300800.0]
    monkeypatch.setattr(runmod.time, "time", lambda: clock[0])
    rig.runner.sleep = lambda s: clock.__setitem__(0, clock[0] + 600)
    assert rig.runner.run() == 0
    first, last = terminal_reports(rig)
    assert first["hostJobOpen"] is True and last["hostJobOpen"] is None, "the host is closed all the same"
    limit_s = rig.runner.job_limit_min * 60
    assert last["hostJobEndTime"] == time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(1762300800 + limit_s)), \
        "the latest end Slurm allows the job: its start plus its time limit"


def test_a_restarted_host_runner_follows_its_host_job_to_its_end_without_submitting(rig):
    """The runner pod was replaced after the step's report (hostJobOpen): only the host job's end is left."""
    opened = {"attempt": 1, "siteJobID": "5001", "state": "COMPLETED", "exitCode": 0, "terminal": True,
              "startTime": "2025-11-05T00:00:00Z", "endTime": "2025-11-05T00:01:00Z", "hostJobOpen": True}
    slurm = FakeSlurm({"5001": [acc("RUNNING", comment=HOST_DONE, end=0), acc("COMPLETED", comment=HOST_DONE, end=1762302060)]})
    rig.make(slurm, status={"run": dict(opened)}, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    assert rig.runner.run() == 0
    assert slurm.submitted == [] and slurm.cancelled == []
    assert rig.kube.run["hostJobEndTime"] == "2025-11-05T00:21:00Z" and "hostJobOpen" not in rig.kube.run
    assert rig.kube.run["endTime"] == "2025-11-05T00:01:00Z", "the step's end is kept"
    assert rig.kube.run["state"] == "COMPLETED" and rig.kube.run["exitCode"] == 0 and rig.kube.run["terminal"]


def test_a_guest_stopped_by_its_own_time_limit_reports_a_timeout_and_any_other_kill_a_failure(rig):
    """AC-72 / D-67 (live 2026-11-10, guest 5439976): the slot manager says reason=TIMEOUT when srun --time stopped
    the step; the attempt then ends like a TIMEOUT alone, so the controller retries a learned limit."""
    for comment, state in (("kaos-state=done rc=143 host=5439966 reason=TIMEOUT", "TIMEOUT"),
                           ("kaos-state=done rc=143 host=5439966", "FAILED")):
        taken = acc("PENDING", comment="kaos-state=taken host=5439966 slot=0 attempt=1")
        done = acc("CANCELLED", comment=comment, start=4294967294, end=0)
        rig.make(FakeSlurm({"5001": [taken, done], "5439966": [acc("RUNNING")]}), HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
        rig.runner.run()
        run = rig.kube.run
        assert (run["state"], run["exitCode"], run["hostSiteJobID"], run["slot"]) == (state, 143, "5439966", 0), comment
        assert "hostJobOpen" not in run, "a guest never holds a node of its own"

def test_a_job_asks_the_site_for_a_minimum_time_only_when_the_controller_names_one(rig):
    """D-75: slurmrestd's `time_minimum` (Slurm --time-min), in minutes, as a set number."""
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm, HPC_TIME_MIN_MINUTES="60")
    rig.runner.run()
    assert slurm.submitted[0]["job"]["time_minimum"] == {"set": True, "number": 60}
    slurm2 = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm2)
    rig.runner.run()
    assert "time_minimum" not in slurm2.submitted[0]["job"]


def test_a_plain_sharing_job_is_not_marked_as_one_a_host_may_cut_and_continue(rig):
    """D-75: every job gets the lead of the warning before its own limit, a plain step too. Only a step whose saved
    progress the controller verified (HPC_RESUMABLE=1) is marked KAOS_RESUMABLE=1, the word the slot manager needs
    before it takes a guest that does not fit and stops it before the host's end."""
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5", HPC_SHARE_ROLE="guest", HPC_RESUMABLE_LEAD="10")
    rig.runner.run()
    script = slurm.submitted[0]["script"].split("\n")
    assert "export KAOS_RESUMABLE_LEAD_MIN=10" in script, "its own warning, before its own limit"
    assert not [line for line in script if line.startswith("export KAOS_RESUMABLE=")], "not verified: never cut for a host"
    slurm2 = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm2, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5", HPC_SHARE_ROLE="guest", HPC_RESUMABLE_LEAD="10", HPC_RESUMABLE="1")
    rig.runner.run()
    script = slurm2.submitted[0]["script"].split("\n")
    assert "export KAOS_RESUMABLE=1" in script and "export KAOS_RESUMABLE_LEAD_MIN=10" in script
    # A job alone: the same meaning, in its environment.
    slurm3 = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm3, HPC_RESUMABLE_LEAD="10")
    rig.runner.run()
    env = dict(e.split("=", 1) for e in slurm3.submitted[0]["job"]["environment"])
    assert "KAOS_RESUMABLE" not in env and env["KAOS_RESUMABLE_LEAD_MIN"] == "10"
    assert slurm3.submitted[0]["job"]["kill_warning_delay"] == {"set": True, "number": 600}, "a plain job alone is still warned"


def test_a_resumable_sharing_job_hands_its_lead_to_the_slot_manager_and_asks_slurm_for_no_warning_signal(rig):
    """AC-73: a host's batch shell is the slot manager, which USR1 would kill; every step on a shared node is
    signalled by the slot manager, from the lead in its script (KAOS_RESUMABLE_LEAD_MIN). A resumable job alone
    keeps Slurm's own warning signal (test_the_submitted_job_is_the_proven_one)."""
    slurm = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5", HPC_RESUMABLE_LEAD="15", HPC_RESUMABLE="1")
    rig.runner.run()
    sub = slurm.submitted[0]
    assert "export KAOS_RESUMABLE_LEAD_MIN=15" in sub["script"].split("\n"), "a host reads it from the waiting script"
    assert "export KAOS_RESUMABLE=1" in sub["script"].split("\n")
    assert "kill_warning_signal" not in sub["job"] and "kill_warning_delay" not in sub["job"]
    assert sub["job"]["name"].startswith("kaos-a1b2c3d4e5-"), "a resumable step is a job a host takes"
    slurm2 = FakeSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm2, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    rig.runner.run()
    assert "KAOS_RESUMABLE" not in slurm2.submitted[0]["script"], "a step without a lead carries neither word"


def test_a_resumable_guest_that_saved_is_reported_like_a_resumable_step_alone(rig):
    """AC-73: a guest that checkpointed and exited 85 ends as FAILED/85 with its copy, on its host, and holds no
    node of its own: the controller continues it from the checkpoint (a continuation may host or be a guest)."""
    taken = acc("PENDING", comment="kaos-state=taken host=5439966 slot=1 attempt=1")
    done = acc("CANCELLED", comment=_ckpt_comment() + " kaos-state=done rc=85 host=5439966 start=1762300800",
               start=4294967294, end=1762301700)
    rig.make(FakeSlurm({"5001": [taken, done], "5439966": [acc("RUNNING")]}), HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5",
             HPC_RESUMABLE_LEAD="10")
    assert rig.runner.run() == 0
    run = rig.kube.run
    assert (run["state"], run["exitCode"], run["hostSiteJobID"], run["slot"]) == ("FAILED", 85, "5439966", 1)
    assert run["checkpointRef"] == "scratch://kaos-ckpt/%s/model-training/000003.tar#%s" % (WF, CID)
    assert run["checkpoint"]["progressValues"] == [3, 40] and "hostJobOpen" not in run


def test_a_step_the_slot_manager_stopped_is_a_failure_even_with_exit_0__live_job_5442274(rig):
    """Live 2026-11-10: `reason=GPUViolation` with rc 0 ended the HPC job Succeeded. Whatever exit code an older
    slot manager wrote, a memkill or GPUViolation step is FAILED, as a guest and as a host's own step. A
    GPUViolation reports exit 240 so the controller records the reason (live 2026-11-11 job 5447505 read SiteFAILED)."""
    for reason, code in (("GPUViolation", 240), ("memkill", 248)):
        taken = acc("PENDING", comment="kaos-state=taken host=5442272 slot=2 attempt=1")
        done = acc("CANCELLED", comment="kaos-state=done rc=0 host=5442272 reason=" + reason, start=4294967294, end=0)
        rig.make(FakeSlurm({"5001": [taken, done], "5442272": [acc("RUNNING")]}), HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
        rig.runner.run()
        assert (rig.kube.run["state"], rig.kube.run["exitCode"]) == ("FAILED", code), reason
    own = acc("COMPLETED", comment="kaos-state=done rc=0 reason=GPUViolation", start=1762300800, end=1762301400)
    rig.make(FakeSlurm({"5001": [own]}), HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    rig.runner.run()
    assert (rig.kube.run["state"], rig.kube.run["exitCode"]) == ("FAILED", 240)


def test_a_guest_stopped_for_gpu_violation_reports_its_exit_code__live_job_5447505(rig):
    """Live 2026-11-11: the slot manager stopped guest 5447505 (`rc=137 reason=GPUViolation`); the job read
    SiteFAILED with exit 137, though the client docs name the reason GPUViolation."""
    taken = acc("PENDING", comment="kaos-state=taken host=5447506 slot=2 attempt=1")
    done = acc("CANCELLED", comment="kaos-state=done rc=137 host=5447506 reason=GPUViolation", start=4294967294, end=0)
    rig.make(FakeSlurm({"5001": [taken, done], "5447506": [acc("RUNNING")]}), HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    rig.runner.run()
    assert (rig.kube.run["state"], rig.kube.run["exitCode"], rig.kube.run["hostSiteJobID"]) == ("FAILED", 240, "5447506")


def test_a_guest_stopped_for_memory_reports_its_exit_code_and_a_message_that_says_memory(rig):
    """The slot manager stopped a guest for using more than its memory share (`rc=137 reason=memkill`): the job read
    SiteFAILED exit 137 with nothing about memory. It reports exit 248 and a plain message."""
    taken = acc("PENDING", comment="kaos-state=taken host=5447506 slot=2 attempt=1")
    done = acc("CANCELLED", comment="kaos-state=done rc=137 host=5447506 reason=memkill", start=4294967294, end=0)
    rig.make(FakeSlurm({"5001": [taken, done], "5447506": [acc("RUNNING")]}), HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    rig.runner.run()
    assert (rig.kube.run["state"], rig.kube.run["exitCode"]) == ("FAILED", 248)
    assert "memory" in rig.kube.run["message"] and "its share of the node" in rig.kube.run["message"]


# ---------------------------------------------------------------- the controller's batched reading (D-36)

T0 = 1762500000.0     # the tests' clock: 2025-11-07T08:00:00Z


def stamp(t):
    import time as _t
    return _t.strftime("%Y-%m-%dT%H:%M:%SZ", _t.gmtime(t))


def obs(state, t=T0, jid="5001", reason=None, comment=None, interval=30):
    o = {"jobID": jid, "state": state, "observedAt": stamp(t), "intervalSeconds": interval}
    if reason is not None:
        o["pendingReason"] = reason
    if comment is not None:
        o["comment"] = comment
    return o


class CountingSlurm(FakeSlurm):
    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.live_calls = 0

    def live(self, jid):
        self.live_calls += 1
        return super().live(jid)


def drive(r, script, step=30):
    """Each poll tick sleeps once: install the next observation (None: leave the last) and move the clock."""
    clock = {"t": T0}
    script = list(script)

    def sleep(s):
        if script:
            o = script.pop(0)
            if o is not None:
                r.kube.status["siteObservation"] = o(clock["t"]) if callable(o) else o
        clock["t"] += step
    r.runner.clock = lambda: clock["t"]
    r.runner.sleep = sleep
    r.clock = clock


def test_a_queued_job_makes_no_site_call_while_the_controller_reports_its_state(rig):
    slurm = CountingSlurm({"5001": [acc("PENDING"), acc("COMPLETED")]})
    rig.make(slurm)
    queued = lambda t: obs("PENDING", t, reason="Priority")      # noqa: E731
    drive(rig, [queued] * 10 + [lambda t: obs("COMPLETED", t)])
    rig.runner.run()
    # one accounting read for the first state report and one for the final record; none in between
    assert slurm.accounting_calls == [5001, 5001] and slurm.live_calls == 0
    assert rig.kube.run["state"] == "COMPLETED" and rig.kube.run["terminal"]
    states = [c[2]["status"]["run"]["state"] for c in rig.kube.patches() if "run" in c[2]["status"]]
    assert states == ["PENDING", "PENDING", "COMPLETED"]


def test_the_pending_reason_comes_from_the_observation_and_clears_when_it_runs(rig):
    slurm = CountingSlurm({"5001": [acc("PENDING"), acc("RUNNING"), acc("COMPLETED")]})
    rig.make(slurm)
    seen = []
    orig = rig.reporter.pending_reason
    rig.reporter.pending_reason = lambda reason: (seen.append(reason), orig(reason))
    drive(rig, [lambda t: obs("PENDING", t, reason="Priority"), lambda t: obs("PENDING", t, reason="Resources"),
                lambda t: obs("RUNNING", t), lambda t: obs("COMPLETED", t)])
    rig.runner.run()
    assert seen == ["Priority", "Resources", None] and slurm.live_calls == 0


def test_a_missing_reason_is_asked_of_the_job_only_every_so_often(rig):
    rig.monkeypatch.setattr(runmod, "REASON_POLL_S", 120)
    slurm = CountingSlurm({"5001": [acc("PENDING"), acc("COMPLETED")]}, live={"5001": {"state_reason": "Priority"}})
    rig.make(slurm)
    drive(rig, [lambda t: obs("PENDING", t)] * 9 + [lambda t: obs("COMPLETED", t)])
    rig.runner.run()
    assert 1 <= slurm.live_calls <= 3, "9 ticks of 30 s: about one per 120 s, not one per tick"


def test_a_sharing_guest_reads_its_comment_from_the_observation_without_asking_the_site(rig):
    slurm = CountingSlurm({"5001": [acc("PENDING"), acc("PENDING", comment="kaos-state=done host=9 slot=1 rc=0"),
                                    acc("COMPLETED")]})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    drive(rig, [lambda t: obs("PENDING", t, reason="Priority", comment=""),
                lambda t: obs("PENDING", t, reason="Priority", comment="kaos-state=taken host=9 slot=1"),
                lambda t: obs("RUNNING", t, comment="kaos-state=done host=9 slot=1 rc=0")])
    rig.runner.run()
    assert slurm.live_calls == 0
    assert rig.kube.run["state"] == "COMPLETED" and rig.kube.run["hostSiteJobID"] == "9"


def test_a_sharing_job_whose_observation_has_no_comment_still_reads_it_from_the_job(rig):
    slurm = CountingSlurm({"5001": [acc("PENDING"), acc("COMPLETED")]}, live={"5001": {"state_reason": "Priority"}})
    rig.make(slurm, HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
    drive(rig, [lambda t: obs("PENDING", t, reason="Priority")] * 3 + [lambda t: obs("COMPLETED", t)])
    rig.runner.run()
    assert slurm.live_calls == 3, "a host writes into the comment; without it in the observation the job is asked"


def test_without_any_observation_the_runner_waits_for_the_controller_then_polls_slowly(rig):
    rig.monkeypatch.setattr(runmod, "STALE_GRACE_S", 90)
    rig.monkeypatch.setattr(runmod, "STALE_POLL_S", 120)
    slurm = CountingSlurm({"5001": [acc("PENDING")] * 12 + [acc("COMPLETED")]})
    rig.make(slurm)
    drive(rig, [])           # the controller never reports
    seen = []
    orig = slurm.accounting

    def acc_at(jid):
        seen.append(rig.clock["t"] - T0)
        return orig(jid)
    slurm.accounting = acc_at
    rig.runner.run()
    # nothing in the first 90 s, then one read per 120 s (ticks are 30 s apart)
    assert seen[0] >= 90 and all(b - a >= 120 for a, b in zip(seen, seen[1:])), seen


def test_a_stale_observation_means_the_controller_is_down_and_the_runner_polls_slowly(rig):
    rig.monkeypatch.setattr(runmod, "STALE_POLL_S", 120)
    slurm = CountingSlurm({"5001": [acc("RUNNING")] * 6 + [acc("COMPLETED")]})
    rig.make(slurm)
    drive(rig, [lambda t: obs("RUNNING", t)] + [None] * 30)    # one fresh reading, then silence
    seen = []
    orig = slurm.accounting

    def acc_at(jid):
        seen.append(rig.clock["t"] - T0)
        return orig(jid)
    slurm.accounting = acc_at
    rig.runner.run()
    assert rig.kube.run["state"] == "COMPLETED" and rig.kube.run["terminal"]
    after_stale = [t for t in seen if t > 90]
    assert after_stale and all(b - a >= 120 for a, b in zip(after_stale, after_stale[1:])), seen


def test_an_observation_of_another_site_job_is_ignored(rig):
    rig.monkeypatch.setattr(runmod, "STALE_GRACE_S", 90)
    slurm = CountingSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm)
    drive(rig, [lambda t: obs("RUNNING", t, jid="4999")] * 2)
    rig.runner.run()
    assert rig.clock["t"] - T0 >= 90, "waited for an observation of its own job before polling itself"


def test_a_job_the_site_no_longer_lists_is_read_from_accounting(rig):
    slurm = CountingSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm)
    drive(rig, [lambda t: obs("", t)])
    rig.runner.run()
    assert rig.kube.run["state"] == "COMPLETED" and rig.kube.run["terminal"]


def test_the_end_of_an_observed_job_is_taken_from_its_accounting_record(rig):
    slurm = CountingSlurm({"5001": [acc("PENDING"), acc("FAILED", rc=2, comment="err2:boom|")]})
    rig.make(slurm)
    drive(rig, [lambda t: obs("PENDING", t), lambda t: obs("FAILED", t)])
    rig.runner.run()
    assert rig.kube.run["exitCode"] == 2 and rig.kube.run["endTime"] == "2025-11-05T01:00:00Z"


def test_a_cancel_and_a_submit_still_go_to_the_site(rig):
    slurm = CountingSlurm({"5001": [acc("COMPLETED")]})
    rig.make(slurm)
    drive(rig, [lambda t: obs("COMPLETED", t)])
    rig.runner.run()
    assert len(slurm.submitted) == 1, "submit is the runner's own call; cancel on SIGTERM is covered by the sigterm tests"


# ---------------------------------------------------------------- the site's submit cap (PRD-HPC-1461 AC-39)

class CappedSlurm(LaneSlurm):
    """Refuses with the given texts and reports `queued` of the user's jobs as queued or running."""
    queued = 5

    def active_count(self, user):
        return self.queued


SUBMIT_CAP = "HTTP 500 {'errors': [{'error': 'QOSMaxSubmitJobPerUserLimit'}]}"


def test_a_submit_refused_for_the_site_cap_ends_the_attempt_submit_limit_with_the_cap_and_the_count(rig, capsys):
    slurm = CappedSlurm([SUBMIT_CAP])
    rig.make(slurm, HPC_MAX_SUBMIT_JOBS="5")
    with pytest.raises(SystemExit) as e:
        rig.runner.run()
    assert e.value.code == 0 and len(slurm.submitted) == 1
    run = rig.kube.run
    assert run["state"] == "FAILED" and run["exitCode"] == 238 and run["terminal"] is True
    assert "at most 5" in run["message"] and "5 are already queued or running" in run["message"]
    assert not run.get("siteJobID") and "SubmitLimit" in capsys.readouterr().out


def test_a_cap_refusal_on_a_lane_is_first_retried_on_the_class_qos(rig):
    slurm = CappedSlurm([SUBMIT_CAP], jobs={"5001": [acc("COMPLETED")]})
    rig.make(slurm, HPC_QOS="test", HPC_MAX_SUBMIT_JOBS="5")
    assert rig.runner.run() == 0
    assert [s["job"]["qos"] for s in slurm.submitted] == ["test", "default"]


def test_a_cap_refusal_without_a_known_cap_or_count_is_still_submit_limit(rig):
    class Blind(CappedSlurm):
        def active_count(self, user):
            raise OSError("site silent")
    slurm = Blind([SUBMIT_CAP])
    rig.make(slurm)
    with pytest.raises(SystemExit):
        rig.runner.run()
    assert rig.kube.run["exitCode"] == 238 and "a fixed number of" in rig.kube.run["message"]


def test_the_generic_accounting_policy_refusal_is_not_called_a_cap(rig):
    slurm = CappedSlurm(["HTTP 500 Job violates accounting/QOS policy (job submit limit, user's size and/or time limits)"])
    rig.make(slurm)
    with pytest.raises(SystemExit) as e:
        rig.runner.run()
    assert e.value.code == 1 and rig.kube.run.get("exitCode") != 238


def test_only_the_cap_texts_are_matched_as_submit_limit(rig):
    assert slurmmod.submit_limit_refusal("QOSMaxSubmitJobPerUserLimit")
    assert slurmmod.submit_limit_refusal("AssocMaxSubmitJobLimit")
    assert not slurmmod.submit_limit_refusal("Invalid account or account/partition combination specified")


class Killed(BaseException):
    """The runner pod dies (not an error the runner could catch)."""


def test_a_runner_killed_between_the_fetch_and_the_report_leaves_the_result_for_the_next_runner(rig):
    """The hand-off branch is deleted only after the terminal report was accepted. A leftover branch is harmless:
    the next runner of the attempt reads the result from it, and its own terminal report deletes the branch."""
    rig.net.handed["5001"] = helpers.fixture("result-model.json").encode()
    rig.make(FakeSlurm({"5001": [acc("COMPLETED")]}))
    report = rig.reporter.report

    def die_at_the_terminal_report(must=False, **fields):
        if fields.get("terminal"):
            raise Killed()
        return report(must=must, **fields)
    rig.reporter.report = die_at_the_terminal_report
    with pytest.raises(Killed):
        rig.runner.run()
    assert rig.net.fetched and not rig.net.deleted, "the result was fetched, and the branch is still there"
    assert "result" not in rig.kube.status and not rig.kube.run.get("terminal")
    # The next runner of the same attempt.
    rig.make(FakeSlurm({"5001": [acc("COMPLETED")]}), status=rig.kube.status)
    assert rig.runner.run() == 0
    assert rig.kube.run["state"] == "COMPLETED" and rig.kube.run["terminal"]
    assert rig.kube.status["result"] == helpers.fixture("result-model.wire")
    assert rig.net.deleted, "deleted after the accepted terminal report"


def test_a_host_job_ended_by_term_is_judged_by_its_comment_not_by_its_exit_code(rig):
    """The job script ends every TERM, HUP and INT with exit 143 (cancel, the time limit), so Slurm records 143 for a
    host job that ended normally. The runner reads the step's result from the job comment (kaos-state=done rc=...),
    never from the host job's exit code (docs/job-environment.md)."""
    for job_rc, comment, state, code in ((143, HOST_DONE, "COMPLETED", 0), (0, "kaos-state=done rc=1", "COMPLETED", 0)):
        step_over = acc("RUNNING", comment=comment, start=1762300800, end=0)
        job_over = acc("FAILED" if job_rc else "COMPLETED", rc=job_rc, comment=comment, start=1762300800, end=1762300980)
        rig.make(FakeSlurm({"5001": [step_over, step_over, job_over]}), HPC_SHARING="on", HPC_SCOPE="a1b2c3d4e5")
        rig.runner.run()
        first = terminal_reports(rig)[0]
        want = ("COMPLETED", 0) if comment == HOST_DONE else ("FAILED", 1)
        assert (first["state"], first["exitCode"]) == want, "%s with job exit %s: %s" % (comment, job_rc, first)


def test_a_dataset_the_site_could_not_stage_and_the_job_must_not_download_ends_the_attempt_dataset_not_staged(rig, capsys):
    """No site job, one terminal report (FAILED, exit 246, the dataset and its size); not a fallback."""
    slurm = FakeSlurm()
    rig.make(slurm)

    def refused(cfg, inp, stager, mint, **kw):
        raise staging_mod.DatasetNotStaged("dataset d@c is 2.5 TB and the site could not stage it in time")
    rig.monkeypatch.setattr(runmod.staging, "stage_dataset", refused)
    assert rig.runner.run() == 0
    assert slurm.submitted == []
    run = rig.kube.run
    assert run["state"] == "FAILED" and run["exitCode"] == 246 and run["terminal"] is True
    assert "2.5 TB" in run["message"] and not run.get("siteJobID")
    assert "DatasetNotStaged" in capsys.readouterr().out


def test_every_input_of_a_job_is_staged_against_one_72_hour_clock_started_at_the_first(rig, monkeypatch):
    clock = [1_000_000.0]
    monkeypatch.setattr(runmod.time, "time", lambda: clock[0])
    rig.make(FakeSlurm({"5001": [acc("COMPLETED")]}),
             HPC_INPUTS=json.dumps([{"name": "a", "repo": "dataset-a", "commit": "2" * 64},
                                    {"name": "b", "repo": "dataset-b", "commit": "3" * 64}]))
    seen = []

    def stage(cfg, inp, stager, mint, info=None, deadline=None, **kw):
        seen.append(deadline)
        clock[0] += 10 * 3600
        return ""
    rig.monkeypatch.setattr(runmod.staging, "stage_dataset", stage)
    rig.runner.run()
    assert seen == [1_000_000.0 + 72 * 3600] * 2
