# Reason catalogue

Every `Reason` the controller writes, what it means, and what the person who submitted the step sees. The
constants live in `api/v1alpha1/hpcargoworkflowjob_types.go` and `hpcsite_types.go`; a test-free way to see one is
`kubectl get hpcargoworkflowjobs` (columns `Phase` and `Reason`) and `kubectl describe` (the `Message`, the conditions and the events).

"The follower" is the credential-free pipeline step that creates the job and prints its progress; what it prints
is shown as *Follower*. Where the HPC job is shown on a console (`HPCSite.status.recentJobs`), phase, reason and message are
copied from the job (the message cut to 512 characters).

Phases: `Pending` (not judged yet, or the next attempt is about to be judged), `Waiting` (admissible later), `Refused`
(never admissible as asked; terminal), `Admitted` (booked), `Running`, and the terminal `Succeeded`, `Failed`,
`Cancelled`. A `Refused` job was never booked. A job that ended is settled to what the site reports it used.

## Admission (before anything is submitted)

| Reason | Phase | Meaning | What the user sees |
|---|---|---|---|
| `Admitted` | Admitted | The job fits its allocation's budget. Nodes x wall time is booked. | Follower and `kubectl`: "booked N gpu node-minutes" (the message names the allocation: GPU, CPU, FPGA or large memory), with "beyond the project's share (policy warn)" when the policy is `warn` and it overspends. With `warn` an `OverShare` Warning event is raised. |
| `WaitingForBudget` | Waiting | It fits the project's limit this month but not what is free while running jobs hold their bookings. It starts when they settle. | Message: "needs N <allocation> node-minutes; M are free on the <allocation> allocation until running jobs settle". |
| `ConcurrencyLimit` | Waiting | The project is at `spec.limits.maxConcurrentJobs`. The job waits for a slot, it is never refused for this. | Message: "the project runs N jobs, its limit; this one waits for a slot". |
| `SubmitLimit` | Refused | The site caps a user's queued plus running jobs (`spec.profile.maxSubmitJobs`) and the project's own site jobs already fill it. Every step counts, a guest on a shared node too: its own Slurm job stays queued, held by its host, until the host cancels it with the step's result. Fails at once, never waits. Checked after the concurrency limit. | Message with the cap and the current count; resubmit when some jobs finish. See also the Failed form below. |
| `BudgetBlocked` | Refused | It can never fit this period within the project's own share (policy `block`). Only the allocation it spends is named; the project's other allocations are not affected. | Message: "needs N <allocation> node-minutes; the project's share has M left on the <allocation> allocation this period after what was used; steps on the project's other allocations are not affected". |
| `SiteLimit` | Refused, or shown while a submitted job queues | The site's own remaining limit on the account is what runs out, not the project's share. Also shown for a submitted job queued behind it (Slurm `AssocGrp...Minutes`). | Refused: as `BudgetBlocked` but "the site reports the account has M left". Queued: `queue reason: SiteLimit: <text>` in the follower and the reason in `recentJobs`. |
| `WallTimeOverLimit` | Refused | The wall time is above a limit and no longer run is possible: the class or site limit is unknown or zero. | Message: "wall time N min is above the limit of M min". |
| `MultiNodeUnsupported` | Refused | `spec.nodes` above 1: a job runs on one node. | Message with the number asked for. |
| `ClassNotAllowed` | Refused | The class is not in the project's `spec.allowedClasses`. | Message naming the class. |
| `NoSite` | Refused | The project's HPCSite offers no such class, or the project has no HPCSite offering it. | Message naming the class (and the project). |
| `InvalidImage` | Refused, or Failed | The step's image is not `<registry-host>/<repository>:<tag>` (or `@sha256:` digest), so it can never be pulled (live 2026-11-10: a half-rendered `:probe-learn-latest`). Refused at admission with nothing booked and no runner; or Failed when the runner finds it (exit 239, no site job, settled 0). No credential retry is made for it: the fresh-credentials resubmit applies to a failed pull (exit 231) of a valid reference only. | Message: the reference and what is missing; `InvalidImage` Warning event on the Failed form. |
| `NoProject` | Refused | The job's namespace has no `hpc.kaos.io/project` label. | Message. |
| `InvalidSpec` | Refused | The spec asks for something the API does not allow: an `env` name other than `KAOS_LIB_SUPPORT` (the CRD refuses it too). | Message naming the variable. |
| `LaneNotAllowed` | Refused | The lane the person chose in the run form (`spec.lane`) is not one this step may use: not in the controller's candidate list and not the class's own default QoS (so `test` is refused for a project whose list has none), not allowed for the class, pre-emptible, or its maximum time is below the step's limit (PRD-HPC-1461 D-84, AC-108). A lane that is only full, refused by the site or whose reservation ended is not refused: the step runs under Auto and `status.placement.laneReason` says so. | Message naming the lane and the rule; the follower prints it. |
| `NoContext` | Refused, or Failed | The job carries no step context (`spec.context`, PRD kaos#1911): it was created by a follower from before the step contract, or stored before the job definition changed and read back without the fields that were removed. The definition requires the field, so a new job without it is not even stored. Refused before anything is booked. Failed for a job that was already booked: when its next runner would start, or when it ran to its end under a runner of before and reports success. | Message: "the job carries no step context ... Run the pipeline again". |
| `HPCSiteMissing` | unchanged while it runs, then `Cancelled` | A booked job's HPCSite (or its namespace's project label) is gone. The job and its booking are kept for a grace period (`--site-missing-grace`, default 15 min); if it is still missing the job is cancelled, and when the HPCSite comes back the reason returns to `Admitted`. | Message "HPCSiteMissing since <time>: ...; the job is cancelled if it stays missing for 15m0s"; `HPCSiteMissing` Warning event. |

## Node sharing plan (not a reason: `status.placement.share`)

| Value | Meaning | What the user sees |
|---|---|---|
| `share.role: host` | The step opens a node: its Slurm job starts at once (after the offer window) in the lane the plan names, `share.jobLimitMinutes` long. Its slot manager takes guests. | `kubectl get -o yaml`: `placement.share`. |
| `share.role: guest`, `share.host` | The step is planned onto that host's node. Its Slurm job is deferred (BeginTime 12 h ahead) and never starts on a node of its own; the host takes it. | The follower shows it waiting like a queued job. |
| `ShareReplanned` event | A guest no host took was planned again: its host ended, did not start in 20 min, no longer has the time, or did not take it in 10 min. | Event message: why, and whether it joined another host or became one. |

## A site that does not answer

| Reason | Phase | Meaning | What the user sees |
|---|---|---|---|
| `SiteUnavailable` | Waiting, Admitted, or Failed | The site's REST API does not answer (connection errors, 5xx, timeouts, slurmctld down) for at least 90 s, confirmed with a ping. While it is down nothing is admitted or booked and no runner starts: a wait, not a failure. After `--site-outage-max` (default 30 min) the job ends `Failed` with this reason. Also the pending reason a runner shows while it waits. | Follower: the wait and its reason. Job condition `SiteUnavailable` (its time is when the wait began), `SiteUnavailable` Warning event, `HPCSite` condition `SiteReachable` False and metric `kaos_hpc_site_up` 0. |
| `SiteAccessRefused` | Admitted (as the queue reason), or Failed | The site answers but refuses the platform's sign-in (HTTP 401 or 403). A site in maintenance does this for as long as it lasts: it closes its sessions, so no fresh token is minted and the one in hand expires (live 2026-11-15, almost four hours). An access key the site no longer accepts looks the same and never heals. A runner that has not submitted yet waits for it as long as for a site that does not answer (`--site-outage-max`), then the attempt ends with this reason and nothing was submitted. A job already at the site is not touched: its runner keeps asking and follows it again when the site accepts the sign-in. | Follower while it waits: "queue reason: SiteAccessRefused: the site refuses the platform's sign-in (a site maintenance shows like this); the job is submitted when the site accepts it again". Failed: "SiteAccessRefused: the site refused the platform's sign-in for N min, so nothing was submitted. A site in maintenance does this (see the site's status page) ...". |
| `RunnerFailed` | Failed | The runner Job ended (its retries used up, or its deadline passed) without a terminal report, so the site job's result is unknown. If a site job may exist, the orphan sweep first has a cancel-only runner stop it and report the site's state, then the attempt is settled. | Message with the runner Job's failure and its last pod message. |

## Retry of a failed run

A person's Retry of a run opens the step's failed job again as its next attempt: a new site job, in the same
`HPCArgoWorkflowJob`, with a fresh time limit. The node-minutes of all its site jobs are counted together. The new attempt
continues from the newest checkpoint copy of the step. It starts from the beginning when no copy was saved, the copy is
older than 7 days, it could not be restored (exit 234), or the step is an item of a sweep. `status.retry` holds the
answer and the follower's log says it in one line. A follower pod that is replaced repeats nothing: it follows the job
that runs, or reports the end of the job that ended (`status.retry.answer: kept`). A follower that gave up or was killed
while it asked starts nothing either: the job is opened only while a follower shows that it waits. A Retry is told from a replaced pod by
the Workflow's `status.startedAt`, which only a Retry sets again.

## Interruptions, checkpoints and continuations

| Reason | Phase | Meaning | What the user sees |
|---|---|---|---|
| `Continuing` | Pending | The attempt ended on exit 85, wall time, node failure, pre-emption or an idle kill and left a verified checkpoint copy; the next attempt starts from it. Counted apart from failure retries. A resumable step on a shared node continues the same way: a guest that was signalled before its host's job ended, saved and exited 85 is `Continuing` with 0 node-minutes settled for that attempt (its host's booking covers the node); a resumable host's checkpointed end is reported when its Slurm job ends and settled to that end (AC-73). | Follower: "continuing from the last checkpoint as attempt N". |
| `NoProgress` | Failed | A continuation did not get past the checkpoint it started from (same progress values or folder digest), or ended without saving any. The step is recorded as not verified. | Message with both progress values. |
| `Timeout` | Failed | Historical name of "checkpoint missing": exit 85 but no verified checkpoint copy exists to continue from. Nothing is ever continued from scratch. | Message: "checkpoint not saved: no verified copy of the checkpoint folder to continue from". |
| `RerunNodeFailure`, `RerunPreempted` | Pending | A step with no checkpoint was interrupted by a node failure (`NODE_FAIL`, `BOOT_FAIL`, `REVOKED`, maintenance) or by pre-emption and is re-run from the start, at most twice (`status.reruns`). A continuation interrupted the same way before a new checkpoint starts again from the checkpoint it had (reason `Continuing`) and counts with these. Never after the step's own error, an out-of-memory kill, a cancel or a wall-time kill. | Follower: "re-running from the start (n/2)". |
| `RerunLimit` | Failed | The step was interrupted again after two re-runs (from the start, or from the same checkpoint: two since the step last saved new progress). | Follower: "stopped: the step was interrupted again after 2 re-runs". |
| `WallTimeReached` | Failed | The step's jobs together ran for the platform's cap on its total time (`spec.wallTimeMinutes`; the sum of `status.attempts[].wallMinutes`, which also counts a guest on a shared node) and it was not continued. | Message: "... it reached the platform's cap of ... (N jobs)", N the jobs that ran, and a `WallTimeReached` Warning event. |
| `NoSavedProgress` | Failed | A job ran to its time limit (Slurm `TIMEOUT`) and saved no progress, so there is nothing to continue from. On a shared node a step's own limit stops it with `srun --time`, not as a Slurm job `TIMEOUT`: the slot manager writes `reason=TIMEOUT` into the job comment and the runner reports the attempt as `TIMEOUT` (AC-72). | Message: "Ended: it ran <limit> on <lane> without saving progress. A step that saves progress through the library is continued instead.", and a `NoSavedProgress` Warning event. |
| `TimeLimitRetry` | Pending | The attempt hit a learned time limit (below the declared cap); it runs once more at the declared limit (D-67). A guest on a shared node stopped by its own learned limit is retried the same way. | Follower: "hit its learned time limit; retrying once with the full limit". |
| `Idle` | Failed | The on-node idle watchdog ended the step: GPU (CPU on a CPU class) use below 5 % and no log growth for `spec.idleTimeoutMinutes` (default 20; 0 = off). Exit 236. The node-minutes it saved are recorded. | Follower: "stopped: no GPU use and no output for N min", then the step's last lines. `Idle` Warning event, `kaos_hpc_idle_kills_total`. |
| `InsufficientQuota` | Failed | Staging the dataset or image would exceed the project's scratch quota (space or files) even after evicting everything unused. The runner stops before any copy and submits nothing (exit 237, no site job). | Message: what did not fit, "nothing was copied and nothing in use was deleted", free space or raise the quota. `InsufficientQuota` Warning event. |
| `StagingMismatch` | Failed | The runner and the site's staging tool speak different staging contracts: the two ship separately and one was updated first. The runner asks the tool before it stages; on any difference it stages nothing and submits nothing (exit 241, no site job, settled 0), because a copy made under another contract may hold only part of the dataset. Not a fallback to the in-job copy. The same reason, with its own sentence, when the staging tool is not installed for the project or the login node cannot run it: the runner asks for 20 minutes (the project's credential refresh installs the tool every 15), then stops. This is where a failed install shows: the refresh itself only logs a warning. | Message: both contract numbers, "nothing was staged and nothing was submitted", run again when the update is complete. Or: "the site's staging tool is not installed for this project, or cannot be run", what installs it, run again for a new project, else the refresh's log says why. `StagingMismatch` Warning event. |
| `ReservedName` | Failed | The dataset version holds an object whose name cannot be copied to the site. A file name ending in `.kaos-part` is reserved for the platform (the staging tool's half-downloaded files, named beside their target); the dataset's files live under `<copy>/data/` and the markers of a copy beside that folder, so no other name can collide with one (a `.kaos/` folder or a `.kaos-*` name is data). The runner checks the suffix while it plans the copy; it stages nothing and submits nothing (exit 242, no site job, settled 0). The in-job stage-in checks the names again and ends the job 232 before any download. The same reason covers an object whose path could be written outside the dataset's folder on the site (a `..`, `.` or empty part, a leading `/`, a NUL byte), a file name longer than 245 bytes or a folder name longer than 255, and a file that is also a folder (`a` and `a/b`). A zero-byte folder marker (`docs/`) is none of these: it is skipped. With the staging key every name is checked while the copy is planned; when the job is about to stage in-job (no key, no ssh client, a staging tool not reached within the budget) the runner lists the commit once before it submits. The in-job stage-in applies the same rule before any download and never writes through a folder of its copy that is a symbolic link to elsewhere. | Message: the dataset, the object's name, and the rule it breaks ("a file name ending in .kaos-part is reserved for the platform", or that the path could be written outside the dataset's folder), rename or remove it and commit a new version. `ReservedName` Warning event. |
| `SharedDatasetUnavailable` | Failed | A dataset another project shares (an entry of `spec.inputs` with an `owner`) cannot be read for the step: the owner does not share it with this project (never approved, or the share was withdrawn: the owner's data store refuses the project's token for it), the owner is not a project the project's data store knows or has no public https address a site can reach, or the site's staging tool could not stage it. The runner asks before it stages or submits (the controller cannot know the share), stages nothing and submits nothing (exit 245, no site job, settled 0). A job never downloads a shared dataset itself, so there is no fallback; a copy already on the site is not served once the share is gone. | Message naming the dataset and the owner, "nothing was staged and nothing was submitted", and to ask the owner to share it with this project. `SharedDatasetUnavailable` Warning event. |
| `DatasetNotStaged` | Failed | An own dataset above 50 GB was not staged to the site in the time allowed for its size (the longer of 4 hours and twice the time to copy it at 50 MB/s, at most 72 hours; 12 hours when its size cannot be read; 72 hours in total for all inputs of a step), and the job would have to download it itself on GPU time, which it never does above 50 GB. The runner stops before it submits anything (exit 246, no site job, settled 0). The size is the whole dataset version, also when only a changed part is copied. The same refusal applies when the site's staging tool cannot be used at all. Up to 50 GB the job downloads it as before. Staging continues file by file with the app's key asked for again at each attempt, so running the step again continues the copy while the files are still on the site (a partial copy is kept for a day). | Message: the dataset, its size and that the site could not stage it in time; run the step again. `DatasetNotStaged` Warning event. |
| `AppIdentityUnavailable` | Failed | The step's app has no identity in the data store, so its job could not read or write the app's data as the app. The runner asks the cluster for a short-lived token of the app's workflow service account (`<app>-workflow`, in the job's namespace) and exchanges it at the data store for the app's own key; it refuses the run when the app has no such service account, the runner may not ask for its token, the data store does not know the app (not declared with its namespace) or is too old to know apps, or the data store or the cluster did not answer. The same reason, with its own message, covers a job whose `spec.app` is not the app of the Workflow that owns it, a job whose Workflow names no app, and a served job that names no Workflow (the controller refuses it as `Refused`, nothing is booked; a Workflow that cannot be read right now is asked again, never refused for it), and a project whose HPC identity for the experiment tracker (Secret `mlflow-hpc`) is not ready: the project's admin machine key is never used instead. The job script ends the job 247 too when the app's key never reached the site within 10 minutes, or when the key folder or file is not the job user's own (a link, another owner, group or other permission bits). There is no fallback to the project's token for the data store. | Message naming the app and what is missing, "nothing was staged and nothing was submitted". Exit 247, settled 0. `AppIdentityUnavailable` Warning event. Have the app declared in the data store and deployed to the project, then run the pipeline again. |
| `ResultNotHandedBack` | Failed | The step ended well, but no result of it reached `status.result` (PRD kaos#1911 CON-04). The job on the site hands the result file back when the step exits 0, and ends 243 when it cannot: no token, endpoint or hand-back program, a result file that is not a regular file, cannot be read or is far too large, lakeFS refusing the upload. The runner reports 243 when the step wrote no result, when neither the result nor the record that there is none arrived, or when lakeFS does not answer after four tries; and before it submits anything when the run could never hand a result back (no data-plane token, no lakeFS endpoint, no app). Never a success with an empty result. | Message with the cause, for example "the step ended well but wrote no result (/work/output/kaos-result.json) ...", "... could not hand back its result: lakeFS did not take the step's result (...)", "... could not be fetched from lakeFS after 4 tries (...)". `ResultNotHandedBack` Warning event; the follower prints the reason and the message and the step fails. |
| `InvalidResult` | Failed | The result file reached the runner but is not a result of the step contract: not JSON, not an object, not `version` 1, a `status` other than `ok`, `values`, `reads` or `writes` missing, or a cost over 8 KiB. Exit 244. Nothing is published. | Message naming what is wrong, for example "the step's result costs 9000 bytes, more than the 8192 (8 KiB) a result may cost ...". `InvalidResult` Warning event. |
| `SubmitLimit` | Failed | The site itself refused a submit for its per-user cap (`QOSMaxSubmitJobPerUserLimit`, `AssocMaxSubmitJobLimit`, ...). The runner reports exit 238 with the cap and the count it read from the site. See the Refused form above. | Message with the cap and the count, "resubmit when the count is below the cap". `SubmitLimit` Warning event. |
| `GPUViolation` | Failed | On a node shared by several steps (AC-57 / D-29), the step computed on a GPU outside its own set and the slot manager stopped that step alone; neighbouring steps keep running. The slot manager writes `kaos-state=done rc=N reason=GPUViolation` into the host job's Slurm comment and `gpu: step ... outside its set: stopping it` into the job log; the runner reports exit 240 (live 2026-11-11, job 5447505, read `SiteFAILED` exit 137 before). Prevention first: where `nvidia-container-cli` works the step cannot see the other GPUs (`gpu fence: nvccli` in the job log). | Reason `GPUViolation`; the guest settles 0 node-minutes (its host pays). |
| `MemoryLimit` | Failed | The step used more memory than it had. On a node shared by several steps the slot manager stopped that step alone for using more than its memory share (`kaos-state=done rc=N reason=memkill` in the host job's Slurm comment; the runner reports exit 248; it read `SiteFAILED` exit 137 before). A step the site itself killed for memory (Slurm state `OUT_OF_MEMORY`) ends with the same reason. | Reason `MemoryLimit`; the message says the step used more memory than its share of the node (the node's memory divided by its GPU slots), or that it ran out of memory on its node when the site ended it, and to use less memory in the step. `MemoryLimit` Warning event. A guest settles 0 node-minutes (its host pays). |

Other final states in `status.reason`: `Completed` (Succeeded), `Cancelled` (Cancelled), `Continued` (attempt record
outcome only), `Ended` (the site reported no state), and `Site<STATE>` (the site's own state of an attempt that ended
without one of the reasons above, for example `SiteFAILED` for the step's own non-zero exit).
A guest on a shared node stopped by anything other than its own time limit (exit 143 before its limit) stays
`SiteFAILED` and is not retried; a memory or GPU stop ends `MemoryLimit` or `GPUViolation`.

A host on a shared node (D-26) is `Succeeded` or `Failed` when its step ends, but while its Slurm job still holds the
node for guests the message ends "its Slurm job still holds the node for guests: the booking is held until that job
ends" and the booking stays in the ledger. When the runner reports the job's end (`status.run.hostJobEndTime`) the
attempt is settled to it and the message reads "attempt N settled M node-minutes (its Slurm job held the node until
<time>)". `status.run.endTime` stays the step's own end: a learned time limit comes from the step's run time, never
from the time the node was kept for guests (D-67).

## Held in the site's queue by the site

While a submitted job waits in the site's queue, the follower prints "queue reason: <Slurm's reason>". For the
reasons that mean the site itself holds the job, a plain sentence follows the reason, and the console's job
message reads "held by the site: <the same sentence>" (`HPCSite.status.recentJobs[].message`; the pending reason
stays Slurm's own word).

| Slurm's reason | What the user reads |
|---|---|
| `ReqNodeNotAvail` | the nodes this job needs are not available at the site: down, drained, or reserved (a site maintenance shows like this); the job starts when the site returns them |
| `PartitionDown`, `PartitionInactive` | the site has closed this partition (a site maintenance shows like this); the job starts when the site reopens it |
| `NodeDown` | a node this job needs is down at the site; the job starts when the site brings it back |
| `JobHeldAdmin` | the site's administrators hold this job; it starts when they release it |
| `Reservation` | the reserved nodes this job asks for are not available yet; the job starts when the reservation opens |

`Priority`, `Resources` and the other reasons of the ordinary queue are shown as they are. The site's monthly
account limit has its own reason (`SiteLimit`, above).

## Queue place lost (not a reason: `status.run.queueReplaced`)

A queued site job is replaced by a new one only when its host is gone (a guest) or the controller planned a waiting guest as a host; its
place in the site's queue is lost, so the runner records each replacement (PRD-HPC-1461 AC-35). A queued job is never replaced for a credential: its keys are files the runner replaces while it waits. It is not a
`status.reason`: the job stays `Admitted` (or `Running`) and starts as soon as the new job is scheduled.

| Field | Meaning |
|---|---|
| `status.run.queueReplaced` | The newest 5 replacements of this attempt, oldest first: `at`, `oldSiteJobID`, `newSiteJobID`, `queuedSeconds` (how long the old job had queued) and `reason` (`HostLost` for a guest whose host is gone, `Replanned` for a guest planned as a host). |
| `status.run.queueReplacedCount` | All replacements of this attempt, also the ones no longer listed. |
| `status.attempts[].queueReplaced`, `.queueReplacedCount` | The same, copied when the attempt is settled. |
| `HPCSite.status.recentJobs[].queueReplacedCount` | The total over the job's attempts, for the console to say "queue place lost N times (token refresh)". A count only, so the list stays bounded. |

## Dataset staging (not a reason: `status.run.staged`)

Before it submits the site job the runner stages every input of the step (`spec.inputs`), each at its pinned commit,
on the project's scratch (PRD-HPC-1461, PRD-HPC-1541, PRD kaos#1911). It reports one bounded record per input, and the
follower prints one line from each in the step's own log, in the `HPC: ...` style, so a user does not have to read the
runner Job's log:

```
HPC: dataset <repo>@<short commit> staged (first copy | delta | already cached), <size>, <seconds>s
```

(an already cached copy has no size or seconds). A line appears once, as soon as the runner has reported its record
(with its first status report, while the site job queues); a resubmit that finds the copy resident does not print it again.

| Field | Meaning |
|---|---|
| `status.run.staged[].repo` | The dataset repository. |
| `status.run.staged[].commit` | The pinned commit, the first 12 characters. |
| `status.run.staged[].kind` | `first` (no earlier version on scratch: the whole commit was copied), `delta` (only what differs from an earlier version was copied) or `cached` (already on scratch, or finished by another runner while this one waited: nothing copied). |
| `status.run.staged[].files`, `.bytes` | What this staging copied (0 when `cached`; a delta counts the files it fetched, not the ones it hard-linked). |
| `status.run.staged[].seconds` | How long it took, including a resumed attempt (0 when `cached`). |

A record holds no path and no site identity. There is none for an input the job stages itself (the runner says so in
its log), and none at all when the step has no input. A runner restarted within the same attempt keeps the records its
predecessor reported (its own staging finds the copies resident and would otherwise overwrite "first copy" with
"already cached").

## Cancelling

A cancel (the job deleted, or its Argo Workflow deleted, shut down or ended while the job had not) never releases the
booking on the controller's word alone. The controller starts a cancel-only runner that adopts the site job by its
name, cancels it, and reports the site's final state. Events: `SweepStarted`; `SiteJobUnconfirmed` (a Warning, when
`--sweep-give-up` (default 6 h) passed without the site's confirmation: the attempt is settled up to now and the job
may still run). See [extreme-cases.md](extreme-cases.md) 2.13 and 2.17.

## Budget warning (HPCSite)

| Condition / reason | Meaning |
|---|---|
| `BudgetWarning` True, reason `ThresholdCrossed` | For some allocation, used plus booked is at or above `budget.warnAtPercent` (default 80) of what the project may spend this month. With `source: site` and a `budget.grantNodeHours` figure for the allocation, the base is the month's grant: (grant - left at `observedAt` + used since + booked) / grant, so it counts what was spent before the observation too; without a grant, used plus booked over used plus what is left. Raised whatever `budget.atLimit` is. A `BudgetWarning` Warning event on the HPCSite; metrics `kaos_hpc_budget_warning` and `kaos_hpc_budget_percent`. The same figure is in `HPCSite.status.gpu|cpu|fpga|largeMem.percent` (int, rounded down; `-1` when there is nothing to be a percentage of: the allocation is `unbounded` or has no allowance), so a client reads it without the metric or its own sum; it is always written, so 0 means 0 percent. |
| `BudgetWarning` False, reason `BelowThreshold` | Below it, for every allocation that may spend anything. |
| `SiteReachable` False, reason `NotAnswering` | The site's REST API has not answered for at least 90 s. |
| `SiteReachable` True, reason `Answering` | It answers. |

## Not a `status.reason`

- `TIMEOUT` in a host's Slurm comment (`kaos-state=done rc=143 reason=TIMEOUT`): the slot manager's word that a step
  on a shared node was stopped by its own time limit (it ended by TERM or KILL after running its whole `srun --time`).
  The runner turns it into the attempt state `TIMEOUT` (see `WallTimeReached`).
- `memkill` in a host's Slurm comment (`kaos-state=done rc=N reason=memkill`): the slot manager stopped a step on a
  shared node for using more than its memory share. The attempt ends `Failed/MemoryLimit` (never exit 0; live
  2026-11-10, job 5442274).
- Events not tied to a reason constant: `LaneRefused` (the site refused the lane; the attempt ran on the class
  default), `HostSettledToJobEnd` (a host's attempt settled to its Slurm job's end, booking released), `HostEndUnknown`
  (a Warning: the host's runner ended before the job's end was reported; settled up to now, booking released),
  `ReportedTimeDiscarded` (implausible site times were ignored in settlement),
  `RunnerStartBlocked` (the runner Job cannot start, with the cause).
