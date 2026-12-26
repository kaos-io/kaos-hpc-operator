package v1alpha1

import (
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ProjectLabel names the KAOS project a namespace belongs to. kubecore-operator writes it on every
// environment namespace and on the project's HPC namespace; tenants cannot set it (PRD-HPC-1461
// 3.11, T-02). An HPCArgoWorkflowJob never names its project: the controller reads this label.
const ProjectLabel = "hpc.kaos.io/project"

// Phase of an HPCArgoWorkflowJob.
// +kubebuilder:validation:Enum=Pending;Waiting;Refused;Admitted;Running;Succeeded;Failed;Cancelled
type Phase string

const (
	// PhasePending: not judged yet.
	PhasePending Phase = "Pending"
	// PhaseWaiting: admissible later, held KAOS-side with a reason (D-24, D-49).
	PhaseWaiting Phase = "Waiting"
	// PhaseRefused: never admissible as asked; terminal (D-24, D-41).
	PhaseRefused Phase = "Refused"
	// PhaseAdmitted: booked; the submitter may submit it.
	PhaseAdmitted Phase = "Admitted"
	// PhaseRunning: the site job exists (queued or running).
	PhaseRunning Phase = "Running"
	// PhaseSucceeded, PhaseFailed, PhaseCancelled: terminal, settled.
	PhaseSucceeded Phase = "Succeeded"
	PhaseFailed    Phase = "Failed"
	PhaseCancelled Phase = "Cancelled"
)

// Reasons the controller writes in status.reason. docs/reasons.md says what each one means and what the user
// sees.
const (
	ReasonAdmitted         = "Admitted"
	ReasonWaitingForBudget = "WaitingForBudget"
	ReasonConcurrencyLimit = "ConcurrencyLimit"
	ReasonBudgetBlocked    = "BudgetBlocked"
	// ReasonSiteLimit: the site's own monthly account limit, not the project's share, stops the job
	// (PRD-HPC-1461 AC-23). Refused at admission when the site's remainder is what the job cannot fit;
	// shown instead of Slurm's AssocGrp*Minutes while a submitted job queues behind that limit.
	ReasonSiteLimit = "SiteLimit"
	// ReasonSubmitLimit: the site's cap on queued plus running jobs per user (Slurm MaxSubmitJobs, or a
	// QOSMaxSubmitJobPerUserLimit refusal) stops a new job (PRD-HPC-1461 AC-39, amended 2026-11-09). The
	// job FAILS with the cap and the count in the message; it does not wait (unlike ConcurrencyLimit,
	// D-49). Refused at admission when the project's own jobs already fill the cap from the site profile
	// (HPCSite spec.profile.maxSubmitJobs); Failed when the site itself refused the submit (the runner
	// reports ExitCodeSubmitLimit). Platform site operations (site jobs, staging, cancel) are not judged.
	ReasonSubmitLimit = "SubmitLimit"
	// ReasonInsufficientQuota: staging the dataset or the image would exceed the project's scratch
	// quota (space or files) even after evicting everything unused; the step stops before any copy
	// (PRD-HPC-1461 AC-33, D-06). Terminal. The runner reports it with ExitCodeInsufficientQuota.
	ReasonInsufficientQuota = "InsufficientQuota"
	// ReasonInvalidImage: the step's image reference is not registry-host/repository with a tag or digest, so it
	// can never be pulled. Refused at admission (nothing booked), or Failed when the runner finds it (exit
	// ExitCodeInvalidImage, no site job). Terminal; no credential retry can fix it.
	ReasonInvalidImage = "InvalidImage"
	// ReasonStagingMismatch: the site's staging tool and the runner speak different staging contracts (the two
	// ship separately and one was updated first), so no copy of the dataset can be trusted to be whole
	// (PRD kaos#1911 F-04); or the staging tool is not installed for the project (the login node could not run
	// it for 20 minutes), and the message says which. Failed before anything is staged or submitted; the runner
	// reports it with ExitCodeStagingMismatch. Terminal: it ends when the other side is updated or installed.
	ReasonStagingMismatch = "StagingMismatch"
	// ReasonReservedName: the dataset version holds an object whose name cannot be copied to the site. It is
	// reserved for the platform there (a root name starting with ".kaos-", or a file name ending in
	// ".kaos-part"), where it would be taken for a marker of the copy; or its path could leave the dataset's
	// folder (a ".." or "." or empty part, a leading "/", a NUL byte); or it is too long for a file name there;
	// or it is a file that is also a folder ("a" and "a/b"). Failed before anything is staged or submitted; the
	// runner reports it with ExitCodeReservedName and its message names the object and which rule it breaks.
	// Terminal: it ends with a new version of the dataset.
	ReasonReservedName = "ReservedName"
	// ReasonNoContext: the job carries no step context (spec.context). It was created by a follower from before
	// the step contract (PRD kaos#1911), or stored before the definition changed and read back without the
	// fields that were removed. Refused before anything is booked; a job that was already booked ends Failed
	// with this reason instead of starting, or publishing, without its data. Terminal: run the pipeline again.
	ReasonNoContext = "NoContext"
	// ReasonSharedDatasetUnavailable: an entry of spec.inputs names an owner, a dataset another project shares, and
	// it cannot be read for the step: the owner does not share it with this project (never approved, or withdrawn),
	// the owner is not known or cannot be reached from a site, or the site could not stage it (a job never downloads
	// a shared dataset itself). The runner reports it with ExitCodeSharedDatasetUnavailable before it stages or
	// submits anything; its message names the dataset and the owner. Terminal: ask the owner to share it, then run
	// the pipeline again.
	ReasonSharedDatasetUnavailable = "SharedDatasetUnavailable"
	// ReasonAppIdentityUnavailable: the step's app has no identity in the data store, so a job could not read or write
	// the app's data as the app: the app has no workflow service account in the job's namespace, is not declared in the
	// data store with that namespace, the runner may not ask for its token, or the data store did not give a key. The
	// runner reports it with ExitCodeAppIdentityUnavailable before it stages or submits anything (the job script
	// reports it too when the app's key never reached the site); its message names the app. There is no fallback to
	// the project's token. Terminal: have the app declared and deployed to the project, then run the pipeline again.
	ReasonAppIdentityUnavailable = "AppIdentityUnavailable"
	// ReasonDatasetNotStaged: an own dataset in spec.inputs is above 50 GB and the site could not stage it in the
	// time the runner allows for its size (4 hours at least, 72 at most), and a job never downloads a dataset that
	// large itself on GPU time. The runner reports it with ExitCodeDatasetNotStaged before it submits anything; its
	// message names the dataset and its size. Terminal: run the step again, the copy continues where it stopped.
	ReasonDatasetNotStaged = "DatasetNotStaged"
	// ReasonResultNotHandedBack: the step ended well, but no result of it reached status.result: the step wrote
	// none, the job could not read or upload the result file, or the runner could not fetch it (PRD kaos#1911
	// CON-04). Also when the run has no way to hand a result back at all (no data-plane token,
	// no lakeFS endpoint, no outputs repository): then nothing is submitted. The job is Failed and publishes no
	// result; the message names the cause. The job script and the runner report ExitCodeResultNotHandedBack.
	ReasonResultNotHandedBack = "ResultNotHandedBack"
	// ReasonInvalidResult: the step ended well and its result file reached the runner, but it is not a result
	// of the step contract: not a JSON object, not version 1 with status "ok" and the three fields values,
	// reads and writes, or it costs more than 8 KiB. The job is Failed and publishes no result; the message
	// names what is wrong. The runner reports ExitCodeInvalidResult.
	ReasonInvalidResult        = "InvalidResult"
	ReasonMultiNodeUnsupported = "MultiNodeUnsupported"
	ReasonClassNotAllowed      = "ClassNotAllowed"
	ReasonNoProject            = "NoProject"
	ReasonNoSite               = "NoSite"
	// Continuation (D-44 as amended 2026-11-05, F-29, T-19).
	// ReasonContinuing: the attempt ended with a verified checkpoint copy and the next attempt (phase Pending)
	// starts from it.
	ReasonContinuing = "Continuing"
	// ReasonNoSavedProgress: a job ran to its time limit and left no saved progress, so the step is not continued
	// (D-75, ending 2). The message says how long it ran and on which lane.
	ReasonNoSavedProgress = "NoSavedProgress"
	// ReasonCheckpointMissing: the step exited 85 but no verified checkpoint copy exists to continue from. The
	// reason string is "Timeout" for historical reasons; read it as "checkpoint missing".
	ReasonCheckpointMissing = "Timeout"
	// ReasonWallTimeReached: the step ran to its time limit (Slurm TIMEOUT) and was not continued.
	ReasonWallTimeReached = "WallTimeReached"
	ExitCodeContinue      = int32(85)
	// ReasonIdle: the on-node idle watchdog ended a hung step (PRD-HPC-1461 D-72, F-46). The job
	// script exits ExitCodeIdle for it; the attempt is Failed with this reason.
	ReasonIdle = "Idle"
	// ExitCodeIdle is the job script's exit code for a step the idle watchdog ended. It sits in the
	// script's own range (231-235), clear of any code a step is likely to choose.
	ExitCodeIdle = int32(236)
	// ExitCodeInsufficientQuota is the exit code the runner reports (state FAILED, no site job) when staging
	// stopped for want of scratch quota. Next to ExitCodeIdle, in the same reserved range.
	ExitCodeInsufficientQuota = int32(237)
	// ExitCodeSubmitLimit is the exit code the runner reports (state FAILED, no site job) when the site
	// refused the submit because of its submit cap (AC-39). Next to ExitCodeInsufficientQuota.
	ExitCodeSubmitLimit = int32(238)
	// ExitCodeInvalidImage is the exit code the runner reports (state FAILED, no site job) for an unpullable image reference.
	ExitCodeInvalidImage = int32(239)
	// ReasonGPUViolation: on a node shared by several steps, the slot manager stopped this step for computing on a
	// GPU outside its set. The runner reports ExitCodeGPUViolation for it; the attempt is Failed with this reason.
	ReasonGPUViolation = "GPUViolation"
	// ExitCodeGPUViolation is the exit code the runner reports for a step stopped for GPUViolation. Next to
	// ExitCodeInvalidImage, in the same reserved range.
	ExitCodeGPUViolation = int32(240)
	// ReasonMemoryLimit: the step used more memory than it had. On a node shared by several steps the slot manager
	// stopped it for using more than its memory share; the runner reports ExitCodeMemoryLimit for it. A step the site
	// itself killed for memory (state OUT_OF_MEMORY) ends with the same reason. The attempt is Failed.
	ReasonMemoryLimit = "MemoryLimit"
	// ExitCodeMemoryLimit is the exit code the runner reports for a step the slot manager stopped for memory. After
	// ExitCodeAppIdentityUnavailable, the last free code of the reserved range.
	ExitCodeMemoryLimit = int32(248)
	// ExitCodeStagingMismatch is the exit code the runner reports (state FAILED, no site job) when the site's
	// staging tool speaks another staging contract.
	ExitCodeStagingMismatch = int32(241)
	// ExitCodeReservedName is the exit code the runner reports (state FAILED, no site job) when the dataset
	// holds an object whose name is reserved for the platform or whose path could leave the dataset's folder.
	ExitCodeReservedName = int32(242)
	// ExitCodeSharedDatasetUnavailable is the exit code the runner reports (state FAILED, no site job) when a
	// dataset another project shares cannot be read for the step.
	ExitCodeSharedDatasetUnavailable = int32(245)
	// ExitCodeAppIdentityUnavailable is the exit code the runner reports (state FAILED, no site job) when the app has
	// no identity in the data store; the job script exits with it when the app's key never reached the site.
	ExitCodeAppIdentityUnavailable = int32(247)
	// ExitCodeDatasetNotStaged is the exit code the runner reports (state FAILED, no site job) when a dataset too
	// large for the job to download was not staged in time.
	ExitCodeDatasetNotStaged = int32(246)
	// ExitCodeResultNotHandedBack is the exit code of a job whose step ended well but whose result could not be
	// handed back: the job script exits with it when it cannot read or upload the result file, and the runner
	// reports it (state FAILED) when it cannot fetch what the job uploaded, or before it submits anything when
	// the run has no way to hand a result back.
	ExitCodeResultNotHandedBack = int32(243)
	// ExitCodeInvalidResult is the exit code the runner reports (state FAILED) when the result file the job
	// handed back is not a result of the step contract.
	ExitCodeInvalidResult = int32(244)
	// ContextMaxLength and ResultMaxLength are the caps of the step contract (docs/step-contract.md, section 7):
	// what a step context and a result may cost. A value's length is never more than its cost, so the definition
	// allows every value within its cap.
	ContextMaxLength = 96 * 1024
	ResultMaxLength  = 8 * 1024
	// ContextEnv is the one value a step receives (docs/step-contract.md, section 2): the follower reads the
	// step context from it, and the runner and the step in the job get it under the same name.
	ContextEnv = "KAOS_STEP_CONTEXT"
	// StepKindLabel is the label every pod and HPC job of a step carries: the step's kind (kind= in pipeline.py).
	StepKindLabel = "platform.kubecore.io/step-kind"
	// DefaultIdleTimeoutMinutes is the idle window of a step that does not set one (D-72).
	DefaultIdleTimeoutMinutes = int32(20)
	// ReasonSiteUnavailable: the site does not answer (connection errors, 5xx, timeouts, slurmctld down). The job
	// WAITS (phase Waiting before admission, Admitted after it, no runner Job is created) and resumes when the
	// site answers; after the controller's --site-outage-max it ends Failed with this reason (PRD-HPC-1461
	// AC-28, AC-30). Also the pending reason a runner reports while it waits for the site.
	ReasonSiteUnavailable = "SiteUnavailable"
	// ReasonSiteAccessRefused: the site answers but refuses the platform's sign-in (HTTP 401 or 403). A site in
	// maintenance does this while it lasts; so does an access key the site no longer accepts. The runner waits
	// for it as long as for an unreachable site (shown as the pending reason), then the attempt fails with it.
	ReasonSiteAccessRefused = "SiteAccessRefused"
	// ConditionSiteUnavailable is the job condition that is True while the job waits for an unreachable site;
	// its lastTransitionTime is when the wait began, which the outage bound counts from.
	ConditionSiteUnavailable = "SiteUnavailable"
	// ReasonRunnerFailed: the runner Job ended (backoff exhausted) without a terminal report (phase 1).
	ReasonRunnerFailed = "RunnerFailed"
	// ReasonSiteMissing is the reason while the job's HPCSite is gone and the grace period runs.
	ReasonSiteMissing = "HPCSiteMissing"
	// ReasonInvalidSpec: the spec asks for something the API does not allow (phase 1: env outside
	// the allowlist). Terminal, with the phase Refused.
	ReasonInvalidSpec = "InvalidSpec"
	// ReasonTimeLimitRetry: the attempt hit a learned time limit (Slurm TIMEOUT) below the spec's
	// cap; the job runs once more at the declared limit (PRD-HPC-1461 D-67).
	ReasonTimeLimitRetry = "TimeLimitRetry"
	// ReasonLaneNotAllowed: the lane the person chose (spec.lane) is not one this step may use: not in the
	// controller's candidate list and not the class default, not allowed for the class, preemptible, or its
	// maximum time is below the step's limit. Terminal, with the phase Refused (PRD-HPC-1461 D-84, AC-108).
	ReasonLaneNotAllowed = "LaneNotAllowed"
	// ReasonNoProgress: a continuation did not get past the checkpoint it started from (D-75 3).
	ReasonNoProgress = "NoProgress"
	// Tier 1 (D-75): a step without a checkpoint is re-run from the start after an end that is not its
	// own fault, at most MaxReruns times. One reason per kind of end, so the user reads why.
	ReasonRerunNodeFail  = "RerunNodeFailure"
	ReasonRerunPreempted = "RerunPreempted"
	ReasonRerunLimit     = "RerunLimit"
	// MaxReruns caps the re-runs of a step: from the start when it has no checkpoint, from the same checkpoint
	// when a continuation was stopped before it saved a new one.
	MaxReruns = int32(2)
)

// CancelFinalizer holds a serve-mode job until its runner Job is gone and its attempt is settled
// (PRD-HPC-1461 D-04): cancel is the controller's, so a lost follower never orphans a site job.
const CancelFinalizer = "hpc.kaos.io/cancel"

// CancelRequestedAnnotation is set by the controller on the job, with an RFC3339 time, BEFORE it
// deletes the runner Job for a real cancel (job deleted, Workflow deleted, shut down or ended). A
// runner pod also gets SIGTERM when its node drains or evicts it; the runner cancels the site job
// only when it finds this annotation on its HPCArgoWorkflowJob, otherwise it exits and the Job
// starts a replacement that re-attaches. The controller waits until the annotation is in the API
// (not just its cache) before it deletes the runner Job.
const CancelRequestedAnnotation = "hpc.kaos.io/cancel-requested"

// RetryRequestedAnnotation is set by a follower that re-attached to a job that had already ended without success:
// it asks the controller whether a person pressed Retry (PRD 2649 F-80). Its value is "<id>/<n>": an id only that
// follower has, and a count it raises every few seconds while it waits. The count, not a time, shows the controller that
// somebody still waits, so no clocks are compared. The answer is in status.retry, for the id. The follower removes the
// annotation when it stops waiting. It never decides itself, and a job that runs is never asked about.
const RetryRequestedAnnotation = "hpc.kaos.io/retry-requested"

// PressRetryAgain ends status.retry.message when the step was not run again although Retry was pressed, and a new
// Retry can help. It is never there when only the step's pod was replaced.
const PressRetryAgain = "Press Retry again."

// RetryRequestID is the id in a value of RetryRequestedAnnotation: what status.retry.request names.
func RetryRequestID(value string) string {
	id, _, _ := strings.Cut(value, "/")
	return id
}

// ItemAnnotation is set by the follower on the job of one item of a matrix step: the item's index (the step
// context's matrix.index), in decimal. The items of a matrix step share spec.stepName, so this is what tells
// their jobs apart for the run page and the run history (PRD 2649 F-54, F-56, F-58). It is absent on a step that
// is not a matrix item, and on a job made by a follower from before it. Metadata, not spec: it is not compared
// when a pod re-attaches to the job.
const ItemAnnotation = "hpc.kaos.io/item"

// AllowedEnvNames are the only environment variables a job's spec may set on the runner
// (PRD-1461 phase 1 contract section 1). Everything that names an identity, a path, a class table
// or an endpoint comes from the HPCSite and the operator-rendered ConfigMap, never from the
// tenant (T-02). The CRD enforces the list with CEL; the controller enforces it again.
var AllowedEnvNames = []string{"KAOS_LIB_SUPPORT"}

// WorkflowRef names the Argo Workflow a serve-mode job belongs to.
type WorkflowRef struct {
	// Name of the Workflow, in the job's namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
	// UID of the Workflow. A Workflow of that name with another UID counts as deleted.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	UID string `json:"uid"`
}

// Sharing is the job's node-sharing scope (PRD-1609).
type Sharing struct {
	// Scope jobs must have in common to share a node.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]{8,16}$`
	Scope string `json:"scope"`
}

// NameValue is one environment variable.
type NameValue struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Name string `json:"name"`
	// +kubebuilder:validation:MaxLength=2048
	Value string `json:"value"`
}

// HPCArgoWorkflowJobSpec is one pipeline step to run on an HPC site (D-01).
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable; create a new HPCArgoWorkflowJob"
type HPCArgoWorkflowJobSpec struct {
	// Class is the site class the user picked, for example meluxina-gpu.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Class string `json:"class"`
	// Image of the step.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`
	// Command of the step.
	// +optional
	Command []string `json:"command,omitempty"`
	// WallTimeMinutes is the platform's cap on the step's total time over all its jobs (D-75). The time of one
	// job is the controller's choice (status.placement.timeLimitMinutes), at most the lowest of the class's, the
	// site's and the data access's maximum.
	// +kubebuilder:validation:Minimum=1
	WallTimeMinutes int32 `json:"wallTimeMinutes"`
	// TimeLimitSource says who set wallTimeMinutes when it is not the platform's own cap: run-form means the person
	// who started the run gave this step a time limit in the run form (PRD-HPC-1461 D-84, F-59). The controller then
	// asks the site for that limit (still bounded by the class's and the site's maximum) instead of the learned one,
	// and status.placement.source says so. Empty: wallTimeMinutes is the platform's cap.
	// +kubebuilder:validation:Enum=run-form
	// +optional
	TimeLimitSource string `json:"timeLimitSource,omitempty"`
	// Lane is the lane (site QoS name) the person who started the run chose for this step in the run form
	// (PRD-HPC-1461 D-84, F-59). Empty or auto: the controller chooses (D-68). Any other value must be a lane of the
	// controller's candidate list or the class's own default QoS, and the step's time limit must fit it; else the job
	// is refused at admission with the reason in status. A chosen lane that is full, refused by the site or whose
	// reservation has ended falls back to auto, and status.placement says so.
	// +kubebuilder:validation:Pattern=`^(auto|[A-Za-z0-9][A-Za-z0-9_.-]{0,62})$`
	// +optional
	Lane string `json:"lane,omitempty"`
	// Nodes the job asks for. Only 1 is admitted (D-41, CON-06); more is refused with a reason.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=1
	// +optional
	Nodes int32 `json:"nodes,omitempty"`
	// App is the app the step belongs to, as the step context names it.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=55
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	App string `json:"app"`
	// Context is the step context (docs/step-contract.md, section 3) in wire form, exactly as the follower
	// received it in KAOS_STEP_CONTEXT. The step in the job gets it under the same name, unchanged. Nothing
	// rewrites it. A job without it is refused.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=98304
	Context string `json:"context"`
	// Inputs are the datasets staged on the site before the step starts, each pinned to one commit: every
	// read of the context's ledger and every dataset a needed step wrote. The follower fills it from the
	// context and from nothing else; the runner stages exactly these commits and never resolves a version.
	// Absent: the step reads no dataset.
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	Inputs []StepInput `json:"inputs,omitempty"`
	// StepName is the DAG step's name (the Argo step-name input). Setting it turns on
	// serve mode: the controller runs the job through a runner Job (PRD-HPC-1461 D-58, D-64).
	// Without it the job behaves as in phase 0 (observe and admit; the in-pod runner submits).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	StepName string `json:"stepName,omitempty"`
	// Workflow is the Argo Workflow that owns the step. The controller cancels the job when the
	// Workflow is deleted, shut down or ended (D-04).
	// +optional
	Workflow *WorkflowRef `json:"workflow,omitempty"`
	// Sharing opts the job into node sharing under a scope (PRD-1609). Absent: no sharing.
	// A chosen lane (spec.lane other than auto) also switches sharing off: the step runs alone (PRD 2649 F-83).
	// +optional
	Sharing *Sharing `json:"sharing,omitempty"`
	// IdleTimeoutMinutes is the idle watchdog's window (D-72, F-46): when the step's GPU (CPU on a
	// CPU class) utilisation stays below 5 % and its log does not grow for this many consecutive
	// minutes, the job ends the step with reason Idle. 0 disables the watchdog. Absent: 20.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=20
	// +optional
	IdleTimeoutMinutes *int32 `json:"idleTimeoutMinutes,omitempty"`
	// Env is extra environment for the step, from a fixed allowlist: KAOS_LIB_SUPPORT. Nothing else is
	// accepted (T-02).
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:XValidation:rule="self.all(e, e.name in ['KAOS_LIB_SUPPORT'])",message="env may only set KAOS_LIB_SUPPORT"
	// +listType=map
	// +listMapKey=name
	// +optional
	Env []NameValue `json:"env,omitempty"`
}

// StepInput is one dataset the step reads, at one commit.
type StepInput struct {
	// Name is the input's name: what the step asks for (input("name")). On the site the staged copy is the
	// folder of this name under the step's staged root.
	// +kubebuilder:validation:MaxLength=40
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9]([A-Za-z0-9_-]*[A-Za-z0-9])?$`
	Name string `json:"name"`
	// Repo is the dataset's repository: a platform Dataset is a repository named dataset-<name>.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^dataset-[a-z0-9][a-z0-9-]{0,54}$`
	Repo string `json:"repo"`
	// Commit is the lakeFS commit that is staged and read.
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{64}$`
	Commit string `json:"commit"`
	// Ref is what the run asked for (latest, a name, a commit). It is a label: the commit decides what is read.
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][A-Za-z0-9._-]*(/[A-Za-z0-9][A-Za-z0-9._-]*)*$`
	// +optional
	Ref string `json:"ref,omitempty"`
	// Owner is the project that shares the dataset with this one. Absent: the project's own dataset. The runner
	// stages a shared dataset from the owner's data store into this project's own folder on the site (one copy per
	// reading project) and the job never downloads it itself.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`
	// +optional
	Owner string `json:"owner,omitempty"`
	// Line is reserved for the branch form of a dataset (PRD kaos#1911 D-01). Nothing reads it yet.
	// +kubebuilder:validation:MaxLength=255
	// +optional
	Line string `json:"line,omitempty"`
}

// SiteRef names an HPCSite.
type SiteRef struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
}

// Booking is what admission reserved for the job (D-12).
type Booking struct {
	// Site the job was admitted to (the HPCSite's spec.site) and the HPCSite that holds the ledger.
	Site     string `json:"site"`
	SiteName string `json:"siteName"`
	// SiteNamespace is where the HPCSite lives (the project's HPC namespace).
	SiteNamespace string `json:"siteNamespace"`
	Tier          Tier   `json:"tier"`
	// NodeMinutes booked: nodes × wall time.
	NodeMinutes int64 `json:"nodeMinutes"`
	// At is when the booking was made.
	At metav1.Time `json:"at"`
}

// GPUUtilization is one GPU's utilisation in percent, as sampled on the compute node (nvidia-smi).
type GPUUtilization struct {
	// GPU is the GPU's position in the node's nvidia-smi list ("0", "1", ...).
	// +kubebuilder:validation:MaxLength=8
	GPU string `json:"gpu"`
	// Percent is the latest reading.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	Percent int32 `json:"percent"`
	// MaxPercent is the highest reading of this site job.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	MaxPercent int32 `json:"maxPercent"`
}

// Staging kinds: how the dataset copy on the site's scratch came to be.
const (
	StagingFirst  = "first"  // no earlier version of the repository was on scratch: the whole commit was copied
	StagingDelta  = "delta"  // only what differs from an earlier version was copied
	StagingCached = "cached" // the commit was already on scratch: nothing was copied
)

// StagingStatus says how one dataset of the step was staged on the site's scratch before the site job was
// submitted. It is bounded (one short record, no paths) and set by the runner; the follower prints it
// as one line in the step's log.
type StagingStatus struct {
	// Repo is the dataset repository's name.
	// +kubebuilder:validation:MaxLength=128
	Repo string `json:"repo"`
	// Commit is the pinned commit, shortened to 12 characters.
	// +kubebuilder:validation:MaxLength=12
	Commit string `json:"commit"`
	// Kind is first, delta or cached.
	// +kubebuilder:validation:Enum=first;delta;cached
	Kind string `json:"kind"`
	// Files is the number of files copied in this staging (0 when cached).
	// +kubebuilder:validation:Minimum=0
	Files int32 `json:"files"`
	// Bytes is the number of bytes copied in this staging (0 when cached).
	// +kubebuilder:validation:Minimum=0
	Bytes int64 `json:"bytes"`
	// Seconds is how long the staging took (0 when cached).
	// +kubebuilder:validation:Minimum=0
	Seconds int32 `json:"seconds"`
}

// QueueReplacedKept is how many replacements status.run.queueReplaced (and an attempt record) lists: the
// newest. The count of all of them is kept apart.
const QueueReplacedKept = 5

// QueueReplacement is one queued site job the runner replaced by a fresh one (PRD-HPC-1461 AC-35): the
// replacement loses the job's place in the site's queue, so it is recorded.
type QueueReplacement struct {
	// At is when the runner replaced the job.
	At metav1.Time `json:"at"`
	// OldSiteJobID is the cancelled job; NewSiteJobID its replacement.
	// +kubebuilder:validation:MaxLength=32
	OldSiteJobID string `json:"oldSiteJobID"`
	// +kubebuilder:validation:MaxLength=32
	NewSiteJobID string `json:"newSiteJobID"`
	// QueuedSeconds is how long the old job had been queued.
	// +kubebuilder:validation:Minimum=0
	QueuedSeconds int64 `json:"queuedSeconds"`
	// Reason: HostLost (the host a guest waited for is gone), Replanned (the controller planned a
	// waiting guest as a host).
	Reason QueueReplacementReason `json:"reason"`
}

// QueueReplacementReason says why a queued site job was replaced.
// +kubebuilder:validation:Enum=HostLost;Replanned
type QueueReplacementReason string

// RunStatus is written by the submitter (in phase 0 the in-pod runner, D-34): what the site says
// about the current attempt's site job. The controller only reads it.
type RunStatus struct {
	// Attempt this report is about (status.attempt when it was written). A report of an earlier
	// attempt is ignored.
	// +kubebuilder:validation:Minimum=1
	// +optional
	Attempt int32 `json:"attempt,omitempty"`
	// SiteJobID is the scheduler's job id.
	// +optional
	SiteJobID string `json:"siteJobID,omitempty"`
	// State is the scheduler's job state, for example PENDING, RUNNING, COMPLETED, FAILED, TIMEOUT.
	// +optional
	State string `json:"state,omitempty"`
	// ExitCode of the job's step; 85 means it saved and continues (D-44). Codes the job script and the runner
	// reserve: 210 (no Apptainer), 231 (image pull), 232 (staging), 233 (batch script), 234 (no verified
	// checkpoint to restore), 235 (checkpoint copy or job comment failed), 236 (Idle), 237 (InsufficientQuota),
	// 238 (SubmitLimit), 239 (InvalidImage), 240 (GPUViolation), 241 (StagingMismatch), 242 (ReservedName),
	// 243 (ResultNotHandedBack), 244 (InvalidResult), 245 (SharedDatasetUnavailable), 246 (DatasetNotStaged), 247 (AppIdentityUnavailable), 248 (MemoryLimit).
	// +optional
	ExitCode *int32 `json:"exitCode,omitempty"`
	// StartTime and EndTime as the site reports them.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
	// +optional
	EndTime *metav1.Time `json:"endTime,omitempty"`
	// CancelAcceptedAt is when the site last took a cancel of this site job, or last showed the job live after that
	// (PRD 2649 F-82). It is no proof that the job is over: the site's own end replaces it. When no one can ask the site for that end, the attempt is settled
	// up to this time.
	// +optional
	CancelAcceptedAt *metav1.Time `json:"cancelAcceptedAt,omitempty"`
	// Terminal is set by the submitter once the job will not run again (it gave up retrying).
	// +optional
	Terminal bool `json:"terminal,omitempty"`
	// HostSiteJobID is set when a host job of the same project took this job onto its node
	// (node sharing, PRD-1609 D-26). The host's booking then covers the node.
	// +optional
	HostSiteJobID string `json:"hostSiteJobID,omitempty"`
	// Slot is the GPU slot the host gave this job.
	// +optional
	Slot *int32 `json:"slot,omitempty"`
	// HostJobOpen is set on a host's terminal report when its step ended but its Slurm job still holds the
	// node for guests (node sharing, D-26): the site charges the node until that job ends. The runner
	// reports the job's own end with HostJobOpen unset; until then the host's booking stays held.
	// +optional
	HostJobOpen bool `json:"hostJobOpen,omitempty"`
	// HostJobEndTime is the end of a host's Slurm job when it ended after the step (D-26): the attempt is
	// settled to it. EndTime stays the step's own end, so a learned limit comes from the step's run time,
	// never from the time the node was kept for guests (D-67).
	// +optional
	HostJobEndTime *metav1.Time `json:"hostJobEndTime,omitempty"`
	// CheckpointRef names the newest verified checkpoint copy the job left on the site's scratch, as
	// scratch://<tar path>#<sha256> (T-19). It is reported with every recoverable end (exit 85, wall time, node
	// failure, pre-emption, idle kill), and with the step's own error, which only a person's Retry continues from.
	// Without it a step is not continued from a checkpoint.
	// +optional
	CheckpointRef string `json:"checkpointRef,omitempty"`
	// LogOffset is how far into the site job's output file the runner has printed (bytes), so a
	// restarted runner prints each line once (PRD-1461 D-65, AC-70).
	// +kubebuilder:validation:Minimum=0
	// +optional
	LogOffset int64 `json:"logOffset,omitempty"`
	// GPUUtilization is the step's GPU use as the on-node sampler last read it, per GPU (last value and
	// highest value of this site job). The runner reports it with the log offset every 30 s while the
	// job runs; the controller exports it as kaos_hpc_job_gpu_utilization_percent (PRD-1461 AC-69).
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=gpu
	// +optional
	GPUUtilization []GPUUtilization `json:"gpuUtilization,omitempty"`
	// Staged says how each of the step's inputs (spec.inputs) was staged before submit, one record per dataset
	// commit (first copy, delta or already cached; what was copied and how long it took). Absent when the step
	// has no input; an input the job stages itself has no record. The follower prints one "HPC: dataset ...
	// staged" line per record.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	Staged []StagingStatus `json:"staged,omitempty"`
	// QueueReplaced lists the newest replacements of a queued site job of this attempt (at most
	// QueueReplacedKept, oldest first); QueueReplacedCount counts all of them. A queued job is replaced
	// before its credentials expire, which loses its place in the site's queue (AC-35).
	// +kubebuilder:validation:MaxItems=5
	// +optional
	QueueReplaced []QueueReplacement `json:"queueReplaced,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	QueueReplacedCount int32 `json:"queueReplacedCount,omitempty"`
	// LastLog is the tail of the step's log (a few lines, at most 2 KiB), reported only when the
	// idle watchdog ended the step, so the controller can name what the step last said (D-72).
	// +kubebuilder:validation:MaxLength=2048
	// +optional
	LastLog string `json:"lastLog,omitempty"`
	// Message is a plain sentence from the submitter about why the attempt ended, set when the controller
	// cannot know it from the site (InsufficientQuota: what did not fit; SubmitLimit: the site's cap and the
	// count it read). At most 512 characters.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	Message string `json:"message,omitempty"`
	// Checkpoint is what the job reported about the checkpoint copies it keeps (D-74, D-75): the newest
	// copy's progress and size, and the step's and project's total. Reported with every attempt end.
	// +optional
	Checkpoint *CheckpointInfo `json:"checkpoint,omitempty"`
	// QOS and Reservation are what the site job was actually submitted with. The submitter reports
	// them because it may fall back from a lane the site refused (PRD-HPC-1461 D-68).
	// +optional
	QOS string `json:"qos,omitempty"`
	// +optional
	Reservation string `json:"reservation,omitempty"`
}

// CheckpointInfo describes the newest persisted copy of a step's checkpoint folder.
type CheckpointInfo struct {
	// ProgressValues are the numbers the copy's progress is compared by (epoch, step, ...; most
	// significant first), when the step saved through the KAOS library. Empty: compare Digest.
	// +optional
	ProgressValues []int64 `json:"progressValues,omitempty"`
	// ProgressText is the progress in words, for example "epoch=3 step=1200".
	// +kubebuilder:validation:MaxLength=200
	// +optional
	ProgressText string `json:"progressText,omitempty"`
	// Digest identifies the folder's content (sha256 over its files' checksums). A copy with another digest
	// than the one before it counts as progress when the step reports no progress values.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Digest string `json:"digest,omitempty"`
	// Bytes is the size of the newest copy.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Bytes int64 `json:"bytes,omitempty"`
	// StepBytes is all the copies the step holds (at most two) and ProjectBytes all checkpoint copies of the
	// project, as read when the report was written.
	// +kubebuilder:validation:Minimum=0
	// +optional
	StepBytes int64 `json:"stepBytes,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	ProjectBytes int64 `json:"projectBytes,omitempty"`
	// SkippedReason is why the latest periodic copy was skipped (space guard), when it was.
	// +kubebuilder:validation:MaxLength=300
	// +optional
	SkippedReason string `json:"skippedReason,omitempty"`
}

// SiteObservation is what the controller's one batched poll per HPCSite per interval saw of the
// attempt's site job (PRD-HPC-1461 D-36, D-45). The controller writes it; the runner reads its job's
// state here instead of calling the site's REST API itself while the job is pending or running.
type SiteObservation struct {
	// JobID is the site job this observation is about (a resubmit changes it; a reader ignores an
	// observation of another id).
	JobID string `json:"jobID"`
	// State is the scheduler's job state(s), comma separated, for example PENDING or RUNNING. Empty:
	// the site no longer lists the job (it left slurmctld's memory), so the reader asks accounting.
	// +optional
	State string `json:"state,omitempty"`
	// PendingReason is Slurm's reason while the job is pending, when the site reports one.
	// +optional
	PendingReason string `json:"pendingReason,omitempty"`
	// Comment is the site job's comment, when the site reports it (node sharing, PRD-1609: a host
	// writes kaos-state=taken|done into its guest's comment). Nil: not reported, so a sharing
	// reader reads it from the job itself.
	// +optional
	Comment *string `json:"comment,omitempty"`
	// ObservedAt is when the controller read the site.
	ObservedAt metav1.Time `json:"observedAt"`
	// IntervalSeconds is the controller's poll interval; a reader treats an observation older than
	// three intervals as the controller being down.
	// +kubebuilder:validation:Minimum=1
	// +optional
	IntervalSeconds int32 `json:"intervalSeconds,omitempty"`
}

// SubmitStatus is the runner's word about the submits of one attempt. Sent is written before the request leaves: a site
// can take a submit whose answer is lost, and the job then runs with no id reported (PRD-HPC-1461 D-04).
type SubmitStatus struct {
	// Attempt this is about.
	// +kubebuilder:validation:Minimum=1
	Attempt int32 `json:"attempt"`
	Sent    bool  `json:"sent"`
}

// RunnerRef names the runner Job of the current attempt (written by the controller).
type RunnerRef struct {
	// JobName of the Kubernetes Job, in the HPCSite's namespace.
	JobName string `json:"jobName"`
	// Attempt the Job runs.
	Attempt int32 `json:"attempt"`
}

// AttemptRecord is one finished site job of an HPCArgoWorkflowJob, settled (written by the controller).
type AttemptRecord struct {
	Attempt   int32  `json:"attempt"`
	SiteJobID string `json:"siteJobID,omitempty"`
	// +optional
	ExitCode *int32 `json:"exitCode,omitempty"`
	// Outcome: Continued, Succeeded, Failed, Cancelled, Timeout, ...
	Outcome string `json:"outcome"`
	// Tier and SettledNodeMinutes: what the attempt spent.
	Tier               Tier  `json:"tier"`
	SettledNodeMinutes int64 `json:"settledNodeMinutes"`
	// WallMinutes is the time the attempt's step ran, from its start at the site to its end, rounded up (at least 1
	// for an attempt that started, 0 for one that never did). The cap on the step's total time counts these
	// (D-75), also for a guest on a shared node, whose SettledNodeMinutes is 0. It is not a billing figure.
	// +kubebuilder:validation:Minimum=0
	// +optional
	WallMinutes int64 `json:"wallMinutes,omitempty"`
	// NodeMinutesSaved is set for an attempt the idle watchdog ended (reason Idle): the step's
	// limit minus the time it ran, times the nodes. A guest on a shared node reports 0 (its host's
	// booking covers the node).
	// +optional
	NodeMinutesSaved *int64 `json:"nodeMinutesSaved,omitempty"`
	// EndTime decides the budget period the spend counts in.
	EndTime metav1.Time `json:"endTime"`
	// BookedAt, StartTime and StepEndTime say how long the attempt waited and ran (PRD 2649 AC-120): from its booking
	// to its start, and from its start to its step's end, as the site reported them. An implausible or unknown time is
	// absent. StepEndTime does not move when a host's Slurm job outlives its step; EndTime does.
	// +optional
	BookedAt *metav1.Time `json:"bookedAt,omitempty"`
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
	// +optional
	StepEndTime *metav1.Time `json:"stepEndTime,omitempty"`
	// HostJobOpen: this attempt was a host whose Slurm job still held the node for guests when its step
	// ended (D-26). Its settlement is provisional and its booking stays held until the runner reports the
	// job's own end; the attempt is then settled from the job's start to that end.
	// +optional
	HostJobOpen bool `json:"hostJobOpen,omitempty"`
	// QueueReplaced and QueueReplacedCount are copied from the attempt's run when it is settled: the
	// queued site jobs replaced during the attempt (the newest QueueReplacedKept, and the total). The
	// attempt's queue place was lost that many times (AC-35).
	// +kubebuilder:validation:MaxItems=5
	// +optional
	QueueReplaced []QueueReplacement `json:"queueReplaced,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	QueueReplacedCount int32 `json:"queueReplacedCount,omitempty"`
}

// PlacementSource says where a Placement's time limit came from.
// +kubebuilder:validation:Enum=declared;learned;timeout-retry;run-form
type PlacementSource string

const (
	// PlacementDeclared: the spec's wallTimeMinutes (too few samples, or the step is resumable).
	PlacementDeclared PlacementSource = "declared"
	// PlacementLearned: derived from earlier runs of the same step (D-67).
	PlacementLearned PlacementSource = "learned"
	// PlacementTimeoutRetry: the learned limit timed out; this is the one retry at the declared limit.
	PlacementTimeoutRetry PlacementSource = "timeout-retry"
	// PlacementRunForm: the person who started the run gave the step this time limit in the run form (D-84), bounded
	// by the class's and the site's maximum and the project's cap.
	PlacementRunForm PlacementSource = "run-form"
)

// TimeLimitRunForm is the value of spec.timeLimitSource for a limit the run form gave.
const TimeLimitRunForm = "run-form"

// LaneAuto is the value of spec.lane that leaves the lane to the controller (D-68).
const LaneAuto = "auto"

// Placement is the time limit the controller chose for the job's current attempt (PRD-HPC-1461
// D-67, F-41). The spec's wallTimeMinutes is the cap: the limit never exceeds it.
type Placement struct {
	// TimeLimitMinutes is the limit the booking and the site job use.
	// +kubebuilder:validation:Minimum=1
	TimeLimitMinutes int32 `json:"timeLimitMinutes"`
	// Source of the limit.
	Source PlacementSource `json:"source"`
	// Samples is how many earlier runs of the same step the decision looked at.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Samples int32 `json:"samples,omitempty"`
	// QOS is the lane (site QoS) the attempt was placed in (PRD-HPC-1461 D-68, F-42). Empty: the
	// class's own QoS. It follows the QoS the runner reports using, so a lane the site refused
	// shows the class default here.
	// +optional
	QOS string `json:"qos,omitempty"`
	// Reservation is the site reservation the attempt was placed in. Empty: none.
	// +optional
	Reservation string `json:"reservation,omitempty"`
	// RefusedQOS is the lane the site refused for this attempt (the runner then submitted on the
	// class default, which QOS shows). Kept so the follower and the console can say so after QOS
	// was rewritten. Empty: no refusal.
	// +optional
	RefusedQOS string `json:"refusedQOS,omitempty"`
	// LaneAsked is the lane the person chose in the run form (spec.lane), when it is not auto. Absent: the
	// controller chose (D-68). Set together with Lane and, when they differ, LaneReason (PRD-HPC-1461 D-84, F-59).
	// +optional
	LaneAsked string `json:"laneAsked,omitempty"`
	// Lane is the lane the attempt was placed in, by name (the class's own default QoS name when no lane was
	// used), set when a lane was asked for. It follows what the runner submitted with, as QOS does.
	// +optional
	Lane string `json:"lane,omitempty"`
	// LaneReason says why Lane is not LaneAsked: the lane was full, its reservation had ended, or the site refused
	// it, so the step ran under auto (D-84: "asked for dev, ran on default"). Empty when they are the same.
	// +optional
	LaneReason string `json:"laneReason,omitempty"`
	// Resumable is whether the step is treated as resumable, and whether that is verified (D-74). Absent for
	// a step with no earlier continuation evidence and no declaration.
	// +optional
	Resumable *ResumableStatus `json:"resumable,omitempty"`
	// Share is the attempt's place in a shared node (PRD-HPC-1461 D-26, D-70): a host that owns a node, or a
	// guest planned onto a host's node. Absent for a step that does not share (resumable, no scope, or the site
	// does not share) and on jobs admitted before the field existed (then each job is its own host).
	// +optional
	Share *SharePlan `json:"share,omitempty"`
}

// ShareRole is what a sharing step is in the controller's plan of a shared node.
// +kubebuilder:validation:Enum=host;guest
type ShareRole string

const (
	// ShareHost: the step's Slurm job starts on a node of its own and its slot manager takes guests.
	ShareHost ShareRole = "host"
	// ShareGuest: the step is submitted deferred (it never starts on a node of its own) and is taken onto a
	// host's node by that host's slot manager. The runner submits a host only once the plan says host.
	ShareGuest ShareRole = "guest"
)

// SharePlan is the controller's decision, made at admission and revised while a guest is not taken (D-70).
type SharePlan struct {
	// Role of the attempt.
	Role ShareRole `json:"role"`
	// Host is the HPCArgoWorkflowJob (namespace/name) a guest is planned onto. Empty for a host.
	// +optional
	Host string `json:"host,omitempty"`
	// JobLimitMinutes is the time limit of a host's Slurm job: its step's limit padded for guests (twice, capped by the
	// class's and the lane's maximum). A guest must end 6 minutes before the host's job does. Zero for a guest.
	// +kubebuilder:validation:Minimum=0
	// +optional
	JobLimitMinutes int32 `json:"jobLimitMinutes,omitempty"`
	// Since is when the role was decided; a guest's wait for its host is measured from the later of it and the
	// host's own.
	Since metav1.Time `json:"since"`
	// Replans is how often a guest that was not taken was planned again (host ended, did not start in time, no
	// longer fits, or did not take it). At the bound the guest becomes a host.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Replans int32 `json:"replans,omitempty"`
}

// ResumeInfo is what the next attempt resumes from.
type ResumeInfo struct {
	// CheckpointRef of the attempt that saved it.
	CheckpointRef string `json:"checkpointRef"`
	FromAttempt   int32  `json:"fromAttempt"`
	// ProgressValues and Digest of the checkpoint resumed from: the next attempt must get past them (D-75 3).
	// +optional
	ProgressValues []int64 `json:"progressValues,omitempty"`
	// +optional
	Digest string `json:"digest,omitempty"`
}

// ResumableStatus says whether the controller treats a step as resumable (D-74): discovered when its
// checkpoint folder persisted and verified when a continuation from it made progress.
type ResumableStatus struct {
	// Verified: an earlier continuation of the same step loaded its checkpoint and made progress.
	Verified bool `json:"verified"`
	// Since is when the latest evidence was recorded.
	// +optional
	Since *metav1.Time `json:"since,omitempty"`
	// Reason is the evidence in words: what verified the step, or why it is not (for example NoProgress).
	// +kubebuilder:validation:MaxLength=300
	// +optional
	Reason string `json:"reason,omitempty"`
}

// ResumeEvidence is the result of one continuation: the history the controller derives Verified from.
type ResumeEvidence struct {
	// Verified is true when the continuation got past its checkpoint, false when it did not (NoProgress).
	Verified bool `json:"verified"`
	// At is when the continuation ended.
	At metav1.Time `json:"at"`
	// Reason in words.
	// +kubebuilder:validation:MaxLength=300
	// +optional
	Reason string `json:"reason,omitempty"`
}

// HPCArgoWorkflowJobStatus: the controller owns phase, reason, message, booking and settlement; the submitter
// owns run. The two never write the same field.
type HPCArgoWorkflowJobStatus struct {
	// +optional
	Phase Phase `json:"phase,omitempty"`
	// +optional
	Reason string `json:"reason,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// Site is the HPCSite the job was first admitted to; it stays set across continuations, so every
	// attempt's spend counts on the same project ledger.
	// +optional
	Site *SiteRef `json:"site,omitempty"`
	// Booking held by the current attempt; cleared when the attempt ends.
	// +optional
	Booking *Booking `json:"booking,omitempty"`
	// SettledNodeMinutes is the job's actual spend over all its attempts, set once it ended.
	// +optional
	SettledNodeMinutes *int64 `json:"settledNodeMinutes,omitempty"`
	// Attempt is the current attempt (1 for the first site job; +1 per continuation, re-run or Retry).
	// +optional
	Attempt int32 `json:"attempt,omitempty"`
	// Continuations so far (exit 85 with a checkpoint), counted apart from failure retries.
	// +optional
	Continuations int32 `json:"continuations,omitempty"`
	// Placement is the time limit chosen for the current attempt, set when it is admitted. Absent
	// on jobs admitted before the field existed: the spec's wallTimeMinutes applies.
	// +optional
	Placement *Placement `json:"placement,omitempty"`
	// Reruns so far: how often a node failure or pre-emption made the step run again without new saved
	// progress, from the start (no checkpoint, tier 1, D-75) or from the checkpoint it had; at most MaxReruns.
	// +optional
	Reruns int32 `json:"reruns,omitempty"`
	// ResumeEvidence is what the latest continuation showed about the step's checkpoints (D-74).
	// +optional
	ResumeEvidence *ResumeEvidence `json:"resumeEvidence,omitempty"`
	// Resume is set for an attempt that continues from a checkpoint: the submitter passes it to the new site job.
	// +optional
	Resume *ResumeInfo `json:"resume,omitempty"`
	// Retry is what the controller knows about a person's Retry of the run (PRD 2649 F-80).
	// +optional
	Retry *RetryStatus `json:"retry,omitempty"`
	// Attempts are the finished, settled site jobs of this HPCArgoWorkflowJob.
	// +optional
	Attempts []AttemptRecord `json:"attempts,omitempty"`
	// Run is the submitter's report of the site job.
	// +optional
	Run *RunStatus `json:"run,omitempty"`
	// Result is the step's result (docs/step-contract.md, section 4) in wire form, as the job handed it back:
	// the runner writes it with its report of a step that ended well, after it checked it. Set only on a job
	// that Succeeded, and every job the runner reports as succeeded has one: a step that ended well without a
	// result fails. The follower hands it on as the step's kaos-result.
	// +kubebuilder:validation:MaxLength=8192
	// +optional
	Result string `json:"result,omitempty"`
	// PendingReason is the scheduler's pending reason while the site job is queued (runner's poll).
	// +optional
	PendingReason string `json:"pendingReason,omitempty"`
	// Submit says whether a submit was ever sent to the site for an attempt (written by the runner). Only sent=false
	// for the current attempt proves that no site job can exist; absent proves nothing.
	// +optional
	Submit *SubmitStatus `json:"submit,omitempty"`
	// SiteObservation is the controller's batched reading of the site job's state (D-36). Optional:
	// absent when the poller is off or has not read the job yet.
	// +optional
	SiteObservation *SiteObservation `json:"siteObservation,omitempty"`
	// Runner is the runner Job of the current attempt (serve mode).
	// +optional
	Runner *RunnerRef `json:"runner,omitempty"`
	// SiteMissingSince is when the controller first found the job's HPCSite (or its project label) gone while
	// the job holds a booking; cleared when it is back. After the grace period the job is cancelled.
	// +optional
	SiteMissingSince *metav1.Time `json:"siteMissingSince,omitempty"`
	// Sweep is set while the attempt is ending but the site has not yet confirmed that its job is over
	// (the runner Job failed or was deleted, or a cancel was requested): the booking is kept until it has.
	// +optional
	Sweep *SweepStatus `json:"sweep,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// RetryAnswer is the controller's answer to a follower that found its job already ended.
// +kubebuilder:validation:Enum=reopened;kept
type RetryAnswer string

const (
	// RetryReopened: the run was retried since the job ended, so the job was opened again as its next attempt.
	RetryReopened RetryAnswer = "reopened"
	// RetryKept: the run was not retried since the job ended (the pod was only replaced), so its end stands. The
	// step's own error is never repeated automatically (PRD kaos#1911 D-74).
	RetryKept RetryAnswer = "kept"
)

// RetryStatus tells a person's Retry from a replaced pod (PRD 2649 F-80). A Retry keeps the Workflow, its uid and the
// step's pod name, and sets the Workflow's status.startedAt again; a replaced pod leaves it as it was.
type RetryStatus struct {
	// WorkflowStartedAt is status.startedAt of the Workflow as last read while the job was not over. Absent on a job
	// that ended before the field existed.
	// +optional
	WorkflowStartedAt *metav1.Time `json:"workflowStartedAt,omitempty"`
	// FromAttempt is the first attempt after the latest Retry: the step's time limit counts from it. 0: never retried.
	// +kubebuilder:validation:Minimum=0
	// +optional
	FromAttempt int32 `json:"fromAttempt,omitempty"`
	// Request is the id of the request (RetryRequestID) answered last, Answer the answer to it.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Request string `json:"request,omitempty"`
	// +optional
	Answer RetryAnswer `json:"answer,omitempty"`
	// Message says in words what was answered: which attempt ended how, and what the next one starts from.
	// +optional
	Message string `json:"message,omitempty"`
}

// SweepStatus is the pending end of an attempt whose site job is not yet proven over (PRD-HPC-1461 AC-08).
type SweepStatus struct {
	// Phase, Reason and Message are what the job becomes once the site has confirmed the end.
	Phase   Phase  `json:"phase"`
	Reason  string `json:"reason"`
	Message string `json:"message,omitempty"`
	// Since is when the sweep began; the give-up time counts from it.
	Since metav1.Time `json:"since"`
	// Launches is how many cancel-only runner Jobs were started for it.
	// +optional
	Launches int32 `json:"launches,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Class",type=string,JSONPath=`.spec.class`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.reason`
// +kubebuilder:printcolumn:name="Attempt",type=integer,JSONPath=`.status.attempt`
// +kubebuilder:printcolumn:name="Site job",type=string,JSONPath=`.status.run.siteJobID`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// HPCArgoWorkflowJob is one Argo Workflow step run on an HPC site. The step creates it and supplies what the job
// needs from the platform and the run (image, command, step context, inputs, credentials); it cannot run on its
// own. The controller admits and books it against the project's share before anything is submitted
// (PRD-HPC-1461 F-01, F-26). The name HPCJob is kept for a future kind that runs without a workflow.
type HPCArgoWorkflowJob struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   HPCArgoWorkflowJobSpec   `json:"spec"`
	Status HPCArgoWorkflowJobStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// HPCArgoWorkflowJobList contains a list of HPCArgoWorkflowJob.
type HPCArgoWorkflowJobList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []HPCArgoWorkflowJob `json:"items"`
}

func init() {
	SchemeBuilder.Register(&HPCArgoWorkflowJob{}, &HPCArgoWorkflowJobList{})
}

// Terminal reports whether the phase is final.
func (p Phase) Terminal() bool {
	switch p {
	case PhaseRefused, PhaseSucceeded, PhaseFailed, PhaseCancelled:
		return true
	}
	return false
}

// EffectiveIdleTimeoutMinutes is the idle watchdog's window in minutes: the spec's value, 20 when
// absent (a job created before the field existed), 0 meaning the watchdog is off.
func (j *HPCArgoWorkflowJob) EffectiveIdleTimeoutMinutes() int32 {
	if j.Spec.IdleTimeoutMinutes == nil {
		return DefaultIdleTimeoutMinutes
	}
	return *j.Spec.IdleTimeoutMinutes
}

// EffectiveWallMinutes is the time limit of the job's current attempt: the controller's
// placement when it chose one, else the spec's wallTimeMinutes (the cap).
func (j *HPCArgoWorkflowJob) EffectiveWallMinutes() int32 {
	if p := j.Status.Placement; p != nil && p.TimeLimitMinutes > 0 {
		return p.TimeLimitMinutes
	}
	return j.Spec.WallTimeMinutes
}

// VerifiedResumable reports whether the controller has seen a continuation of the step load its saved state and
// get further (D-74): the only way a step counts as resumable.
func (j *HPCArgoWorkflowJob) VerifiedResumable() bool {
	p := j.Status.Placement
	return p != nil && p.Resumable != nil && p.Resumable.Verified
}

// AskedLane is the lane the person chose in the run form: empty when it is left to the controller (auto).
func (j *HPCArgoWorkflowJob) AskedLane() string {
	if l := j.Spec.Lane; l != "" && !strings.EqualFold(l, LaneAuto) {
		return l
	}
	return ""
}

// MayShareNode reports whether the job may share a node (PRD-1609) as far as the job alone decides: it opted in
// with a scope and no lane was chosen for it. A step with a chosen lane runs alone: it takes no guest and is no
// host, so its node is free the moment its site job ends (PRD 2649 F-83). The site's own switch is checked apart.
func (j *HPCArgoWorkflowJob) MayShareNode() bool {
	return j.Spec.Sharing != nil && j.AskedLane() == ""
}
