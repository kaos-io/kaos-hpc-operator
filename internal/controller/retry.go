package controller

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	hpcv1alpha1 "github.com/kaos-io/kaos-hpc-operator/api/v1alpha1"
	"github.com/kaos-io/kaos-hpc-operator/internal/ledger"
	"github.com/kaos-io/kaos-hpc-operator/internal/resume"
)

// Retry (PRD 2649 F-80). A person's Retry of a run keeps the Workflow and its uid, so the step's follower finds the
// job of the first attempt under the same name, already ended. The job is then opened again as its next attempt: a new
// site job (both the runner Job's and the site job's name end in the attempt), with the earlier attempts and their
// node-minutes kept in the same object. A pod Argo replaced finds the same ended job and must not start anything
// (PRD-HPC-1461 D-04, PRD kaos#1911 D-74). The Workflow's status.startedAt tells the two apart: only a Retry sets it
// again. The follower asks with an annotation, because only it knows that Argo runs this step again.

// exitCodeNotRestored is the job script's exit code of a continuation whose checkpoint copy could not be restored.
const exitCodeNotRestored = int32(234)

// noteWorkflowStart keeps the Workflow's start in status.retry while the job is not over, so that a later request can
// tell whether the run was retried since. A Retry that finds the job still running only re-attaches to it: the start is
// then noted again, and an error after that is not repeated.
func (r *HPCArgoWorkflowJobReconciler) noteWorkflowStart(ctx context.Context, job *hpcv1alpha1.HPCArgoWorkflowJob, started *metav1.Time) error {
	if started == nil || (job.Status.Retry != nil && started.Equal(job.Status.Retry.WorkflowStartedAt)) {
		return nil
	}
	orig := job.DeepCopy()
	if job.Status.Retry == nil {
		job.Status.Retry = &hpcv1alpha1.RetryStatus{}
	}
	job.Status.Retry.WorkflowStartedAt = started
	// Locked: a job that ended meanwhile must keep the start it ended under.
	return r.Status().Patch(ctx, job, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
}

// answerRetry answers a follower that found its job already ended: the job is opened again when the run was retried
// since, and keeps its end when it was not. done is false when there is nothing to answer, or not yet.
func (r *HPCArgoWorkflowJobReconciler) answerRetry(ctx context.Context, job *hpcv1alpha1.HPCArgoWorkflowJob) (res ctrl.Result, done bool, err error) {
	request := job.Annotations[hpcv1alpha1.RetryRequestedAnnotation]
	if request == "" || len(request) > retryRequestMax || !job.DeletionTimestamp.IsZero() ||
		(job.Status.Retry != nil && job.Status.Retry.Request == request) {
		return ctrl.Result{}, false, nil
	}
	wf, err := r.readWorkflow(ctx, job)
	if err != nil {
		return ctrl.Result{}, true, fmt.Errorf("reading the owning Workflow: %w", err)
	}
	if wf.found && wf.cancelCause == "" && wf.startedAt == nil {
		return ctrl.Result{RequeueAfter: CancelPoll}, true, nil // Argo has not written the start yet
	}
	if job.Status.Phase == hpcv1alpha1.PhaseSucceeded || wf.cancelCause != "" || !retriedSince(job, wf.startedAt) {
		orig := job.DeepCopy()
		if job.Status.Retry == nil {
			job.Status.Retry = &hpcv1alpha1.RetryStatus{WorkflowStartedAt: wf.startedAt}
		}
		job.Status.Retry.Request, job.Status.Retry.Answer = request, hpcv1alpha1.RetryKept
		job.Status.Retry.Message = "the run was not retried since the job ended, so its end stands"
		return ctrl.Result{}, true, r.Status().Patch(ctx, job, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
	}
	if ledger.OpenHost(job) {
		return ctrl.Result{}, false, nil // its site job still holds the node: that end is settled first (resettle.go)
	}
	return ctrl.Result{RequeueAfter: ContinueResync}, true, r.reopen(ctx, job, request, wf.startedAt)
}

// retryRequestMax is the longest request id the job's status can hold.
const retryRequestMax = 64

// retriedSince reports whether the run was retried since the job was last seen not over. A job without a noted start
// (it ended before the field existed) is judged by time: it had ended before the Workflow's present start.
func retriedSince(job *hpcv1alpha1.HPCArgoWorkflowJob, started *metav1.Time) bool {
	if started == nil {
		return false
	}
	if s := job.Status.Retry; s != nil && s.WorkflowStartedAt != nil {
		return !s.WorkflowStartedAt.Equal(started)
	}
	return jobEndedAt(job).Before(started.Time)
}

// reopen makes an ended job Pending again as its next attempt; the normal path judges, books and starts it.
func (r *HPCArgoWorkflowJobReconciler) reopen(ctx context.Context, job *hpcv1alpha1.HPCArgoWorkflowJob, request string, started *metav1.Time) error {
	if _, marked := job.Annotations[hpcv1alpha1.CancelRequestedAnnotation]; marked {
		// Before the phase: with the mark left on, a drained runner of the new attempt would cancel its site job.
		orig := job.DeepCopy()
		delete(job.Annotations, hpcv1alpha1.CancelRequestedAnnotation)
		if err := r.Patch(ctx, job, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
			return fmt.Errorf("clearing the cancel request: %w", err)
		}
	}
	orig := job.DeepCopy()
	st := &job.Status
	info, why := retryResume(job, r.now())
	how := "starting from the beginning: " + why
	if info != nil {
		how = "continuing from the checkpoint copy of attempt " + strconv.Itoa(int(info.FromAttempt)) +
			" (" + progressWords(info.ProgressValues, "no progress value") + ")"
	}
	var msg string
	if n := len(st.Attempts); n > 0 && st.Attempts[n-1].Attempt == max(st.Attempt, 1) {
		rec := st.Attempts[n-1]
		site := ""
		if rec.SiteJobID != "" {
			site = " (site job " + rec.SiteJobID + ")"
		}
		st.Attempt = rec.Attempt + 1
		msg = fmt.Sprintf("attempt %d%s %s; this is attempt %d, %s", rec.Attempt, site, strings.ToLower(string(st.Phase)), st.Attempt, how)
	} else {
		// The current attempt was never booked (refused, or cancelled while it waited): it has no runner Job and no
		// site job, so its number is still free, and a first attempt is judged like the first time.
		msg = fmt.Sprintf("attempt %d was %s before it started (%s); it is judged again, %s",
			max(st.Attempt, 1), strings.ToLower(string(st.Phase)), orNone(st.Reason), how)
	}
	st.Phase, st.Reason, st.Message = hpcv1alpha1.PhasePending, "", ""
	st.Sweep, st.SiteMissingSince, st.SettledNodeMinutes = nil, nil, nil
	// What the old attempt waited for must not hold the new one (siteDown reads the pending reason).
	st.PendingReason = ""
	meta.RemoveStatusCondition(&st.Conditions, hpcv1alpha1.ConditionSiteUnavailable)
	st.Reruns, st.Resume = 0, info
	st.Placement = nil // a one-time timeout retry kept its limit here: the new attempt gets a limit of its own
	st.Retry = &hpcv1alpha1.RetryStatus{WorkflowStartedAt: started, FromAttempt: max(st.Attempt, 1), Request: request,
		Answer: hpcv1alpha1.RetryReopened, Message: truncate(msg)}
	if err := r.Status().Patch(ctx, job, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("opening the job again: %w", err)
	}
	logf.FromContext(ctx).Info("the run was retried: the job is opened again", "attempt", st.Attempt, "resume", info != nil)
	if r.Recorder != nil {
		r.Recorder.Event(job, corev1.EventTypeNormal, "Retried", st.Retry.Message)
	}
	return nil
}

func orNone(s string) string {
	if s == "" {
		return "no reason given"
	}
	return s
}

// retryResume is the checkpoint the attempt after a Retry continues from: the newest copy the last attempt reported,
// else the one that attempt started from. nil: it starts from the beginning, and why says so in words.
func retryResume(job *hpcv1alpha1.HPCArgoWorkflowJob, now time.Time) (info *hpcv1alpha1.ResumeInfo, why string) {
	attempt := max(job.Status.Attempt, 1)
	run := job.Status.Run
	if run == nil || !current(run, attempt) {
		run = &hpcv1alpha1.RunStatus{}
	}
	exited := func(code int32) bool { return run.ExitCode != nil && *run.ExitCode == code }
	info = job.Status.Resume.DeepCopy()
	if ref := run.CheckpointRef; ref != "" && (info == nil || info.CheckpointRef != ref) {
		mark := resume.MarkOf(run.Checkpoint)
		info = &hpcv1alpha1.ResumeInfo{CheckpointRef: ref, FromAttempt: attempt, ProgressValues: mark.Values, Digest: mark.Digest}
	}
	switch {
	case job.Annotations[hpcv1alpha1.ItemAnnotation] != "":
		return nil, "the items of a sweep share one checkpoint folder"
	case exited(exitCodeNotRestored):
		return nil, "the last attempt's checkpoint copy could not be restored"
	case info == nil:
		return nil, "no checkpoint copy was saved"
	case run.SiteJobID != "" && run.CheckpointRef == "" &&
		(exited(hpcv1alpha1.ExitCodeResultNotHandedBack) || exited(hpcv1alpha1.ExitCodeInvalidResult)):
		// The step ended well, so its job deleted the copies; only then was the result turned down.
		return nil, "the step had ended well, so its checkpoint copies were deleted"
	case now.Sub(attemptEndedAt(job, info.FromAttempt)) > resume.ExpiryDays*24*time.Hour:
		return nil, "its checkpoint copy is older than " + strconv.Itoa(resume.ExpiryDays) + " days"
	}
	return info, ""
}

// attemptEndedAt is when an attempt ended; the job's last end for one with no record.
func attemptEndedAt(job *hpcv1alpha1.HPCArgoWorkflowJob, attempt int32) time.Time {
	for _, a := range job.Status.Attempts {
		if a.Attempt == attempt {
			return a.EndTime.Time
		}
	}
	return jobEndedAt(job)
}
