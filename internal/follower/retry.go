package follower

import (
	"context"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	hpcv1alpha1 "github.com/kaos-io/kaos-hpc-operator/api/v1alpha1"
	"github.com/kaos-io/kaos-hpc-operator/internal/ledger"
)

// A person's Retry of the run keeps the Workflow, so this pod finds the job of the earlier attempt, already ended
// (PRD 2649 F-80). A pod Argo replaced finds the same. The follower cannot tell the two apart; the controller can, from
// the Workflow. So it asks, and only about a job that had ended: a job that runs is followed, never repeated.

// mayAsk reports whether the end of the job may be older than this run of the step: it had ended when this pod
// re-attached, or it ended through a cancel that had begun for the earlier run.
func (f *follower) mayAsk(job *hpcv1alpha1.HPCArgoWorkflowJob, endedAtAttach bool) bool {
	return f.reattached && !f.asked && job.Status.Phase != hpcv1alpha1.PhaseSucceeded &&
		(endedAtAttach || job.Annotations[hpcv1alpha1.CancelRequestedAnnotation] != "")
}

// reopened asks the controller whether the step is to run again and waits for the answer. false: the job's end stands,
// also when the question could not be asked or nobody answered, which is then said in one line.
func (f *follower) reopened(ctx context.Context, job *hpcv1alpha1.HPCArgoWorkflowJob) bool {
	f.asked = true
	f.say("the job had already ended %s (%s); asking whether this is a Retry", job.Status.Phase, orDash(job.Status.Reason))
	limit := f.o.AnswerWait
	if limit <= 0 {
		limit = DefaultAnswerWait
	}
	every := f.o.AskEvery
	if every <= 0 {
		every = DefaultAskEvery
	}
	// An id of this process, not the pod's name: a Retry starts a pod of the same name.
	id := string(uuid.NewUUID())
	deadline, next, holds := time.Now().Add(limit), time.Time{}, false
	for count := 1; ctx.Err() == nil; {
		// The count shows the controller that this pod still waits: it opens the job for nobody else.
		if !time.Now().Before(next) {
			asked := job.DeepCopy()
			if asked.Annotations == nil {
				asked.Annotations = map[string]string{}
			}
			asked.Annotations[hpcv1alpha1.RetryRequestedAnnotation] = id + "/" + strconv.Itoa(count)
			err := f.c.Patch(ctx, asked, client.MergeFrom(job))
			if permanent(err) || apierrors.IsNotFound(err) {
				f.say("this step was not run again: the platform refused the question whether this is a Retry: %v", err)
				return false
			}
			if err == nil {
				*job = *asked
				count, next = count+1, time.Now().Add(every)
			}
		}
		if f.opened(job, id) {
			return true
		}
		if rs := job.Status.Retry; rs != nil && rs.Request == id {
			f.sayNotRun(rs.Message, strings.HasSuffix(rs.Message, hpcv1alpha1.PressRetryAgain))
			return false
		}
		if ledger.OpenHost(job) {
			// The site still charges the first site job's node; its end is settled before the job is opened again.
			if deadline = time.Now().Add(limit); !holds {
				holds = true
				f.say("the earlier site job still holds its node; waiting for its end")
			}
		}
		if time.Now().After(deadline) {
			if f.withdraw(job, id) {
				return true
			}
			// Without an answer this pod can not know whether a person pressed Retry or the pod was only replaced.
			f.sayNotRun("this step was not run again: the platform did not answer in time. "+
				"If you pressed Retry, press Retry again.", true)
			return false
		}
		if wait := time.Until(next); wait > 0 {
			f.waitAtMost(ctx, job.ResourceVersion, min(wait, time.Until(deadline)))
		} else {
			f.sleep(ctx, f.o.Poll) // the request could not be written: try again
		}
		// Into a new object: a read into the old one keeps the fields the job no longer has (a released booking).
		var now hpcv1alpha1.HPCArgoWorkflowJob
		switch err := f.c.Get(ctx, f.key, &now); {
		case err == nil:
			*job = now
		case apierrors.IsNotFound(err):
			return false
		default:
			f.sleep(ctx, f.o.Poll)
		}
	}
	return f.withdraw(job, id)
}

// sayNotRun prints why the step was not run again. onStep: a new Retry can help, so the step's message names it too,
// after the job's own end.
func (f *follower) sayNotRun(why string, onStep bool) {
	if why == "" {
		return
	}
	f.say("%s", why)
	if onStep {
		f.notRun = why
	}
}

// opened reports, and says, that the job was opened again: for this pod's request (it may have ended once more since),
// or for the request of a pod that was lost just then, in which case it runs again and is followed all the same.
func (f *follower) opened(job *hpcv1alpha1.HPCArgoWorkflowJob, id string) bool {
	rs := job.Status.Retry
	mine := rs != nil && rs.Request == id && rs.Answer == hpcv1alpha1.RetryReopened
	if !mine && job.Status.Phase.Terminal() {
		return false
	}
	if rs != nil && rs.Message != "" {
		f.say("%s", rs.Message)
	}
	return true
}

// withdraw takes this pod's request back before it stops waiting, so that no job is opened that nobody follows. true:
// the controller had already opened the job. Best effort: a request that stays is not renewed, which the controller
// takes for the same thing (askerWaits).
func (f *follower) withdraw(job *hpcv1alpha1.HPCArgoWorkflowJob, id string) bool {
	ctx, stop := context.WithTimeout(context.Background(), withdrawWait) // the pod's own context may have ended
	defer stop()
	for ctx.Err() == nil {
		var now hpcv1alpha1.HPCArgoWorkflowJob
		err := f.c.Get(ctx, f.key, &now)
		if err == nil {
			if *job = now; f.opened(job, id) {
				return true
			}
			if hpcv1alpha1.RetryRequestID(now.Annotations[hpcv1alpha1.RetryRequestedAnnotation]) != id {
				return false
			}
			held := now.DeepCopy()
			delete(now.Annotations, hpcv1alpha1.RetryRequestedAnnotation)
			// Locked: when the controller opens the job at the same moment, one of the two writes fails.
			err = f.c.Patch(ctx, &now, client.MergeFromWithOptions(held, client.MergeFromWithOptimisticLock{}))
		}
		if err == nil || permanent(err) || apierrors.IsNotFound(err) {
			return false
		}
		f.sleep(ctx, withdrawRetry)
	}
	return false
}

const (
	withdrawWait  = 5 * time.Second
	withdrawRetry = 200 * time.Millisecond
)

// dropOldReport removes from this pod's copy the report of an earlier attempt's site job: until the present attempt
// has reported, its site job, state and staging would be shown as this one's.
func dropOldReport(job *hpcv1alpha1.HPCArgoWorkflowJob) {
	if run := job.Status.Run; run != nil && max(run.Attempt, 1) < job.Status.Attempt {
		job.Status.Run = nil
	}
}
