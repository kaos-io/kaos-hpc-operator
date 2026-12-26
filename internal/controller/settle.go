package controller

import (
	"math"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	hpcv1alpha1 "github.com/kaos-io/kaos-hpc-operator/api/v1alpha1"
)

var (
	// earliestSiteTime is the oldest time a site report can plausibly carry; anything before it
	// (the Unix epoch from an unset field, for one) is unknown, not a start.
	earliestSiteTime = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	// futureSlack tolerates clock skew between the site and this controller.
	futureSlack = time.Hour
)

// settlement is what one attempt spent, from the times the site reported.
type settlement struct {
	Minutes int64
	// Wall is the time the attempt ran, in minutes rounded up: at least 1 for an attempt that started, also for
	// a guest. The cap on the step's total time counts it (D-75); it is not billed.
	Wall int64
	// End is the attempt's end: the site's when valid, else the controller's own observation time.
	End metav1.Time
	// Discarded names each reported time that was rejected, for a Warning event.
	Discarded []string
}

// validSiteTime reports whether a reported time is usable: set, not before 2000, not after now+1h.
// Slurm's NO_VAL (0xFFFFFFFE seconds, year 2106) for a never-started job fails the last test.
func validSiteTime(t *metav1.Time, now time.Time) bool {
	//nolint:staticcheck // t.Time is explicit: metav1.Time has its own Before(*Time)
	return t != nil && !t.IsZero() && !t.Time.Before(earliestSiteTime) && !t.Time.After(now.Add(futureSlack))
}

// endOf is the end of a run: the site's, else when the site last took a cancel of its job (no one could ask it for the
// end then), else nil.
func endOf(run *hpcv1alpha1.RunStatus) *metav1.Time {
	if run.EndTime != nil {
		return run.EndTime
	}
	return run.CancelAcceptedAt
}

// settle computes the node-minutes an attempt spent. The result is never negative and never
// absurd: an unknown start means the job never ran on its own (0); an unknown end settles up to
// now, which is conservative and never zero for a job that ran. A guest is covered by its host (D-26): it
// settles 0 node-minutes, and only its Wall says how long it ran.
func settle(nodes int32, run *hpcv1alpha1.RunStatus, now time.Time) settlement {
	s := settlement{End: metav1.NewTime(now)}
	startOK := validSiteTime(run.StartTime, now)
	if run.StartTime != nil && !startOK {
		s.Discarded = append(s.Discarded, "startTime "+run.StartTime.UTC().Format(time.RFC3339))
	}
	runEnd := endOf(run)
	endOK := validSiteTime(runEnd, now)
	if runEnd != nil && !endOK {
		s.Discarded = append(s.Discarded, "endTime "+runEnd.UTC().Format(time.RFC3339))
	}
	if startOK && endOK && runEnd.Time.Before(run.StartTime.Time) {
		s.Discarded = append(s.Discarded, "endTime "+runEnd.UTC().Format(time.RFC3339)+" (before startTime)")
		endOK = false
	}
	if endOK {
		s.End = *runEnd
	}
	if !startOK {
		return s
	}
	end := now
	if endOK {
		end = runEnd.Time
	}
	ran := max(int64(math.Ceil(end.Sub(run.StartTime.Time).Minutes())), 0)
	s.Wall = max(ran, 1)
	if run.HostSiteJobID != "" {
		return s
	}
	s.Minutes = int64(max(nodes, 1)) * ran
	return s
}

// ranStates are the site states of a job that provably used its node, whatever start the site
// record kept. The value says whether an exit code must also be reported: a job that is RUNNING or
// hit its time limit ran by definition; COMPLETED/FAILED/OOM without an exit code may be a record
// of a job that never started.
var ranStates = map[string]bool{"RUNNING": false, "TIMEOUT": false, "COMPLETED": true, "FAILED": true, "OUT_OF_MEMORY": true}

// settleAttempt settles the job's current attempt. It is settle(), plus one rule for a job that
// provably ran but whose report carries no usable start (live 2026-11-08, site job 5435560: a failed
// host settled 0 for 11 minutes of a GPU node): the start is then the booking's time, the earliest
// the job could have begun, and the result never exceeds what was booked. That is conservative: it
// may include queue wait, never zero for a job that ran. A job that never ran (CANCELLED while
// queued, no site job, no exit code) and a guest still settle 0.
func settleAttempt(job *hpcv1alpha1.HPCArgoWorkflowJob, now time.Time) settlement {
	run := job.Status.Run
	needsExit, ran := ranStates[run.State]
	if run.HostSiteJobID != "" || run.SiteJobID == "" || validSiteTime(run.StartTime, now) || job.Status.Booking == nil ||
		!ran || (needsExit && run.ExitCode == nil) {
		return settle(job.Spec.Nodes, run, now)
	}
	at := job.Status.Booking.At
	filled := *run
	filled.StartTime = &at
	st := settle(job.Spec.Nodes, &filled, now)
	st.Minutes = min(st.Minutes, job.Status.Booking.NodeMinutes)
	return st
}

// setTimes notes in an attempt's record when it was booked, and when its job started and its step ended as the site
// reported them (PRD 2649 AC-120).
func setTimes(rec *hpcv1alpha1.AttemptRecord, booking *hpcv1alpha1.Booking, run *hpcv1alpha1.RunStatus, now time.Time) {
	if booking != nil {
		rec.BookedAt = booking.At.DeepCopy()
	}
	if run == nil || !current(run, rec.Attempt) {
		return
	}
	if validSiteTime(run.StartTime, now) {
		rec.StartTime = run.StartTime.DeepCopy()
	}
	if end := endOf(run); validSiteTime(end, now) && (rec.StartTime == nil || !end.Time.Before(rec.StartTime.Time)) {
		rec.StepEndTime = end.DeepCopy()
	}
}
