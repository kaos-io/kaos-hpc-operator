package controller

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	hpcv1alpha1 "github.com/kaos-io/kaos-hpc-operator/api/v1alpha1"
)

// PRD 2649 F-80, AC-114: what the attempt after a Retry starts from.
func TestRetryResume(t *testing.T) {
	now := time.Date(2026, 12, 26, 17, 20, 0, 0, time.UTC)
	const copyA, copyB = "scratch://kaos-ckpt/w/s/000001.tar#aa", "scratch://kaos-ckpt/w/s/000002.tar#bb"
	job := func(ended time.Duration, exit int32, ref string, mod func(*hpcv1alpha1.HPCArgoWorkflowJob)) *hpcv1alpha1.HPCArgoWorkflowJob {
		at := metav1.NewTime(now.Add(-ended))
		j := &hpcv1alpha1.HPCArgoWorkflowJob{}
		j.Status = hpcv1alpha1.HPCArgoWorkflowJobStatus{Phase: hpcv1alpha1.PhaseFailed, Attempt: 2,
			Run:      &hpcv1alpha1.RunStatus{Attempt: 2, SiteJobID: "7", State: "FAILED", ExitCode: ptr.To(exit), CheckpointRef: ref, Terminal: true},
			Attempts: []hpcv1alpha1.AttemptRecord{{Attempt: 1, EndTime: at}, {Attempt: 2, EndTime: at}}}
		if mod != nil {
			mod(j)
		}
		return j
	}
	from1 := func(j *hpcv1alpha1.HPCArgoWorkflowJob) {
		j.Status.Resume = &hpcv1alpha1.ResumeInfo{CheckpointRef: copyA, FromAttempt: 1}
	}
	cases := []struct {
		name string
		job  *hpcv1alpha1.HPCArgoWorkflowJob
		want string // the reference, "" = from the beginning
		from int32
		why  string
	}{
		{"should_continue_from_the_newest_copy", job(time.Hour, 1, copyB, from1), copyB, 2, ""},
		{"should_continue_from_the_copy_the_attempt_started_from", job(time.Hour, 1, "", from1), copyA, 1, ""},
		{"should_keep_the_origin_of_a_copy_reported_again", job(time.Hour, 1, copyA, from1), copyA, 1, ""},
		{"should_use_the_start_copy_when_the_report_is_of_an_earlier_attempt", job(time.Hour, 1, copyB, func(j *hpcv1alpha1.HPCArgoWorkflowJob) {
			from1(j)
			j.Status.Run.Attempt = 1
		}), copyA, 1, ""},
		{"should_start_anew_without_a_copy", job(time.Hour, 1, "", nil), "", 0, "no checkpoint copy was saved"},
		{"should_start_anew_when_the_copy_is_older_than_7_days", job(8*24*time.Hour, 1, copyB, nil), "", 0, "older than 7 days"},
		{"should_start_anew_when_the_start_copy_is_old_though_the_last_attempt_is_not", job(time.Hour, 1, "", func(j *hpcv1alpha1.HPCArgoWorkflowJob) {
			from1(j)
			j.Status.Attempts[0].EndTime = metav1.NewTime(now.Add(-8 * 24 * time.Hour))
		}), "", 0, "older than 7 days"},
		{"should_start_anew_when_the_last_attempt_could_not_restore_it", job(time.Hour, 234, "", from1), "", 0, "could not be restored"},
		{"should_start_anew_for_a_sweep_item", job(time.Hour, 1, copyB, func(j *hpcv1alpha1.HPCArgoWorkflowJob) {
			j.Annotations = map[string]string{hpcv1alpha1.ItemAnnotation: "3"}
		}), "", 0, "sweep"},
		// A site job that ended well deletes the step's copies; the runner then turned the result down.
		{"should_start_anew_when_a_step_that_ended_well_deleted_the_copies", job(time.Hour, 244, "", from1), "", 0, "deleted"},
		{"should_continue_when_the_job_was_turned_down_before_it_was_submitted", job(time.Hour, 243, "", func(j *hpcv1alpha1.HPCArgoWorkflowJob) {
			from1(j)
			j.Status.Run.SiteJobID = ""
		}), copyA, 1, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			info, why := retryResume(c.job, now)
			if c.want == "" {
				if info != nil || !strings.Contains(why, c.why) {
					t.Fatalf("got %+v, %q; want from the beginning: %q", info, why, c.why)
				}
				return
			}
			if info == nil || info.CheckpointRef != c.want || info.FromAttempt != c.from {
				t.Fatalf("got %+v, want %s from attempt %d", info, c.want, c.from)
			}
		})
	}
}

// A Retry gives a fresh limit: only the attempts after it count against the step's cap.
func TestUsedMinutesCountsFromTheRetry(t *testing.T) {
	j := &hpcv1alpha1.HPCArgoWorkflowJob{Spec: hpcv1alpha1.HPCArgoWorkflowJobSpec{WallTimeMinutes: 60}}
	j.Status.Attempts = []hpcv1alpha1.AttemptRecord{{Attempt: 1, WallMinutes: 60}, {Attempt: 2, WallMinutes: 20}, {Attempt: 3, WallMinutes: 5}}
	if usedMinutes(j) != 85 || !capSpent(j) {
		t.Fatalf("without a Retry all jobs count: %d", usedMinutes(j))
	}
	j.Status.Retry = &hpcv1alpha1.RetryStatus{FromAttempt: 2}
	if usedMinutes(j) != 25 || capSpent(j) || jobsRun(j) != "2 jobs" {
		t.Fatalf("after a Retry only its attempts count: %d, %s", usedMinutes(j), jobsRun(j))
	}
}

// The last job of a step that continued from a checkpoint is not the step's run time, also after a Retry.
func TestSamplesOfLeavesOutAJobThatContinuedAfterARetry(t *testing.T) {
	now := time.Date(2026, 12, 26, 17, 20, 0, 0, time.UTC)
	start, end := metav1.NewTime(now.Add(-time.Hour)), metav1.NewTime(now.Add(-50*time.Minute))
	o := &hpcv1alpha1.HPCArgoWorkflowJob{}
	o.Status = hpcv1alpha1.HPCArgoWorkflowJobStatus{Phase: hpcv1alpha1.PhaseSucceeded, Attempt: 2,
		Run: &hpcv1alpha1.RunStatus{Attempt: 2, StartTime: &start, EndTime: &end}}
	if n := len(samplesOf([]*hpcv1alpha1.HPCArgoWorkflowJob{o}, now)); n != 1 {
		t.Fatalf("a Retry from the beginning is a sample, got %d", n)
	}
	o.Status.Resume = &hpcv1alpha1.ResumeInfo{CheckpointRef: "a", FromAttempt: 1}
	if n := len(samplesOf([]*hpcv1alpha1.HPCArgoWorkflowJob{o}, now)); n != 0 {
		t.Fatalf("a job that continued is no sample, got %d", n)
	}
}
