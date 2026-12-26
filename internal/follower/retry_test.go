package follower

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	hpcv1alpha1 "github.com/kaos-io/kaos-hpc-operator/api/v1alpha1"
)

// failedOnce is the step's job after its first site job failed by itself.
func failedOnce(cfg Config) *hpcv1alpha1.HPCArgoWorkflowJob {
	j := cfg.Job()
	start := metav1.NewTime(time.Now().Add(-7 * time.Minute))
	j.Status = hpcv1alpha1.HPCArgoWorkflowJobStatus{Phase: hpcv1alpha1.PhaseFailed, Reason: "SiteFAILED",
		Message: "attempt 1 settled 7 node-minutes", Attempt: 1,
		Run: &hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5625849", State: "FAILED", ExitCode: ptr.To(int32(1)),
			StartTime: &start, Terminal: true},
		Attempts: []hpcv1alpha1.AttemptRecord{{Attempt: 1, SiteJobID: "5625849", SettledNodeMinutes: 7}}}
	return j
}

// answer plays the controller: it waits for the follower's request and writes the answer, then further states.
func (h *harness) answer(cfg Config, answer hpcv1alpha1.RetryAnswer, then ...func(*hpcv1alpha1.HPCArgoWorkflowJobStatus)) {
	key := client.ObjectKey{Namespace: cfg.Namespace, Name: JobName(cfg.WorkflowUID, cfg.NodeKey)}
	var job hpcv1alpha1.HPCArgoWorkflowJob
	for deadline := time.Now().Add(2 * time.Second); job.Annotations[hpcv1alpha1.RetryRequestedAnnotation] == ""; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			h.t.Error("the follower never asked")
			return
		}
		_ = h.c.Get(context.Background(), key, &job)
	}
	job.Status.Retry = &hpcv1alpha1.RetryStatus{Request: hpcv1alpha1.RetryRequestID(job.Annotations[hpcv1alpha1.RetryRequestedAnnotation]), Answer: answer,
		FromAttempt: 2, Message: "attempt 1 (site job 5625849) failed; this is attempt 2, continuing from the checkpoint copy of attempt 1 (progress 40)"}
	if answer == hpcv1alpha1.RetryKept {
		job.Status.Retry.Message = h.kept
	}
	if answer == hpcv1alpha1.RetryReopened {
		job.Status.Phase, job.Status.Reason, job.Status.Message, job.Status.Attempt = hpcv1alpha1.PhasePending, "", "", 2
	}
	for _, mod := range append([]func(*hpcv1alpha1.HPCArgoWorkflowJobStatus){func(*hpcv1alpha1.HPCArgoWorkflowJobStatus) {}}, then...) {
		mod(&job.Status)
		if err := h.c.Status().Update(context.Background(), &job); err != nil {
			h.t.Error(err)
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
}

func TestShouldRunTheStepAgainAsAttempt2WhenThePersonPressedRetry_AC113(t *testing.T) {
	cfg := testConfig()
	h := newHarness(t, interceptor.Funcs{}, failedOnce(cfg))
	go h.answer(cfg, hpcv1alpha1.RetryReopened,
		func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
			st.Phase, st.Reason = hpcv1alpha1.PhaseAdmitted, "Admitted"
			st.Placement = &hpcv1alpha1.Placement{TimeLimitMinutes: 15, Source: hpcv1alpha1.PlacementRunForm}
		},
		func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
			st.Phase, st.Reason = hpcv1alpha1.PhaseRunning, "Submitted"
			st.Run = &hpcv1alpha1.RunStatus{Attempt: 2, SiteJobID: "5625900", State: "RUNNING"}
		},
		func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
			st.Phase, st.Reason, st.Result = hpcv1alpha1.PhaseSucceeded, "Completed", testResult
		})
	if code := h.run(context.Background(), cfg); code != ExitSucceeded {
		t.Fatalf("exit %d:\n%s", code, h.out)
	}
	out := h.out.String()
	for _, want := range []string{"attempt 1 (site job 5625849) failed; this is attempt 2, continuing from the checkpoint copy",
		"site job id: 5625900", "the job succeeded"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	for _, not := range []string{"site job id: 5625849", "attempt 1 settled", "site job id: \n"} {
		if strings.Contains(out, not) {
			t.Errorf("the log of attempt 2 must not show attempt 1's %q:\n%s", not, out)
		}
	}
	before, _, _ := strings.Cut(out, "site job id: 5625900")
	if strings.Contains(before, "HPC: running") {
		t.Errorf("attempt 2 is shown as running before its site job runs:\n%s", out)
	}
	if got := read(t, h.opts.SlurmIDPath); got != "5625900" {
		t.Errorf("slurm-job-id = %q", got)
	}
	if h.creats.Load() != 1 {
		t.Errorf("%d creates, want the one that found the job", h.creats.Load())
	}
}

func TestShouldReportTheOldFailureWhenTheRunWasNotRetried(t *testing.T) {
	cfg := testConfig()
	h := newHarness(t, interceptor.Funcs{}, failedOnce(cfg))
	go h.answer(cfg, hpcv1alpha1.RetryKept)
	if code := h.run(context.Background(), cfg); code != ExitFailed {
		t.Fatalf("exit %d:\n%s", code, h.out)
	}
	if got := read(t, h.opts.TerminationPath); !strings.Contains(got, "the job ended Failed (SiteFAILED)") {
		t.Errorf("the step's message is the job's own end, got %q", got)
	}
}

// The step's message on the run page is the follower's last line; the reason stands there too when a new Retry helps.
func TestShouldSayWhyTheStepWasNotRunAgain(t *testing.T) {
	for _, c := range []struct {
		name, reason string
		onStep       bool
	}{
		{"should_say_to_press_retry_again_when_that_helps", "this step was not run again: the platform lost contact with it while it asked. Press Retry again.", true},
		{"should_only_log_it_when_the_pod_was_replaced", "this step was not run again: nobody pressed Retry since it ended", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := testConfig()
			h := newHarness(t, interceptor.Funcs{}, failedOnce(cfg))
			h.kept = c.reason
			go h.answer(cfg, hpcv1alpha1.RetryKept)
			if code := h.run(context.Background(), cfg); code != ExitFailed {
				t.Fatalf("exit %d", code)
			}
			if out := h.out.String(); strings.Count(out, c.reason) != 1 {
				t.Errorf("want one line %q:\n%s", c.reason, out)
			}
			got := read(t, h.opts.TerminationPath)
			if !strings.HasPrefix(got, "the job ended Failed (SiteFAILED)") || strings.Contains(got, c.reason) != c.onStep {
				t.Errorf("the step's message is %q", got)
			}
			if !c.onStep && strings.Contains(h.out.String(), "Press Retry") {
				t.Errorf("nobody pressed Retry:\n%s", h.out)
			}
		})
	}
}

func TestShouldAskOnceAndReportTheEndOfAttempt2(t *testing.T) {
	cfg := testConfig()
	h := newHarness(t, interceptor.Funcs{}, failedOnce(cfg))
	go h.answer(cfg, hpcv1alpha1.RetryReopened, func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
		st.Phase, st.Reason, st.Message = hpcv1alpha1.PhaseFailed, "SiteFAILED", "attempt 2 settled 1 node-minutes"
	})
	if code := h.run(context.Background(), cfg); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if out := h.out.String(); !strings.Contains(out, "attempt 2 settled") || strings.Count(out, "asking whether") != 1 {
		t.Errorf("output:\n%s", out)
	}
}

// D-04, D-74: a pod that re-attached to a job that still ran asks nothing when that job then fails by itself.
func TestShouldNotAskWhenTheJobStillRanAtReattach_AC115(t *testing.T) {
	cfg := testConfig()
	job := failedOnce(cfg)
	ended := job.Status
	job.Status = hpcv1alpha1.HPCArgoWorkflowJobStatus{Phase: hpcv1alpha1.PhaseRunning, Attempt: 1, Run: &hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5625849", State: "RUNNING"}}
	h := newHarness(t, interceptor.Funcs{}, job)
	go func() { time.Sleep(50 * time.Millisecond); h.setStatus(cfg, ended) }()
	if code := h.run(context.Background(), cfg); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if out := h.out.String(); strings.Contains(out, "asking whether") || !strings.Contains(out, "site job id: 5625849") {
		t.Errorf("output:\n%s", out)
	}
}

func TestShouldAskAfterACancelThatWasStillRunningAtReattach(t *testing.T) {
	cfg := testConfig()
	job := failedOnce(cfg)
	job.Annotations = map[string]string{hpcv1alpha1.CancelRequestedAnnotation: "2026-12-26T17:00:00Z"}
	job.Status.Phase = hpcv1alpha1.PhaseRunning
	h := newHarness(t, interceptor.Funcs{}, job)
	go func() {
		time.Sleep(30 * time.Millisecond)
		h.setStatus(cfg, hpcv1alpha1.HPCArgoWorkflowJobStatus{Phase: hpcv1alpha1.PhaseCancelled, Reason: "Cancelled", Attempt: 1})
		h.answer(cfg, hpcv1alpha1.RetryReopened, func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
			st.Phase, st.Result = hpcv1alpha1.PhaseSucceeded, testResult
		})
	}()
	if code := h.run(context.Background(), cfg); code != ExitSucceeded {
		t.Fatalf("exit %d:\n%s", code, h.out)
	}
}

func TestShouldEndAsBeforeWhenItMayNotAskOrNobodyAnswers(t *testing.T) {
	forbidden := apierrors.NewForbidden(schema.GroupResource{Group: "hpc.kaos.io", Resource: "hpcargoworkflowjobs"}, "j", nil)
	cases := []struct {
		name  string
		funcs interceptor.Funcs
		want  string
	}{
		{"should_say_so_when_the_annotation_is_forbidden", interceptor.Funcs{Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return forbidden
		}}, "this step was not run again: the platform refused the question"},
		{"should_say_so_when_no_answer_comes", interceptor.Funcs{}, "this step was not run again: the platform did not answer in time. If you pressed Retry, press Retry again."},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := testConfig()
			h := newHarness(t, c.funcs, failedOnce(cfg))
			h.opts.AnswerWait = 60 * time.Millisecond
			if code := h.run(context.Background(), cfg); code != ExitFailed {
				t.Fatalf("exit %d", code)
			}
			if out := h.out.String(); !strings.Contains(out, c.want) {
				t.Errorf("output lacks %q:\n%s", c.want, out)
			}
			if got := read(t, h.opts.TerminationPath); !strings.Contains(got, "the job ended Failed (SiteFAILED)") {
				t.Errorf("termination message %q", got)
			}
			if v := h.request(cfg); v != "" {
				t.Errorf("the request %q is left behind: it would start a job nobody follows", v)
			}
		})
	}
}

func TestShouldTryAgainWhenTheRequestMeetsAnAPIBlip(t *testing.T) {
	cfg := testConfig()
	var patches atomic.Int32
	h := newHarness(t, interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, o client.Object, p client.Patch, opts ...client.PatchOption) error {
		if patches.Add(1) <= 2 {
			return apierrors.NewServiceUnavailable("etcd leader change")
		}
		return c.Patch(ctx, o, p, opts...)
	}}, failedOnce(cfg))
	go h.answer(cfg, hpcv1alpha1.RetryKept)
	if code := h.run(context.Background(), cfg); code != ExitFailed || patches.Load() != 3 {
		t.Fatalf("exit %d after %d patches:\n%s", code, patches.Load(), h.out)
	}
}

// The wait is longer only while the first site job still holds its node (its end is settled first).
func TestShouldWaitLongerWhileTheFirstSiteJobStillHoldsItsNode(t *testing.T) {
	cfg := testConfig()
	job := failedOnce(cfg)
	job.Status.Booking = &hpcv1alpha1.Booking{Site: "meluxina"}
	job.Status.Attempts[0].HostJobOpen = true
	h := newHarness(t, interceptor.Funcs{}, job)
	h.opts.AnswerWait = 50 * time.Millisecond
	go func() {
		time.Sleep(250 * time.Millisecond)
		h.answer(cfg, hpcv1alpha1.RetryReopened, func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
			st.Phase, st.Result = hpcv1alpha1.PhaseSucceeded, testResult
		})
	}()
	if code := h.run(context.Background(), cfg); code != ExitSucceeded {
		t.Fatalf("exit %d:\n%s", code, h.out)
	}
}

// request is the request the job carries now.
func (h *harness) request(cfg Config) string {
	var job hpcv1alpha1.HPCArgoWorkflowJob
	if err := h.c.Get(context.Background(), client.ObjectKey{Namespace: cfg.Namespace, Name: JobName(cfg.WorkflowUID, cfg.NodeKey)}, &job); err != nil {
		h.t.Error(err)
	}
	return job.Annotations[hpcv1alpha1.RetryRequestedAnnotation]
}

func TestShouldRenewItsRequestWhileItWaitsAndWithdrawItWhenStopped(t *testing.T) {
	cfg := testConfig()
	h := newHarness(t, interceptor.Funcs{}, failedOnce(cfg))
	h.opts.AskEvery = 5 * time.Millisecond
	ctx, stop := context.WithCancel(context.Background())
	seen := map[string]bool{}
	go func() {
		for deadline := time.Now().Add(5 * time.Second); len(seen) < 3 && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			if v := h.request(cfg); v != "" {
				seen[v] = true
			}
		}
		stop()
	}()
	if code := h.run(ctx, cfg); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	ids := map[string]bool{}
	for v := range seen {
		ids[hpcv1alpha1.RetryRequestID(v)] = true
	}
	if len(seen) < 3 || len(ids) != 1 {
		t.Errorf("want one id with a rising count, got %v", seen)
	}
	if v := h.request(cfg); v != "" {
		t.Errorf("a stopped follower left its request %q", v)
	}
}

// The controller opens the job in the moment the follower gives up: the follower stays with it.
func TestShouldFollowAJobThatWasOpenedWhileItGaveUp(t *testing.T) {
	cfg := testConfig()
	var h *harness
	h = newHarness(t, interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, o client.Object, p client.Patch, opts ...client.PatchOption) error {
		if o.GetAnnotations()[hpcv1alpha1.RetryRequestedAnnotation] == "" { // the withdrawal
			h.answer(cfg, hpcv1alpha1.RetryReopened, func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
				st.Phase, st.Result = hpcv1alpha1.PhaseSucceeded, testResult
			})
		}
		return c.Patch(ctx, o, p, opts...)
	}}, failedOnce(cfg))
	h.opts.AnswerWait = 20 * time.Millisecond
	if code := h.run(context.Background(), cfg); code != ExitSucceeded {
		t.Fatalf("exit %d:\n%s", code, h.out)
	}
}

// The pod that asked first was lost just after the controller opened the job for it.
func TestShouldFollowAJobThatWasOpenedForAnotherPod(t *testing.T) {
	cfg := testConfig()
	h := newHarness(t, interceptor.Funcs{}, failedOnce(cfg))
	h.opts.AnswerWait = 300 * time.Millisecond
	go func() {
		for h.request(cfg) == "" {
			time.Sleep(time.Millisecond)
		}
		h.setStatus(cfg, hpcv1alpha1.HPCArgoWorkflowJobStatus{Phase: hpcv1alpha1.PhaseRunning, Attempt: 2,
			Retry: &hpcv1alpha1.RetryStatus{Request: "the-lost-pod", Answer: hpcv1alpha1.RetryReopened, FromAttempt: 2}})
		time.Sleep(500 * time.Millisecond)
		h.setStatus(cfg, hpcv1alpha1.HPCArgoWorkflowJobStatus{Phase: hpcv1alpha1.PhaseSucceeded, Attempt: 2, Result: testResult})
	}()
	if code := h.run(context.Background(), cfg); code != ExitSucceeded {
		t.Fatalf("exit %d:\n%s", code, h.out)
	}
}
