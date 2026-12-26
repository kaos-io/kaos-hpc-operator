package follower

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	hpcv1alpha1 "github.com/kaos-io/kaos-hpc-operator/api/v1alpha1"
	"github.com/kaos-io/kaos-hpc-operator/internal/controller"
)

// realAPIServer starts an API server with this repository's definitions and Argo's Workflow.
func realAPIServer(t *testing.T) client.WithWatch {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "config", "crd", "bases"),
		filepath.Join("..", "controller", "testdata", "crd")}, ErrorIfCRDPathMissing: true}
	rc, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = hpcv1alpha1.AddToScheme(s)
	c, err := client.NewWithWatch(rc, client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestShouldReattachAfterPodLossAgainstTheRealAPIServer is the live bug of 2026-11-08 (AC-02): the
// API server defaults spec.idleTimeoutMinutes to 20 (and nodes, resumable fields) on the job the first
// pod created, so a retried pod that rebuilt the same spec from the same environment compared it with
// the defaulted copy, saw a "different spec" and refused to follow a healthy job. A fake client does
// not default, so only the real API server shows it.
func TestShouldReattachAfterPodLossAgainstTheRealAPIServer(t *testing.T) {
	c := realAPIServer(t)

	cases := []struct {
		name string
		mod  func(*Config)
	}{
		{"should_reattach_when_idle_timeout_is_the_platform_default", func(*Config) {}},
		{"should_reattach_when_idle_timeout_is_off", func(c *Config) { c.IdleTimeout = ptr.To(int32(0)) }},
		{"should_reattach_when_idle_timeout_is_set", func(c *Config) { c.IdleTimeout = ptr.To(int32(45)) }},
		{"should_reattach_when_sharing_and_env_are_set", func(c *Config) {
			c.Scope = "abcdef12"
			c.Env = []hpcv1alpha1.NameValue{{Name: "KAOS_LIB_SUPPORT", Value: "{}"}}
		}},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig()
			cfg.Namespace = "default"
			cfg.WorkflowUID = fmt.Sprintf("uid-%d", i)
			tc.mod(&cfg)
			ctx := context.Background()
			// The first pod creates the job; the API server stores it with its defaults.
			if err := c.Create(ctx, cfg.Job()); err != nil {
				t.Fatal(err)
			}
			var stored hpcv1alpha1.HPCArgoWorkflowJob
			key := client.ObjectKey{Namespace: cfg.Namespace, Name: JobName(cfg.WorkflowUID, cfg.NodeKey)}
			if err := c.Get(ctx, key, &stored); err != nil {
				t.Fatal(err)
			}
			stored.Status = hpcv1alpha1.HPCArgoWorkflowJobStatus{Phase: hpcv1alpha1.PhaseSucceeded, Reason: "Completed", Result: testResult}
			if err := c.Status().Update(ctx, &stored); err != nil {
				t.Fatal(err)
			}
			// The pod is lost; Argo's retry starts a new pod that builds the same config.
			out := &bytes.Buffer{}
			dir := t.TempDir()
			code := Run(ctx, c, cfg, Options{Poll: 10 * time.Millisecond, Recheck: 50 * time.Millisecond,
				ResultPath: filepath.Join(dir, "o", "kaos-result.json"), SlurmIDPath: filepath.Join(dir, "id"), Out: out})
			if code != ExitSucceeded || !strings.Contains(out.String(), "re-attached") {
				t.Fatalf("exit %d, want a re-attach to the existing job:\n%s", code, out)
			}
		})
	}
}

// siteRun is one HPC step on a real API server with the real controller; the test plays the runner and Argo.
type siteRun struct {
	t   *testing.T
	c   client.WithWatch
	cfg Config
	wf  *unstructured.Unstructured
	// lastErr is the controller's last error, for the message of a failed wait.
	lastErr atomic.Value
}

func newSiteRun(t *testing.T) *siteRun {
	t.Helper()
	c, ctx := realAPIServer(t), context.Background()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	project := map[string]string{hpcv1alpha1.ProjectLabel: "vision"}
	for _, n := range []string{"vision-train", "vision-ml"} {
		must(c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: n, Labels: project}}))
	}
	must(c.Create(ctx, &hpcv1alpha1.HPCSite{ObjectMeta: metav1.ObjectMeta{Name: "meluxina", Namespace: "vision-ml", Labels: project},
		Spec: hpcv1alpha1.HPCSiteSpec{Site: "meluxina", Profile: hpcv1alpha1.SiteProfile{Transport: hpcv1alpha1.TransportSlurmREST,
			Endpoint: "https://slurm-api.site.example", RESTVersion: "v0.0.44", ScratchRoot: "/project/scratch/p1",
			Classes: []hpcv1alpha1.SiteClass{{Name: "meluxina-gpu", Partition: "gpu", QOS: "default", Tier: hpcv1alpha1.TierGPU, GPUs: 4, MaxWallTimeMinutes: 2880}}},
			Identity: hpcv1alpha1.ProjectIdentity{User: "u1", Account: "p1", SSHKeySecretRef: hpcv1alpha1.SecretKeyRef{Name: "k", Key: "id"}},
			Budget:   hpcv1alpha1.Budget{GPUNodeHours: 100}}}))
	s := &siteRun{t: t, c: c, cfg: testConfig(), wf: &unstructured.Unstructured{}}
	s.wf.SetGroupVersionKind(schema.GroupVersionKind{Group: "argoproj.io", Version: "v1alpha1", Kind: "Workflow"})
	s.wf.SetName(s.cfg.WorkflowName)
	s.wf.SetNamespace("vision-train")
	s.wf.SetLabels(map[string]string{"platform.kubecore.io/app": s.cfg.App})
	s.wf.Object["spec"] = map[string]any{"entrypoint": "main"}
	must(c.Create(ctx, s.wf))
	s.cfg.Namespace, s.cfg.WorkflowUID = "vision-train", string(s.wf.GetUID())
	s.cfg.Image = "reg.example/app:v1"
	s.workflow("Running", "2026-12-26T16:56:57Z")

	r := &controller.HPCArgoWorkflowJobReconciler{Client: c, Scheme: c.Scheme(), RunnerImage: "kaos/hpc-operator:test"}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				// A conflict with the test's own writes is retried on the next pass, as the manager does.
				if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: s.key()}); err != nil {
					s.lastErr.Store(fmt.Errorf("%w", err))
				}
			}
		}
	}()
	t.Cleanup(func() { close(stop); <-done })
	return s
}

func (s *siteRun) key() client.ObjectKey {
	return client.ObjectKey{Namespace: s.cfg.Namespace, Name: JobName(s.cfg.WorkflowUID, s.cfg.NodeKey)}
}

func (s *siteRun) workflow(phase, startedAt string) {
	s.t.Helper()
	if err := s.c.Get(context.Background(), client.ObjectKeyFromObject(s.wf), s.wf); err != nil {
		s.t.Fatal(err)
	}
	s.wf.Object["status"] = map[string]any{"phase": phase, "startedAt": startedAt}
	if err := s.c.Update(context.Background(), s.wf); err != nil {
		s.t.Fatal(err)
	}
}

// follower starts a follower pod; the returned func waits for its exit code and log.
func (s *siteRun) follower(ctx context.Context) func() (int, string) {
	out, dir, code := &bytes.Buffer{}, s.t.TempDir(), make(chan int, 1)
	go func() {
		code <- Run(ctx, s.c, s.cfg, Options{Poll: 10 * time.Millisecond, Recheck: 50 * time.Millisecond, AnswerWait: 10 * time.Second, AskEvery: 50 * time.Millisecond,
			ResultPath: filepath.Join(dir, "o", "kaos-result.json"), SlurmIDPath: filepath.Join(dir, "id"), Out: out})
	}()
	return func() (int, string) {
		s.t.Helper()
		select {
		case c := <-code:
			return c, out.String()
		case <-time.After(20 * time.Second):
			s.t.Fatal("the follower did not end")
			return 0, ""
		}
	}
}

// until waits for the job to be as wanted.
func (s *siteRun) until(what string, ok func(*hpcv1alpha1.HPCArgoWorkflowJob) bool) *hpcv1alpha1.HPCArgoWorkflowJob {
	s.t.Helper()
	var job hpcv1alpha1.HPCArgoWorkflowJob
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		job = hpcv1alpha1.HPCArgoWorkflowJob{}
		if s.c.Get(context.Background(), s.key(), &job) == nil && ok(&job) {
			return &job
		}
	}
	err, _ := s.lastErr.Load().(error)
	s.t.Fatalf("the job never was: %s; it is %s (%s: %s), attempt %d; the controller's last error: %v", what,
		job.Status.Phase, job.Status.Reason, job.Status.Message, job.Status.Attempt, err)
	return nil
}

// report is the runner's report of the site job.
func (s *siteRun) report(run hpcv1alpha1.RunStatus, result string) {
	s.t.Helper()
	job := s.until("there", func(*hpcv1alpha1.HPCArgoWorkflowJob) bool { return true })
	orig := job.DeepCopy()
	job.Status.Run, job.Status.Result = &run, result
	if err := s.c.Status().Patch(context.Background(), job, client.MergeFrom(orig)); err != nil {
		s.t.Fatal(err)
	}
}

func (s *siteRun) runnerJobs() int {
	s.t.Helper()
	var l batchv1.JobList
	if err := s.c.List(context.Background(), &l, client.InNamespace("vision-ml")); err != nil {
		s.t.Fatal(err)
	}
	return len(l.Items)
}

func inPhase(p hpcv1alpha1.Phase, attempt int32) func(*hpcv1alpha1.HPCArgoWorkflowJob) bool {
	return func(j *hpcv1alpha1.HPCArgoWorkflowJob) bool {
		return j.Status.Phase == p && j.Status.Attempt == attempt && j.Status.Runner != nil && j.Status.Runner.Attempt == attempt
	}
}

// PRD 2649 AC-113, AC-114, AC-115 with the real follower and the real controller: the pod is replaced while the first
// site job runs (one job), that job fails after epoch 40, Argo replaces nothing, a person presses Retry, and the step
// runs in a second site job from the checkpoint, its node-minutes added to the first one's.
func TestAReplacedPodKeepsTheSiteJobAndARetryStartsANewOneFromTheCheckpoint_AC113_AC114_AC115(t *testing.T) {
	s := newSiteRun(t)
	epoch := func(d time.Duration) *metav1.Time {
		m := metav1.NewTime(time.Now().Add(d).Truncate(time.Second))
		return &m
	}

	lost, kill := context.WithCancel(context.Background())
	first := s.follower(lost)
	s.until("admitted", inPhase(hpcv1alpha1.PhaseAdmitted, 1))
	s.report(hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5625849", State: "RUNNING", StartTime: epoch(-7 * time.Minute)}, "")
	s.until("running", inPhase(hpcv1alpha1.PhaseRunning, 1))

	kill() // AC-115: the pod is lost, Argo starts another one
	first()
	second := s.follower(context.Background())
	time.Sleep(200 * time.Millisecond) // several passes of the controller
	job := s.until("still running", inPhase(hpcv1alpha1.PhaseRunning, 1))
	if n := s.runnerJobs(); n != 1 || job.Status.Run.SiteJobID != "5625849" {
		t.Fatalf("%d runner Jobs, site job %s: a replaced pod must keep the one site job", n, job.Status.Run.SiteJobID)
	}
	const ref = "scratch://kaos-ckpt/w/train/000003.tar#aa"
	s.report(hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5625849", State: "FAILED", ExitCode: ptr.To(int32(1)), Terminal: true,
		StartTime: epoch(-7 * time.Minute), EndTime: epoch(0), CheckpointRef: ref, Checkpoint: &hpcv1alpha1.CheckpointInfo{ProgressValues: []int64{40}}}, "")
	if code, out := second(); code != ExitFailed || !strings.Contains(out, "re-attached") || strings.Contains(out, "asking whether") {
		t.Fatalf("exit %d:\n%s", code, out)
	}
	// D-74: a pod that starts after the end without a Retry repeats nothing.
	if code, out := s.follower(context.Background())(); code != ExitFailed || !strings.Contains(out, "the job ended Failed") || s.runnerJobs() != 1 {
		t.Fatalf("exit %d, %d runner Jobs:\n%s", code, s.runnerJobs(), out)
	}

	s.workflow("Running", "2026-12-26T17:18:09Z") // the person's Retry
	third := s.follower(context.Background())
	job = s.until("attempt 2 admitted", inPhase(hpcv1alpha1.PhaseAdmitted, 2))
	if n := s.runnerJobs(); n != 2 || job.Status.Resume == nil || job.Status.Resume.CheckpointRef != ref {
		t.Fatalf("%d runner Jobs, resume %+v; want a second one that continues from %s", n, job.Status.Resume, ref)
	}
	s.report(hpcv1alpha1.RunStatus{Attempt: 2, SiteJobID: "5625900", State: "COMPLETED", ExitCode: ptr.To(int32(0)), Terminal: true,
		StartTime: epoch(-9 * time.Minute), EndTime: epoch(0)}, testResult)
	code, out := third()
	if code != ExitSucceeded || !strings.Contains(out, "attempt 1 (site job 5625849) failed; this is attempt 2, continuing from the checkpoint copy of attempt 1 (progress 40)") ||
		!strings.Contains(out, "site job id: 5625900") || strings.Contains(out, "site job id: 5625849") {
		t.Fatalf("exit %d:\n%s", code, out)
	}
	job = s.until("settled", func(j *hpcv1alpha1.HPCArgoWorkflowJob) bool { return j.Status.SettledNodeMinutes != nil })
	if got := *job.Status.SettledNodeMinutes; got != 16 || len(job.Status.Attempts) != 2 {
		t.Fatalf("%d node-minutes over %d jobs, want 7 + 9", got, len(job.Status.Attempts))
	}
}
