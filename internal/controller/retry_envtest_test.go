package controller

import (
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	gomegatypes "github.com/onsi/gomega/types"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	hpcv1alpha1 "github.com/kaos-io/kaos-hpc-operator/api/v1alpha1"
	"github.com/kaos-io/kaos-hpc-operator/internal/runnerjob"
)

// PRD 2649 F-80: a person's Retry of the run opens a step's failed job again as its next attempt; a replaced follower
// pod never does (PRD-HPC-1461 D-04), and the step's own error is never repeated without a person (PRD kaos#1911 D-74).
// A Retry is seen by the Workflow's status.startedAt, which it sets again.
var _ = Describe("Retry of a failed HPC step", func() {
	var (
		r            *HPCArgoWorkflowJobReconciler
		envNS, hpcNS string
		wf           *unstructured.Unstructured
		j            *hpcv1alpha1.HPCArgoWorkflowJob
		started      time.Time
	)

	get := func() *hpcv1alpha1.HPCArgoWorkflowJob {
		got := &hpcv1alpha1.HPCArgoWorkflowJob{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), got)).To(Succeed())
		return got
	}
	reconcileJob := func() *hpcv1alpha1.HPCArgoWorkflowJob {
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(j)})
		Expect(err).NotTo(HaveOccurred())
		return get()
	}
	runnerJobs := func() []string {
		var l batchv1.JobList
		Expect(k8sClient.List(ctx, &l, client.InNamespace(hpcNS), client.MatchingLabels{runnerjob.LabelJobUID: string(j.UID)})).To(Succeed())
		names := make([]string, 0, len(l.Items))
		for i := range l.Items {
			names = append(names, l.Items[i].Name)
		}
		return names
	}
	setWorkflow := func(phase string, at time.Time) {
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wf), wf)).To(Succeed())
		Expect(unstructured.SetNestedMap(wf.Object, map[string]any{"phase": phase, "startedAt": at.UTC().Format(time.RFC3339)}, "status")).To(Succeed())
		Expect(k8sClient.Update(ctx, wf)).To(Succeed())
	}
	// pressRetry is what the edge and the Argo tool do to the Workflow: same object, startedAt set again.
	pressRetry := func() {
		started = started.Add(30 * time.Minute)
		setWorkflow("Running", started)
	}
	setStatus := func(mod func(*hpcv1alpha1.HPCArgoWorkflowJobStatus)) {
		got := get()
		orig := got.DeepCopy()
		mod(&got.Status)
		Expect(k8sClient.Status().Patch(ctx, got, client.MergeFrom(orig))).To(Succeed())
	}
	// end reports the end of an attempt's site job that ran minutes, as the runner does.
	end := func(attempt int32, minutes int, state string, exit int32, ref string, epoch int64) {
		stop := metav1.NewTime(time.Now().Truncate(time.Second))
		start := metav1.NewTime(stop.Add(-time.Duration(minutes) * time.Minute))
		run := &hpcv1alpha1.RunStatus{Attempt: attempt, SiteJobID: fmt.Sprintf("56258%02d", attempt), State: state,
			ExitCode: ptr.To(exit), StartTime: &start, EndTime: &stop, Terminal: true, CheckpointRef: ref}
		if ref != "" {
			run.Checkpoint = &hpcv1alpha1.CheckpointInfo{ProgressValues: []int64{epoch}, Digest: ref}
		}
		setStatus(func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) { st.Run = run })
	}
	// request is one write of a follower that asks; the next one with a higher count shows that it still waits.
	request := func(id string, count int) {
		got := get()
		orig := got.DeepCopy()
		if got.Annotations == nil {
			got.Annotations = map[string]string{}
		}
		got.Annotations[hpcv1alpha1.RetryRequestedAnnotation] = fmt.Sprintf("%s/%d", id, count)
		Expect(k8sClient.Patch(ctx, got, client.MergeFrom(orig))).To(Succeed())
	}
	// ask is a follower that waits: it asks, the controller sees it, and it renews its request.
	ask := func(id string) {
		request(id, 1)
		reconcileJob()
		request(id, 2)
	}
	newJob := func(mod func(*hpcv1alpha1.HPCArgoWorkflowJob)) {
		j = &hpcv1alpha1.HPCArgoWorkflowJob{ObjectMeta: metav1.ObjectMeta{Name: "hpc-train", Namespace: envNS},
			Spec: hpcv1alpha1.HPCArgoWorkflowJobSpec{App: "app", Context: `{"version":1}`, Class: "meluxina-gpu",
				Image: "reg.example/app:v1", WallTimeMinutes: 15, Command: []string{"python", "train.py"}, StepName: "train",
				TimeLimitSource: hpcv1alpha1.TimeLimitRunForm,
				Workflow:        &hpcv1alpha1.WorkflowRef{Name: wf.GetName(), UID: string(wf.GetUID())}}}
		if mod != nil {
			mod(j)
		}
		Expect(k8sClient.Create(ctx, j)).To(Succeed())
	}
	// failedJob is a step whose first site job ran 7 minutes and failed by itself.
	failedJob := func(exit int32, ref string, epoch int64) {
		newJob(nil)
		Expect(reconcileJob().Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
		end(1, 7, "FAILED", exit, ref, epoch)
		Expect(reconcileJob().Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
	}
	admitted := func() *hpcv1alpha1.HPCArgoWorkflowJob {
		for range 5 {
			if got := reconcileJob(); got.Status.Phase == hpcv1alpha1.PhaseAdmitted {
				return got
			}
		}
		got := get()
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted), got.Status.Message)
		return got
	}
	envOf := func(attempt int32) map[string]string {
		rj := &batchv1.Job{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: hpcNS, Name: runnerjob.Name(j.UID, attempt)}, rj)).To(Succeed())
		m := map[string]string{}
		for _, e := range rj.Spec.Template.Spec.Containers[0].Env {
			m[e.Name] = e.Value
		}
		return m
	}

	BeforeEach(func() {
		project := fmt.Sprintf("rty%d", time.Now().UnixNano()%1_000_000_000)
		envNS, hpcNS = project+"-train", project+"-ml"
		for _, n := range []string{envNS, hpcNS} {
			Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: n,
				Labels: map[string]string{hpcv1alpha1.ProjectLabel: project}}})).To(Succeed())
		}
		Expect(k8sClient.Create(ctx, &hpcv1alpha1.HPCSite{
			ObjectMeta: metav1.ObjectMeta{Name: "meluxina", Namespace: hpcNS, Labels: map[string]string{hpcv1alpha1.ProjectLabel: project}},
			Spec: hpcv1alpha1.HPCSiteSpec{Site: "meluxina",
				Profile: hpcv1alpha1.SiteProfile{Transport: hpcv1alpha1.TransportSlurmREST,
					Endpoint: "https://slurm-api.site.example", RESTVersion: "v0.0.44", ScratchRoot: "/project/scratch/p1",
					Classes: []hpcv1alpha1.SiteClass{{Name: "meluxina-gpu", Partition: "gpu", QOS: "default",
						Tier: hpcv1alpha1.TierGPU, GPUs: 4, MaxWallTimeMinutes: 2880}}},
				Identity: hpcv1alpha1.ProjectIdentity{User: "u1", Account: "p1", SSHKeySecretRef: hpcv1alpha1.SecretKeyRef{Name: "k", Key: "id"}},
				Budget:   hpcv1alpha1.Budget{GPUNodeHours: 100}}})).To(Succeed())
		wf = &unstructured.Unstructured{}
		wf.SetGroupVersionKind(workflowGVK)
		wf.SetName("run-1")
		wf.SetNamespace(envNS)
		wf.SetLabels(map[string]string{workflowAppLabel: "app"})
		wf.Object["spec"] = map[string]any{"entrypoint": "main"}
		Expect(k8sClient.Create(ctx, wf)).To(Succeed())
		started = time.Now().Add(-time.Hour).Truncate(time.Second)
		setWorkflow("Running", started)
		r = &HPCArgoWorkflowJobReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), RunnerImage: "kaos/hpc-operator:test"}
	})

	It("should_open_the_job_again_with_a_new_runner_job_when_the_run_was_retried_AC113", func() {
		failedJob(1, "", 0)
		pressRetry()
		ask("pod-2")
		got := reconcileJob()
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhasePending))
		Expect(got.Status.Attempt).To(Equal(int32(2)))
		Expect(got.Status.Retry).NotTo(BeNil())
		Expect(got.Status.Retry.Request).To(Equal("pod-2"))
		Expect(got.Status.Retry.Answer).To(Equal(hpcv1alpha1.RetryReopened))
		Expect(got.Status.Retry.Message).To(Equal("attempt 1 (site job 5625801) failed; this is attempt 2, " +
			"starting from the beginning: no checkpoint copy was saved"))
		Expect(got.Status.SettledNodeMinutes).To(BeNil(), "set once the job has ended")
		admitted()
		Expect(runnerJobs()).To(ConsistOf(runnerjob.Name(j.UID, 1), runnerjob.Name(j.UID, 2)))
		Expect(runnerjob.Name(j.UID, 1)).NotTo(Equal(runnerjob.Name(j.UID, 2)))
		Expect(envOf(2)).To(HaveKeyWithValue("KAOS_ATTEMPT", "2"))
		Expect(envOf(2)).NotTo(HaveKey("KAOS_RESUME_REF"))
		Expect(reconcileJob().Status.Attempt).To(Equal(int32(2)), "one Retry opens the job once")
	})

	It("should_keep_one_attempt_and_one_runner_job_when_the_follower_pod_is_replaced_while_the_job_runs_AC115", func() {
		newJob(nil)
		admitted()
		ask("pod-2") // even a follower that asked would not change a job that is not over
		got := reconcileJob()
		Expect(got.Status.Attempt).To(Equal(int32(1)))
		Expect(got.Status.Retry.Request).To(BeEmpty())
		Expect(runnerJobs()).To(HaveLen(1))
	})

	It("should_answer_kept_when_the_run_was_not_retried_since_the_job_failed_D74", func() {
		failedJob(1, "scratch://a", 40)
		ask("pod-2")
		got := reconcileJob()
		Expect(got.Status.Retry.Answer).To(Equal(hpcv1alpha1.RetryKept))
		Expect(got.Status.Retry.Request).To(Equal("pod-2"))
		Expect(got.Status.Retry.Message).To(Equal("this step was not run again: nobody pressed Retry since it ended"))
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		Expect(got.Status.Attempt).To(Equal(int32(1)))
		Expect(runnerJobs()).To(HaveLen(1))
	})

	It("should_answer_kept_when_a_job_the_retry_found_running_fails_later_D74", func() {
		newJob(nil)
		admitted()
		pressRetry() // the step still ran: its follower re-attached, nothing was asked
		reconcileJob()
		end(1, 7, "FAILED", 1, "", 0)
		reconcileJob()
		ask("pod-3") // that follower's pod is replaced after the end
		got := reconcileJob()
		Expect(got.Status.Retry.Answer).To(Equal(hpcv1alpha1.RetryKept))
		Expect(got.Status.Attempt).To(Equal(int32(1)))
	})

	It("should_continue_from_the_checkpoint_and_count_the_node_minutes_of_both_jobs_AC114", func() {
		failedJob(1, "scratch://a", 40)
		pressRetry()
		ask("pod-2")
		got := reconcileJob()
		Expect(got.Status.Resume).To(Equal(&hpcv1alpha1.ResumeInfo{CheckpointRef: "scratch://a", FromAttempt: 1,
			ProgressValues: []int64{40}, Digest: "scratch://a"}))
		Expect(got.Status.Retry.Message).To(HaveSuffix("continuing from the checkpoint copy of attempt 1 (progress 40)"))
		admitted()
		Expect(envOf(2)).To(HaveKeyWithValue("KAOS_RESUME_REF", "scratch://a"))
		end(2, 9, "COMPLETED", 0, "", 0)
		got = reconcileJob()
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseSucceeded))
		Expect(got.Status.Attempts).To(HaveLen(2))
		Expect(got.Status.Attempts[0].SiteJobID).NotTo(Equal(got.Status.Attempts[1].SiteJobID))
		Expect(*got.Status.SettledNodeMinutes).To(Equal(int64(16)), "7 of the first job and 9 of the second")
	})

	It("should_continue_from_the_copy_the_last_attempt_started_from_when_it_saved_no_newer_one", func() {
		failedJob(1, "scratch://a", 40)
		pressRetry()
		ask("pod-2")
		admitted()
		end(2, 1, "FAILED", 1, "", 0)
		Expect(reconcileJob().Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		pressRetry()
		ask("pod-3")
		got := reconcileJob()
		Expect(got.Status.Attempt).To(Equal(int32(3)))
		Expect(got.Status.Resume).To(HaveField("CheckpointRef", "scratch://a"))
	})

	It("should_give_the_retry_a_fresh_time_limit_when_the_first_attempt_used_it_up", func() {
		newJob(nil)
		admitted()
		end(1, 15, "FAILED", 1, "", 0)
		reconcileJob()
		pressRetry()
		ask("pod-2")
		got := admitted()
		Expect(got.Status.Placement.TimeLimitMinutes).To(Equal(int32(15)))
		// The limit still bounds the attempts after the Retry together.
		end(2, 15, "TIMEOUT", 0, "scratch://b", 3)
		got = reconcileJob()
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonWallTimeReached))
		Expect(got.Status.Message).To(ContainSubstring("(1 job)"))
	})

	It("should_finish_a_cancel_that_had_begun_and_then_open_the_job_again", func() {
		newJob(nil)
		got := admitted()
		Expect(got.Annotations).NotTo(HaveKey(hpcv1alpha1.CancelRequestedAnnotation))
		rj := &batchv1.Job{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: hpcNS, Name: runnerjob.Name(j.UID, 1)}, rj)).To(Succeed())
		setWorkflow("Failed", started) // stopped, or another step failed: the controller cancels this one
		got = reconcileJob()
		Expect(got.Annotations).To(HaveKey(hpcv1alpha1.CancelRequestedAnnotation))
		pressRetry() // before the cancel is over
		ask("pod-2")
		got = reconcileJob()
		Expect(got.Status.Attempt).To(Equal(int32(1)), "not opened while its cancel runs")
		end(1, 2, "CANCELLED", 0, "", 0)
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rj), rj)).To(Succeed())
		Expect(rj.DeletionTimestamp).NotTo(BeNil())
		controllerutil.RemoveFinalizer(rj, metav1.FinalizerDeleteDependents)
		Expect(k8sClient.Update(ctx, rj)).To(Succeed())
		Expect(reconcileJob().Status.Phase).To(Equal(hpcv1alpha1.PhaseCancelled), "the cancel finishes though the run runs again")
		reconcileJob()
		request("pod-2", 3)
		got = reconcileJob()
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhasePending))
		Expect(got.Status.Attempt).To(Equal(int32(2)))
		Expect(got.Annotations).NotTo(HaveKey(hpcv1alpha1.CancelRequestedAnnotation),
			"else a drained runner of the new attempt would cancel its site job")
		got = admitted()
		Expect(got.Finalizers).To(ContainElement(hpcv1alpha1.CancelFinalizer))
	})

	// stop plays a person's Stop up to the point where the runner Jobs of all attempts are gone (envtest has no garbage
	// collector): the runner cancels the site job and reports nothing (PRD 2649 F-82), so the site must say when it ended.
	stop := func() *hpcv1alpha1.HPCArgoWorkflowJob {
		setWorkflow("Failed", started)
		reconcileJob()
		for _, name := range runnerJobs() {
			rj := &batchv1.Job{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: hpcNS, Name: name}, rj)).To(Succeed())
			Expect(rj.DeletionTimestamp).NotTo(BeNil())
			controllerutil.RemoveFinalizer(rj, metav1.FinalizerDeleteDependents)
			Expect(k8sClient.Update(ctx, rj)).To(Succeed())
		}
		return reconcileJob()
	}
	at := func(minutes int) *metav1.Time {
		return &metav1.Time{Time: started.Add(time.Duration(minutes) * time.Minute)}
	}
	haveTime := func(want *metav1.Time) gomegatypes.GomegaMatcher {
		return WithTransform(func(got *metav1.Time) string {
			if got == nil {
				return "no time"
			}
			return got.UTC().Format(time.RFC3339)
		}, Equal(want.UTC().Format(time.RFC3339)))
	}

	It("should_settle_a_stop_of_the_reopened_attempt_from_the_sites_times_AC119_AC120", func() {
		first := started
		clock := first
		r.Now = func() time.Time { return clock }
		newJob(nil)
		admitted()
		clock = first.Add(10 * time.Minute)
		setStatus(func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
			st.Run = &hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5625801", State: "FAILED", ExitCode: ptr.To(int32(1)),
				StartTime: &metav1.Time{Time: first.Add(3 * time.Minute)}, EndTime: &metav1.Time{Time: first.Add(9 * time.Minute)}, Terminal: true}
		})
		Expect(reconcileJob().Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		pressRetry() // started is now first + 30 min
		clock = started
		ask("pod-2")
		Expect(admitted().Status.Booking.At.Time).To(BeTemporally("==", started), "a booking of its own")

		setStatus(func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
			st.Run = &hpcv1alpha1.RunStatus{Attempt: 2, SiteJobID: "5625802", State: "RUNNING", StartTime: at(2)}
		})
		clock = at(4).Time
		got := stop()
		Expect(got.Status.Phase.Terminal()).To(BeFalse(), "not over before the site says so")
		Expect(got.Status.Booking).NotTo(BeNil())
		Expect(got.Status.Run.StartTime).To(haveTime(at(2)), "the known start stays")
		Expect(runnerJobs()).To(ContainElement(runnerjob.CancelName(j.UID, 2, 0)))

		clock = at(6).Time
		setStatus(func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
			st.Run = &hpcv1alpha1.RunStatus{Attempt: 2, SiteJobID: "5625802", State: "CANCELLED", StartTime: at(2), EndTime: at(5), Terminal: true}
		})
		got = reconcileJob()
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseCancelled))
		Expect(got.Status.Run.StartTime).To(haveTime(at(2)))
		Expect(got.Status.Run.EndTime).To(haveTime(at(5)))
		Expect(*got.Status.SettledNodeMinutes).To(Equal(int64(9)), "6 of the first job and 3 of the second")
		Expect(got.Status.Attempts).To(HaveLen(2))
		one, two := got.Status.Attempts[0], got.Status.Attempts[1]
		Expect(one.BookedAt).To(haveTime(&metav1.Time{Time: first}))
		Expect(one.StartTime).To(haveTime(&metav1.Time{Time: first.Add(3 * time.Minute)}))
		Expect(one.StepEndTime).To(haveTime(&metav1.Time{Time: first.Add(9 * time.Minute)}))
		Expect(two.BookedAt).To(haveTime(at(0)), "the time before the Retry is not queue time")
		Expect(two.StartTime).To(haveTime(at(2)))
		Expect(two.StepEndTime).To(haveTime(at(5)))
	})

	It("should_charge_nothing_and_give_no_start_when_the_reopened_attempt_is_stopped_in_the_queue_AC119", func() {
		failedJob(1, "", 0)
		pressRetry()
		ask("pod-2")
		admitted()
		// Stopped before the runner reported: status.run is still attempt 1's.
		Expect(stop().Status.Phase.Terminal()).To(BeFalse())
		stopped := metav1.NewTime(time.Now().Truncate(time.Second))
		setStatus(func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
			st.Run = &hpcv1alpha1.RunStatus{Attempt: 2, SiteJobID: "5625802", State: "CANCELLED", EndTime: &stopped, Terminal: true}
		})
		got := reconcileJob()
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseCancelled))
		Expect(got.Status.Attempts).To(HaveLen(2))
		two := got.Status.Attempts[1]
		Expect(two.SettledNodeMinutes).To(BeZero())
		Expect(two.BookedAt).NotTo(BeNil())
		Expect(two.StartTime).To(BeNil())
		Expect(two.StepEndTime).To(haveTime(&stopped))
	})

	It("should_wait_for_the_end_of_an_open_host_job_before_it_opens_the_job_again", func() {
		newJob(nil)
		admitted()
		stop := metav1.NewTime(time.Now().Add(-4 * time.Minute).Truncate(time.Second))
		start := metav1.NewTime(stop.Add(-2 * time.Minute))
		run := hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5625801", State: "FAILED", ExitCode: ptr.To(int32(1)),
			StartTime: &start, EndTime: &stop, Terminal: true, HostJobOpen: true}
		setStatus(func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) { st.Run = run.DeepCopy() })
		reconcileJob()
		pressRetry()
		ask("pod-2")
		got := reconcileJob()
		Expect(got.Status.Attempt).To(Equal(int32(1)))
		Expect(got.Status.Retry.Request).To(BeEmpty(), "no answer while the site charges the first job's node")
		jobEnd := metav1.NewTime(stop.Add(3 * time.Minute))
		setStatus(func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
			st.Run.HostJobOpen, st.Run.HostJobEndTime = false, &jobEnd
		})
		reconcileJob()
		reconcileJob()
		request("pod-2", 3)
		got = reconcileJob()
		Expect(got.Status.Attempt).To(Equal(int32(2)))
		Expect(got.Status.Attempts[0].SettledNodeMinutes).To(Equal(int64(5)), "no node-minute of the first job is lost")
		Expect(got.Status.Attempts[0].EndTime.Unix()).To(Equal(jobEnd.Unix()))
		Expect(got.Status.Attempts[0].StepEndTime).To(haveTime(&stop), "the host job's end is not the step's (F-82)")
	})

	It("should_start_a_new_site_job_when_the_retried_step_was_stopped_while_it_waited_AC113", func() {
		failedJob(1, "scratch://a", 40)
		pressRetry()
		ask("pod-2")
		Expect(reconcileJob().Status.Attempt).To(Equal(int32(2)))
		// Stopped before attempt 2 is booked. The runner Job that is still there names no attempt (made before the
		// upgrade): it may be attempt 2's, so a cancel-only runner looks for a site job and reports that there is none.
		rj := &batchv1.Job{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: hpcNS, Name: runnerjob.Name(j.UID, 1)}, rj)).To(Succeed())
		delete(rj.Labels, runnerjob.LabelAttempt)
		Expect(k8sClient.Update(ctx, rj)).To(Succeed())
		setWorkflow("Failed", started)
		reconcileJob()
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rj), rj)).To(Succeed())
		controllerutil.RemoveFinalizer(rj, metav1.FinalizerDeleteDependents)
		Expect(k8sClient.Update(ctx, rj)).To(Succeed())
		Expect(reconcileJob().Status.Sweep).NotTo(BeNil())
		setStatus(func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
			st.Run = &hpcv1alpha1.RunStatus{Attempt: 2, State: "NOT_SUBMITTED", Terminal: true}
		})
		Expect(reconcileJob().Status.Phase).To(Equal(hpcv1alpha1.PhaseCancelled))

		pressRetry()
		ask("pod-3")
		admitted()
		got := reconcileJob()
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted), "the report of the stopped attempt is not this one's: "+got.Status.Message)
		Expect(got.Status.Attempt).To(Equal(int32(3)))
		Expect(runnerJobs()).To(ContainElement(runnerjob.Name(j.UID, 3)))
		Expect(got.Status.Resume).To(HaveField("CheckpointRef", "scratch://a"))
		end(3, 9, "COMPLETED", 0, "", 0)
		got = reconcileJob()
		Expect(got.Status.Attempts).To(HaveLen(2), "an attempt that never ran leaves no record")
		Expect(*got.Status.SettledNodeMinutes).To(Equal(int64(16)))
	})

	It("should_cancel_a_reopened_attempt_at_once_when_it_is_stopped_before_its_booking_AC113", func() {
		failedJob(1, "scratch://a", 40)
		pressRetry()
		ask("pod-2")
		Expect(reconcileJob().Status.Attempt).To(Equal(int32(2)))
		// Only attempt 1's runner Job is left. Attempt 2 never had one: nobody has to ask the site, which may be down.
		got := stop()
		Expect(got.Status.Sweep).To(BeNil())
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseCancelled))
		Expect(got.Status.Attempts).To(HaveLen(1), "an attempt that never ran leaves no record")

		pressRetry()
		ask("pod-3")
		Expect(admitted().Status.Attempt).To(Equal(int32(3)))
		Expect(runnerJobs()).To(ContainElement(runnerjob.Name(j.UID, 3)))
	})

	It("should_not_start_a_job_for_a_follower_that_is_gone", func() {
		failedJob(1, "", 0)
		pressRetry()
		request("pod-2", 7) // written while the controller was away; its follower was killed and renews nothing
		for range 3 {
			got := reconcileJob()
			Expect(got.Status.Attempt).To(Equal(int32(1)))
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		}
		r.Now = func() time.Time { return time.Now().Add(askerGone + time.Second) }
		got := reconcileJob()
		Expect(got.Status.Retry.Answer).To(Equal(hpcv1alpha1.RetryKept))
		Expect(got.Status.Retry.Message).To(Equal(
			"this step was not run again: the platform lost contact with it while it asked. Press Retry again."))
		Expect(runnerJobs()).To(HaveLen(1))
		ask("pod-3") // the pod that replaces it
		Expect(reconcileJob().Status.Attempt).To(Equal(int32(2)), "the Retry itself is not used up")
	})

	It("should_say_that_the_run_was_stopped_when_it_ended_before_the_answer", func() {
		failedJob(1, "", 0)
		pressRetry()
		setWorkflow("Failed", started)
		request("pod-2", 1)
		got := reconcileJob()
		Expect(got.Status.Retry.Answer).To(Equal(hpcv1alpha1.RetryKept))
		Expect(got.Status.Retry.Message).To(Equal(
			"this step was not run again: the run was stopped or had already ended. Press Retry again."))
	})

	It("should_not_take_an_old_renewal_for_a_waiting_follower_after_the_controller_was_held_up", func() {
		failedJob(1, "", 0)
		pressRetry()
		request("pod-2", 1)
		reconcileJob()
		request("pod-2", 2)
		r.Now = func() time.Time { return time.Now().Add(10 * time.Minute) }
		Expect(reconcileJob().Status.Attempt).To(Equal(int32(1)))
		request("pod-2", 3)
		Expect(reconcileJob().Status.Attempt).To(Equal(int32(2)), "it still waits")
	})

	It("should_open_the_job_when_the_controllers_clock_is_wrong", func() {
		failedJob(1, "", 0)
		pressRetry()
		r.Now = func() time.Time { return time.Now().Add(-time.Hour) }
		ask("pod-2")
		Expect(reconcileJob().Status.Attempt).To(Equal(int32(2)))
	})

	It("should_judge_a_refused_job_again", func() {
		newJob(func(j *hpcv1alpha1.HPCArgoWorkflowJob) { j.Spec.Lane = "no-such-lane" })
		got := reconcileJob()
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonLaneNotAllowed))
		pressRetry()
		ask("pod-2")
		got = reconcileJob()
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhasePending))
		Expect(reconcileJob().Status.Reason).To(Equal(hpcv1alpha1.ReasonLaneNotAllowed), "it never ran: judged like the first time")
	})

	It("should_not_hold_the_new_attempt_for_a_site_wait_of_the_old_one", func() {
		failedJob(1, "", 0)
		setStatus(func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) {
			st.PendingReason, st.Run.SiteJobID = hpcv1alpha1.ReasonSiteUnavailable, ""
		})
		pressRetry()
		ask("pod-2")
		Expect(admitted().Status.PendingReason).To(BeEmpty())
	})

	It("should_decide_by_time_for_a_job_from_before_the_upgrade", func() {
		failedJob(1, "", 0)
		forget := func(st *hpcv1alpha1.HPCArgoWorkflowJobStatus) { st.Retry = nil }
		setStatus(forget)
		ask("pod-2")
		got := reconcileJob()
		Expect(got.Status.Retry.Answer).To(Equal(hpcv1alpha1.RetryKept), "the run started before the job ended")
		setStatus(forget)
		started = time.Now().Add(time.Minute).Truncate(time.Second)
		setWorkflow("Running", started)
		ask("pod-3")
		Expect(reconcileJob().Status.Attempt).To(Equal(int32(2)))
	})
})
