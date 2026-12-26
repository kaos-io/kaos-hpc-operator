package controller

import (
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	hpcv1alpha1 "github.com/kaos-io/kaos-hpc-operator/api/v1alpha1"
	"github.com/kaos-io/kaos-hpc-operator/internal/lanes"
	"github.com/kaos-io/kaos-hpc-operator/internal/ledger"
	"github.com/kaos-io/kaos-hpc-operator/internal/metrics"
	"github.com/kaos-io/kaos-hpc-operator/internal/runnerjob"
)

// Lane placement through Reconcile (PRD-HPC-1461 F-42, F-44, D-68, D-69).
var _ = Describe("HPCArgoWorkflowJob lane placement", func() {
	var (
		r    *HPCArgoWorkflowJobReconciler
		user string
		seq  int
		// scope, when set, is the sharing scope of every job the helpers create below.
		scope *hpcv1alpha1.Sharing
	)

	candidates := []lanes.Candidate{
		{QOS: "test"},
		{QOS: "dev", ReservationByPartition: map[string]string{"gpu": "gpudev"}},
	}

	// project creates a project's two namespaces and its HPCSite for the given site user.
	project := func(name, siteUser string) (envNS string) {
		envNS = name + "-train"
		for _, n := range []string{envNS, name + "-ml"} {
			Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: n,
				Labels: map[string]string{hpcv1alpha1.ProjectLabel: name}}})).To(Succeed())
		}
		end := metav1.NewTime(time.Now().Add(24 * time.Hour))
		Expect(k8sClient.Create(ctx, &hpcv1alpha1.HPCSite{
			ObjectMeta: metav1.ObjectMeta{Name: "meluxina", Namespace: name + "-ml", Labels: map[string]string{hpcv1alpha1.ProjectLabel: name}},
			Spec: hpcv1alpha1.HPCSiteSpec{Site: "meluxina",
				Profile: hpcv1alpha1.SiteProfile{Transport: hpcv1alpha1.TransportSlurmREST,
					Endpoint: "https://slurm-api.site.example", RESTVersion: "v0.0.44",
					Classes: []hpcv1alpha1.SiteClass{{Name: "meluxina-gpu", Partition: "gpu", QOS: "default",
						Tier: hpcv1alpha1.TierGPU, GPUs: 4, MaxWallTimeMinutes: 2880}},
					QOS: []hpcv1alpha1.SiteQOS{{Name: "default", MaxWallTimeMinutes: 2880},
						{Name: "test", MaxWallTimeMinutes: 30, MaxJobsPerUser: 1},
						{Name: "dev", MaxWallTimeMinutes: 360, MaxJobsPerUser: 1}},
					Reservations: []hpcv1alpha1.SiteReservation{{Name: "gpudev", Partition: "gpu", NodeCount: 5, EndTime: &end}}},
				Identity: hpcv1alpha1.ProjectIdentity{User: siteUser, Account: "p1",
					SSHKeySecretRef: hpcv1alpha1.SecretKeyRef{Name: "k", Key: "id"}},
				Budget: hpcv1alpha1.Budget{GPUNodeHours: 1000}},
		})).To(Succeed())
		return envNS
	}

	newJob := func(ns string, wall int32) *hpcv1alpha1.HPCArgoWorkflowJob {
		seq++
		j := &hpcv1alpha1.HPCArgoWorkflowJob{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("lane-%d", seq), Namespace: ns},
			Spec: hpcv1alpha1.HPCArgoWorkflowJobSpec{App: "app", Context: `{"version":1}`, Class: "meluxina-gpu", Image: fmt.Sprintf("reg.example/lane/app%d:v1", seq),
				WallTimeMinutes: wall, Command: []string{"python", "train.py"}, StepName: "train",
				Env: []hpcv1alpha1.NameValue{{Name: "KAOS_LIB_SUPPORT", Value: "{}"}}},
		}
		j.Spec.Sharing = scope
		withWorkflow(j)
		Expect(k8sClient.Create(ctx, j)).To(Succeed())
		return j
	}

	// chosen is newJob for a step whose limit and lane the person chose in the run form (D-84).
	chosen := func(ns string, wall int32, lane string, source string) *hpcv1alpha1.HPCArgoWorkflowJob {
		seq++
		j := &hpcv1alpha1.HPCArgoWorkflowJob{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("lane-%d", seq), Namespace: ns},
			Spec: hpcv1alpha1.HPCArgoWorkflowJobSpec{App: "app", Context: `{"version":1}`, Class: "meluxina-gpu", Image: fmt.Sprintf("reg.example/lane/app%d:v1", seq),
				WallTimeMinutes: wall, Command: []string{"python", "train.py"}, StepName: "train", Lane: lane, TimeLimitSource: source,
				Env: []hpcv1alpha1.NameValue{{Name: "KAOS_LIB_SUPPORT", Value: "{}"}}},
		}
		j.Spec.Sharing = scope
		withWorkflow(j)
		Expect(k8sClient.Create(ctx, j)).To(Succeed())
		return j
	}

	reconcileOnce := func(j *hpcv1alpha1.HPCArgoWorkflowJob) *hpcv1alpha1.HPCArgoWorkflowJob {
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(j)})
		Expect(err).NotTo(HaveOccurred())
		got := &hpcv1alpha1.HPCArgoWorkflowJob{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), got)).To(Succeed())
		return got
	}

	env := func(j *hpcv1alpha1.HPCArgoWorkflowJob, ns string) map[string]string {
		rj := &batchv1.Job{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: runnerjob.Name(j.UID, 1)}, rj)).To(Succeed())
		m := map[string]string{}
		for _, e := range rj.Spec.Template.Spec.Containers[0].Env {
			m[e.Name] = e.Value
		}
		return m
	}

	report := func(j *hpcv1alpha1.HPCArgoWorkflowJob, run hpcv1alpha1.RunStatus) {
		got := &hpcv1alpha1.HPCArgoWorkflowJob{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), got)).To(Succeed())
		orig := got.DeepCopy()
		got.Status.Run = &run
		Expect(k8sClient.Status().Patch(ctx, got, client.MergeFrom(orig))).To(Succeed())
	}

	BeforeEach(func() {
		seq, scope = 0, nil
		user = fmt.Sprintf("u%d", time.Now().UnixNano()%1_000_000_000)
		r = &HPCArgoWorkflowJobReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), RunnerImage: "kaos/hpc-operator:test",
			LaneCandidates: candidates}
	})

	It("should_keep_the_class_qos_when_no_candidates_are_configured", func() {
		r.LaneCandidates = nil
		ns := project(user+"-a", user)
		got := reconcileOnce(newJob(ns, 20))
		Expect(got.Status.Placement.QOS).To(BeEmpty())
		Expect(got.Status.Placement.Reservation).To(BeEmpty())
		Expect(env(got, user+"-a-ml")).NotTo(HaveKey("HPC_QOS"))
		Expect(env(got, user+"-a-ml")).NotTo(HaveKey("HPC_RESERVATION"))
	})

	It("should_place_two_parallel_short_jobs_in_test_and_dev_and_the_rest_on_the_class_default", func() {
		ns := project(user+"-b", user)
		before := testutil.ToFloat64(metrics.LanePlacements.WithLabelValues("test", "", "false"))
		var qos []string
		var envs []map[string]string
		for range 4 {
			got := reconcileOnce(newJob(ns, 20))
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
			qos = append(qos, got.Status.Placement.QOS+"/"+got.Status.Placement.Reservation)
			envs = append(envs, env(got, user+"-b-ml"))
		}
		Expect(qos).To(Equal([]string{"test/", "dev/gpudev", "/", "/"}))
		Expect(envs[0]).To(HaveKeyWithValue("HPC_QOS", "test"))
		Expect(envs[0]).NotTo(HaveKey("HPC_RESERVATION"))
		Expect(envs[1]).To(HaveKeyWithValue("HPC_QOS", "dev"))
		Expect(envs[1]).To(HaveKeyWithValue("HPC_RESERVATION", "gpudev"))
		Expect(envs[2]).NotTo(HaveKey("HPC_QOS"))
		Expect(testutil.ToFloat64(metrics.LanePlacements.WithLabelValues("test", "", "false")) - before).To(Equal(1.0))
	})

	It("should_use_dev_for_a_limit_over_the_test_maximum", func() {
		ns := project(user+"-c", user)
		got := reconcileOnce(newJob(ns, 120))
		Expect(got.Status.Placement.QOS).To(Equal("dev"))
		Expect(got.Status.Placement.Reservation).To(Equal("gpudev"))
	})

	It("should_count_the_same_site_identity_across_projects_but_not_another_identity", func() {
		a := project(user+"-d1", user)
		same := project(user+"-d2", user)
		other := project(user+"-d3", user+"x")
		Expect(reconcileOnce(newJob(a, 20)).Status.Placement.QOS).To(Equal("test"))
		Expect(reconcileOnce(newJob(same, 20)).Status.Placement.QOS).To(Equal("dev"), "test is taken by the same site user")
		Expect(reconcileOnce(newJob(other, 20)).Status.Placement.QOS).To(Equal("test"), "another site user has its own test slot")
	})

	It("should_free_the_lane_when_the_attempt_settles", func() {
		ns := project(user+"-e", user)
		first := reconcileOnce(newJob(ns, 20))
		Expect(first.Status.Placement.QOS).To(Equal("test"))
		start, end := metav1.NewTime(time.Now().Add(-10*time.Minute)), metav1.NewTime(time.Now().Add(-time.Minute))
		zero := int32(0)
		report(first, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "1", State: "COMPLETED", ExitCode: &zero,
			StartTime: &start, EndTime: &end, Terminal: true, QOS: "test"})
		Expect(reconcileOnce(first).Status.Phase).To(Equal(hpcv1alpha1.PhaseSucceeded))
		Expect(reconcileOnce(newJob(ns, 20)).Status.Placement.QOS).To(Equal("test"))
	})

	// shareSite makes the project's site one that shares nodes, and shared turns a job into a step of a sharing run.
	shareSite := func(name string) {
		site := &hpcv1alpha1.HPCSite{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: name + "-ml", Name: "meluxina"}, site)).To(Succeed())
		site.Spec.Sharing = true
		Expect(k8sClient.Update(ctx, site)).To(Succeed())
	}

	It("should_run_every_item_of_a_serial_sweep_on_the_chosen_lane_on_a_sharing_site_F83_AC122", func() {
		name := user + "-sw"
		ns := project(name, user)
		shareSite(name)
		scope = &hpcv1alpha1.Sharing{Scope: "abcdef12"}
		item := func() *hpcv1alpha1.HPCArgoWorkflowJob { return chosen(ns, 10, "test", hpcv1alpha1.TimeLimitRunForm) }
		first := reconcileOnce(item())
		Expect([]string{first.Status.Placement.LaneAsked, first.Status.Placement.Lane, first.Status.Placement.LaneReason}).To(Equal([]string{"test", "test", ""}))
		Expect(env(first, name+"-ml")).To(HaveKeyWithValue("HPC_SHARING", "0"), "no slot manager, so no hold for guests")
		start, end := metav1.NewTime(time.Now().Add(-5*time.Minute)), metav1.NewTime(time.Now().Add(-time.Minute))
		zero := int32(0)
		// A runner made with HPC_SHARING=1 (the old code) ends its step with its site job still open for guests.
		report(first, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "1", State: "COMPLETED", ExitCode: &zero,
			StartTime: &start, EndTime: &end, Terminal: true, QOS: "test",
			HostJobOpen: env(first, name+"-ml")["HPC_SHARING"] == "1"})
		Expect(reconcileOnce(first).Status.Phase).To(Equal(hpcv1alpha1.PhaseSucceeded))
		second := reconcileOnce(item())
		Expect([]string{second.Status.Placement.LaneAsked, second.Status.Placement.Lane, second.Status.Placement.LaneReason}).To(Equal([]string{"test", "test", ""}))
	})

	It("should_fall_back_to_auto_when_an_open_auto_host_holds_the_chosen_lane_F83_AC109", func() {
		name := user + "-ho"
		ns := project(name, user)
		shareSite(name)
		scope = &hpcv1alpha1.Sharing{Scope: "abcdef12"}
		host := newJob(ns, 20)
		hosted := reconcileOnce(host)
		Expect(hosted.Status.Placement.QOS).To(Equal("test"))
		// The host's step ended, its site job is still open for guests: it holds the lane (ledger.OpenHost).
		start, end := metav1.NewTime(time.Now().Add(-5*time.Minute)), metav1.NewTime(time.Now().Add(-time.Minute))
		zero := int32(0)
		report(hosted, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "1", State: "COMPLETED", ExitCode: &zero,
			StartTime: &start, EndTime: &end, Terminal: true, QOS: "test", HostJobOpen: true})
		ended := reconcileOnce(hosted)
		Expect(ended.Status.Phase).To(Equal(hpcv1alpha1.PhaseSucceeded))
		Expect(ledger.OpenHost(ended)).To(BeTrue(), "the host's site job is still open")
		got := reconcileOnce(chosen(ns, 10, "test", hpcv1alpha1.TimeLimitRunForm))
		p := got.Status.Placement
		Expect(p.LaneAsked).To(Equal("test"))
		Expect(p.Lane).NotTo(Equal("test"))
		Expect(p.LaneReason).To(ContainSubstring(`lane "test" is full`))
	})

	It("should_show_the_class_default_and_free_the_lane_when_the_runner_reports_a_fallback", func() {
		ns := project(user+"-f", user)
		refused := reconcileOnce(newJob(ns, 20))
		Expect(refused.Status.Placement.QOS).To(Equal("test"))
		before := testutil.ToFloat64(metrics.LanePlacements.WithLabelValues("default", "", "true"))
		report(refused, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "7", State: "PENDING", QOS: "default"})
		got := reconcileOnce(refused)
		Expect(got.Status.Placement.QOS).To(Equal("default"))
		Expect(got.Status.Placement.Reservation).To(BeEmpty())
		Expect(got.Status.Placement.RefusedQOS).To(Equal("test"), "the refusal stays visible after QOS is rewritten")
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRunning))
		reconcileOnce(refused) // counted once per attempt
		Expect(testutil.ToFloat64(metrics.LanePlacements.WithLabelValues("default", "", "true")) - before).To(Equal(1.0))
		Expect(reconcileOnce(newJob(ns, 20)).Status.Placement.QOS).To(Equal("test"), "the refused job no longer holds test")
	})

	It("should_not_touch_a_placement_that_never_had_a_lane_when_the_runner_reports_its_qos", func() {
		r.LaneCandidates = nil
		ns := project(user+"-g", user)
		j := reconcileOnce(newJob(ns, 20))
		report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "9", State: "PENDING", QOS: "default"})
		Expect(reconcileOnce(j).Status.Placement.QOS).To(BeEmpty())
	})

	It("should_free_the_test_slot_when_a_host_takes_the_guest_that_held_it", func() {
		ns := project(user+"-h", user)
		guest := reconcileOnce(newJob(ns, 20))
		Expect(guest.Status.Placement.QOS).To(Equal("test"))
		report(guest, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5", State: "PENDING", QOS: "test", HostSiteJobID: "6"})
		reconcileOnce(guest)
		Expect(reconcileOnce(newJob(ns, 20)).Status.Placement.QOS).To(Equal("test"))
	})

	// The lane and the time limit from the run form (PRD-HPC-1461 D-84, F-59, AC-107 to AC-110).
	Describe("a lane and a time limit chosen in the run form", func() {
		It("should_request_the_run_form_limit_on_the_chosen_lane_and_label_the_source_run_form_AC107", func() {
			ns := project(user+"-r1", user)
			got := reconcileOnce(chosen(ns, 20, "test", hpcv1alpha1.TimeLimitRunForm))
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
			p := got.Status.Placement
			Expect(p.TimeLimitMinutes).To(Equal(int32(20)))
			Expect(p.Source).To(Equal(hpcv1alpha1.PlacementRunForm))
			Expect(p.QOS).To(Equal("test"))
			Expect([]string{p.LaneAsked, p.Lane, p.LaneReason}).To(Equal([]string{"test", "test", ""}))
			Expect(got.Status.Booking.NodeMinutes).To(Equal(int64(20)), "the booking follows the limit: 20 node-minutes")
			Expect(env(got, user+"-r1-ml")).To(HaveKeyWithValue("HPC_QOS", "test"))
		})

		It("should_keep_the_learned_or_class_limit_when_no_value_is_given_AC107", func() {
			ns := project(user+"-r2", user)
			got := reconcileOnce(chosen(ns, 10080, "", ""))
			p := got.Status.Placement
			Expect(p.TimeLimitMinutes).To(Equal(int32(2880)), "the class maximum, as before")
			Expect(p.Source).To(Equal(hpcv1alpha1.PlacementDeclared))
			Expect([]string{p.LaneAsked, p.Lane, p.LaneReason}).To(Equal([]string{"", "", ""}))
		})

		It("should_treat_auto_as_no_choice", func() {
			ns := project(user+"-r3", user)
			got := reconcileOnce(chosen(ns, 20, "auto", hpcv1alpha1.TimeLimitRunForm))
			Expect(got.Status.Placement.QOS).To(Equal("test"), "Auto picks the first eligible lane")
			Expect(got.Status.Placement.LaneAsked).To(BeEmpty())
		})

		It("should_refuse_a_lane_outside_the_candidate_list_AC108", func() {
			r.LaneCandidates = []lanes.Candidate{candidates[1]} // a production project: no test lane (D-73)
			ns := project(user+"-r4", user)
			got := reconcileOnce(chosen(ns, 20, "test", hpcv1alpha1.TimeLimitRunForm))
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRefused))
			Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonLaneNotAllowed))
			Expect(got.Status.Message).To(ContainSubstring(`lane "test" is not one this project may use`))
			Expect(got.Status.Booking).To(BeNil())
		})

		It("should_refuse_a_lane_the_time_limit_does_not_fit_AC108", func() {
			ns := project(user+"-r5", user)
			got := reconcileOnce(chosen(ns, 60, "test", hpcv1alpha1.TimeLimitRunForm)) // test allows 30
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRefused))
			Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonLaneNotAllowed))
			Expect(got.Status.Message).To(ContainSubstring(`lane "test" allows at most 30 min and the step's time limit is 60 min`))
		})

		It("should_refuse_a_lane_when_no_limit_is_given_and_the_class_maximum_does_not_fit_AC108", func() {
			ns := project(user+"-r6", user)
			got := reconcileOnce(chosen(ns, 10080, "dev", "")) // the step would ask 2880 min; dev allows 360
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRefused))
			Expect(got.Status.Message).To(ContainSubstring("allows at most 360 min"))
		})

		It("should_refuse_a_lane_the_class_does_not_allow_AC108", func() {
			ns := project(user+"-r7", user)
			site := &hpcv1alpha1.HPCSite{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: user + "-r7-ml", Name: "meluxina"}, site)).To(Succeed())
			site.Spec.Profile.Classes[0].Lanes = []string{"default", "dev"}
			Expect(k8sClient.Update(ctx, site)).To(Succeed())
			got := reconcileOnce(chosen(ns, 20, "test", hpcv1alpha1.TimeLimitRunForm))
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRefused))
			Expect(got.Status.Message).To(ContainSubstring(`lane "test" is not allowed for class "meluxina-gpu"`))
		})

		It("should_run_a_step_on_the_class_default_when_that_is_the_chosen_lane", func() {
			ns := project(user+"-r8", user)
			got := reconcileOnce(chosen(ns, 20, "default", hpcv1alpha1.TimeLimitRunForm))
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
			p := got.Status.Placement
			Expect([]string{p.QOS, p.LaneAsked, p.Lane, p.LaneReason}).To(Equal([]string{"", "default", "default", ""}))
		})

		It("should_fall_back_to_auto_and_say_so_when_the_chosen_lane_is_full_AC109", func() {
			ns := project(user+"-r9", user)
			Expect(reconcileOnce(newJob(ns, 20)).Status.Placement.QOS).To(Equal("test")) // another job holds the test slot
			got := reconcileOnce(chosen(ns, 20, "test", hpcv1alpha1.TimeLimitRunForm))
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
			p := got.Status.Placement
			Expect(p.LaneAsked).To(Equal("test"))
			Expect(p.QOS).To(Equal("dev"), "Auto takes the next eligible lane")
			Expect(p.Lane).To(Equal("dev"))
			Expect(p.LaneReason).To(ContainSubstring(`lane "test" is full`))
			Expect(p.LaneReason).To(ContainSubstring("runs under Auto"))
		})

		It("should_fall_back_to_the_class_default_when_the_reservation_has_ended_AC109", func() {
			ns := project(user+"-r10", user)
			site := &hpcv1alpha1.HPCSite{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: user + "-r10-ml", Name: "meluxina"}, site)).To(Succeed())
			past := metav1.NewTime(time.Now().Add(-time.Hour))
			site.Spec.Profile.Reservations[0].EndTime = &past
			Expect(k8sClient.Update(ctx, site)).To(Succeed())
			got := reconcileOnce(chosen(ns, 120, "dev", hpcv1alpha1.TimeLimitRunForm))
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted), "the lane is valid; only its reservation is gone")
			p := got.Status.Placement
			Expect([]string{p.LaneAsked, p.QOS, p.Lane}).To(Equal([]string{"dev", "", "default"}))
			Expect(p.LaneReason).To(ContainSubstring("no live reservation"))
		})

		It("should_show_asked_and_used_when_the_site_refuses_the_chosen_lane_AC109", func() {
			ns := project(user+"-r11", user)
			refused := reconcileOnce(chosen(ns, 20, "test", hpcv1alpha1.TimeLimitRunForm))
			Expect(refused.Status.Placement.QOS).To(Equal("test"))
			report(refused, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "7", State: "PENDING", QOS: "default"})
			p := reconcileOnce(refused).Status.Placement
			Expect([]string{p.LaneAsked, p.Lane, p.QOS, p.RefusedQOS}).To(Equal([]string{"test", "default", "default", "test"}))
			Expect(p.LaneReason).To(ContainSubstring("the site refused lane test"))
		})

		It("should_lower_a_limit_above_the_class_maximum_and_book_the_lowered_value_AC110", func() {
			ns := project(user+"-r12", user)
			got := reconcileOnce(chosen(ns, 4320, "", hpcv1alpha1.TimeLimitRunForm)) // 72 h asked, class maximum 48 h
			Expect(got.Status.Placement.TimeLimitMinutes).To(Equal(int32(2880)))
			Expect(got.Status.Booking.NodeMinutes).To(Equal(int64(2880)))
		})

		It("should_never_learn_from_a_run_form_limit_that_timed_out", func() {
			ns := project(user+"-r13", user)
			// Three earlier jobs of the step: two succeeded quickly, the last one timed out. Only a Succeeded run teaches.
			for range 3 {
				j := reconcileOnce(chosen(ns, 20, "", hpcv1alpha1.TimeLimitRunForm))
				start, end := metav1.NewTime(time.Now().Add(-10*time.Minute)), metav1.NewTime(time.Now().Add(-5*time.Minute))
				report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "1", State: "TIMEOUT", StartTime: &start, EndTime: &end,
					Terminal: true, QOS: ""})
				reconcileOnce(j)
			}
			got := reconcileOnce(chosen(ns, 2880, "", ""))
			Expect(got.Status.Placement.Source).To(Equal(hpcv1alpha1.PlacementDeclared), "three TIMEOUTs are no samples")
			Expect(got.Status.Placement.Samples).To(BeZero())
		})
		It("should_not_refuse_a_chosen_lane_at_a_later_attempt_but_run_it_under_Auto_and_say_so_D84", func() {
			ns := project(user+"-r14", user)
			j := reconcileOnce(chosen(ns, 30, "test", hpcv1alpha1.TimeLimitRunForm))
			Expect(j.Status.Placement.QOS).To(Equal("test"))
			code := hpcv1alpha1.ExitCodeContinue
			start, end := metav1.NewTime(time.Now().Add(-10*time.Minute)), metav1.NewTime(time.Now())
			report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "1", State: "FAILED", ExitCode: &code, StartTime: &start,
				EndTime: &end, Terminal: true, CheckpointRef: "lakefs://outputs-app/ckpt-1"})
			Expect(reconcileOnce(j).Status.Reason).To(Equal(hpcv1alpha1.ReasonContinuing))
			// The site now lets test run 10 minutes only: the continuation (20 min left) no longer fits it.
			site := &hpcv1alpha1.HPCSite{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: user + "-r14-ml", Name: "meluxina"}, site)).To(Succeed())
			site.Spec.Profile.QOS[1].MaxWallTimeMinutes = 10
			Expect(k8sClient.Update(ctx, site)).To(Succeed())
			got := reconcileOnce(j)
			Expect(got.Status.Attempt).To(Equal(int32(2)))
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted), "never refused after the first admission")
			p := got.Status.Placement
			Expect([]string{p.LaneAsked, p.QOS}).To(Equal([]string{"test", "dev"}))
			Expect(p.LaneReason).To(ContainSubstring(`lane "test" allows at most 10 min`))
		})

		It("should_end_a_run_form_step_that_timed_out_without_retry_or_refusal_D84", func() {
			ns := project(user+"-r15", user)
			j := reconcileOnce(chosen(ns, 20, "test", hpcv1alpha1.TimeLimitRunForm))
			start, end := metav1.NewTime(time.Now().Add(-25*time.Minute)), metav1.NewTime(time.Now().Add(-5*time.Minute))
			report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "1", State: "TIMEOUT", StartTime: &start, EndTime: &end,
				Terminal: true, QOS: "test"})
			got := reconcileOnce(j)
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
			Expect(got.Status.Reason).NotTo(Equal(hpcv1alpha1.ReasonLaneNotAllowed))
			Expect(got.Status.Placement.Source).To(Equal(hpcv1alpha1.PlacementRunForm), "no retry placement")
		})

		It("should_refuse_a_lane_for_a_job_that_names_no_step_AC108", func() {
			ns := project(user+"-r16", user)
			seq++
			j := &hpcv1alpha1.HPCArgoWorkflowJob{
				ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("lane-%d", seq), Namespace: ns},
				Spec: hpcv1alpha1.HPCArgoWorkflowJobSpec{App: "app", Context: `{"version":1}`, Class: "meluxina-gpu",
					Image: "reg.example/lane/nostep:v1", WallTimeMinutes: 20, Command: []string{"python", "train.py"}, Lane: "test",
					Env: []hpcv1alpha1.NameValue{{Name: "KAOS_LIB_SUPPORT", Value: "{}"}}},
			}
			withWorkflow(j)
			Expect(k8sClient.Create(ctx, j)).To(Succeed())
			got := reconcileOnce(j)
			Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRefused))
			Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonLaneNotAllowed))
			Expect(got.Status.Message).To(ContainSubstring("only for a step of a pipeline"))
		})
	})
})
