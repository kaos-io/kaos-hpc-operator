/*
Copyright 2026 The KAOS Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	hpcv1alpha1 "github.com/kaos-io/kaos-hpc-operator/api/v1alpha1"
	"github.com/kaos-io/kaos-hpc-operator/internal/metrics"
)

// Phase 0 (PRD-HPC-1461 F-26): the operator admits, books and settles HPCArgoWorkflowJobs. These specs drive
// the reconciler against a real API server (envtest).
var _ = Describe("HPCArgoWorkflowJob admission", func() {
	var (
		r       *HPCArgoWorkflowJobReconciler
		project string
		envNS   string
		hpcNS   string
		seq     int
	)

	newNS := func(name, proj string) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
		if proj != "" {
			ns.Labels = map[string]string{hpcv1alpha1.ProjectLabel: proj}
		}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
	}

	newSite := func(gpuHours int64, mod func(*hpcv1alpha1.HPCSite)) *hpcv1alpha1.HPCSite {
		s := &hpcv1alpha1.HPCSite{
			ObjectMeta: metav1.ObjectMeta{Name: "meluxina", Namespace: hpcNS,
				Labels: map[string]string{hpcv1alpha1.ProjectLabel: project}},
			Spec: hpcv1alpha1.HPCSiteSpec{
				Site: "meluxina",
				Profile: hpcv1alpha1.SiteProfile{Transport: hpcv1alpha1.TransportSlurmREST,
					Endpoint: "https://slurm-api.example", RESTVersion: "v0.0.44",
					Classes: []hpcv1alpha1.SiteClass{{Name: "meluxina-gpu", Partition: "gpu",
						Tier: hpcv1alpha1.TierGPU, GPUs: 1, MaxWallTimeMinutes: 2880}}},
				Identity: hpcv1alpha1.ProjectIdentity{User: "u1", Account: "p1",
					SSHKeySecretRef: hpcv1alpha1.SecretKeyRef{Name: "k", Key: "id"}},
				Budget: hpcv1alpha1.Budget{GPUNodeHours: gpuHours},
			},
		}
		if mod != nil {
			mod(s)
		}
		Expect(k8sClient.Create(ctx, s)).To(Succeed())
		return s
	}

	newJob := func(ns string, wall int32) *hpcv1alpha1.HPCArgoWorkflowJob {
		seq++
		j := &hpcv1alpha1.HPCArgoWorkflowJob{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("job-%d", seq), Namespace: ns},
			Spec:       hpcv1alpha1.HPCArgoWorkflowJobSpec{App: "app", Context: `{"version":1}`, Class: "meluxina-gpu", Image: "reg.example/img:1", WallTimeMinutes: wall},
		}
		withWorkflow(j)
		Expect(k8sClient.Create(ctx, j)).To(Succeed())
		return j
	}

	reconcileJob := func(j *hpcv1alpha1.HPCArgoWorkflowJob) (reconcile.Result, *hpcv1alpha1.HPCArgoWorkflowJob) {
		res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(j)})
		Expect(err).NotTo(HaveOccurred())
		got := &hpcv1alpha1.HPCArgoWorkflowJob{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), got)).To(Succeed())
		return res, got
	}

	report := func(j *hpcv1alpha1.HPCArgoWorkflowJob, run hpcv1alpha1.RunStatus) {
		got := &hpcv1alpha1.HPCArgoWorkflowJob{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), got)).To(Succeed())
		orig := got.DeepCopy()
		got.Status.Run = &run
		Expect(k8sClient.Status().Patch(ctx, got, client.MergeFrom(orig))).To(Succeed())
	}

	// newResumable is a step of a pipeline (serve mode): only those are continued (D-75).
	newResumable := func(ns string, wall int32) *hpcv1alpha1.HPCArgoWorkflowJob {
		seq++
		r.RunnerImage = "kaos/hpc-operator:test"
		j := &hpcv1alpha1.HPCArgoWorkflowJob{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("job-%d", seq), Namespace: ns},
			Spec:       hpcv1alpha1.HPCArgoWorkflowJobSpec{App: "app", Context: `{"version":1}`, Class: "meluxina-gpu", Image: "reg.example/img:1", WallTimeMinutes: wall, StepName: "train"},
		}
		withWorkflow(j)
		Expect(k8sClient.Create(ctx, j)).To(Succeed())
		return j
	}

	// end85 reports that the given attempt saved and exited 85 after the given minutes.
	end85 := func(j *hpcv1alpha1.HPCArgoWorkflowJob, attempt int32, minutes int, ckpt string) {
		code := hpcv1alpha1.ExitCodeContinue
		start := metav1.NewTime(time.Now().Add(-time.Duration(minutes) * time.Minute))
		endT := metav1.NewTime(time.Now())
		report(j, hpcv1alpha1.RunStatus{Attempt: attempt, SiteJobID: fmt.Sprintf("10%d", attempt), State: "FAILED",
			ExitCode: &code, StartTime: &start, EndTime: &endT, Terminal: true, CheckpointRef: ckpt})
	}

	siteStatus := func() hpcv1alpha1.HPCSiteStatus {
		s := &hpcv1alpha1.HPCSite{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "meluxina", Namespace: hpcNS}, s)).To(Succeed())
		return s.Status
	}

	BeforeEach(func() {
		seq = 0
		project = fmt.Sprintf("proj%d", time.Now().UnixNano()%1_000_000_000)
		envNS, hpcNS = project+"-train", project+"-hpc"
		newNS(envNS, project)
		newNS(hpcNS, project)
		r = &HPCArgoWorkflowJobReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
	})

	It("publishes a new site's ledger before any job runs (F-30)", func() {
		newSite(10, nil)
		site := &hpcv1alpha1.HPCSite{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "meluxina", Namespace: hpcNS}, site)).To(Succeed())
		res, err := (&HPCSiteReconciler{Client: k8sClient, Jobs: r}).Reconcile(ctx,
			reconcile.Request{NamespacedName: client.ObjectKeyFromObject(site)})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(LedgerResync))
		st := siteStatus()
		Expect(st.GPU).NotTo(BeNil())
		Expect(st.GPU.LeftNodeMinutes).To(Equal(int64(600)))
		Expect(st.GPU.BookedNodeMinutes).To(BeZero())
		Expect(st.ActiveJobs).To(BeZero())
		Expect(st.PeriodStart).NotTo(BeNil())
		Expect(st.CountedFrom).NotTo(BeNil())
	})

	It("keeps the storage report the project's snapshot job patched into status when it publishes the ledger", func() {
		newSite(10, nil)
		site := &hpcv1alpha1.HPCSite{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "meluxina", Namespace: hpcNS}, site)).To(Succeed())
		// What the snapshot job sends: a merge patch of status.storage only.
		patch := `{"status":{"storage":{"spaceUsed":92580000000,"spaceLimit":2147483648000,"filesUsed":12510,` +
			`"filesLimit":1000000,"observedAt":"2026-11-07T18:00:00Z","measuredAt":"2026-11-07T17:30:00Z",` +
			`"byCategory":[{"name":"datasets","space":50,"files":9},{"name":"other","space":42,"files":3,"partial":true}]}}}`
		Expect(k8sClient.Status().Patch(ctx, site, client.RawPatch(types.MergePatchType, []byte(patch)))).To(Succeed())
		_, got := reconcileJob(newJob(envNS, 240)) // publishes the ledger with its own merge patch
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
		st := siteStatus()
		Expect(st.ActiveJobs).To(Equal(int32(1)))
		Expect(st.Storage).NotTo(BeNil())
		Expect(st.Storage.SpaceUsed).To(Equal(int64(92580000000)))
		Expect(st.Storage.FilesLimit).To(Equal(int64(1000000)))
		Expect(st.Storage.ByCategory).To(HaveLen(2))
		Expect(st.Storage.ByCategory[1].Partial).To(BeTrue())
		Expect(st.Storage.ObservedAt).NotTo(BeNil())
	})

	It("admits a job that fits and books nodes x wall time", func() {
		newSite(10, nil)
		_, got := reconcileJob(newJob(envNS, 240))
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
		Expect(got.Status.Booking).NotTo(BeNil())
		Expect(got.Status.Booking.NodeMinutes).To(Equal(int64(240)))
		Expect(got.Status.Booking.SiteNamespace).To(Equal(hpcNS))
		st := siteStatus()
		Expect(st.GPU.BookedNodeMinutes).To(Equal(int64(240)))
		Expect(st.GPU.LeftNodeMinutes).To(Equal(int64(360)))
		Expect(st.ActiveJobs).To(Equal(int32(1)))
		Expect(st.QueuedJobs).To(Equal(int32(1))) // admitted, not started at the site
		Expect(st.RunningJobs).To(BeZero())
	})

	It("never overbooks: of five 4-hour jobs on a 10-hour share, two are admitted and three wait", func() {
		newSite(10, nil)
		var phases []hpcv1alpha1.Phase
		for range 5 {
			_, got := reconcileJob(newJob(envNS, 240))
			phases = append(phases, got.Status.Phase)
		}
		Expect(phases).To(Equal([]hpcv1alpha1.Phase{hpcv1alpha1.PhaseAdmitted, hpcv1alpha1.PhaseAdmitted,
			hpcv1alpha1.PhaseWaiting, hpcv1alpha1.PhaseWaiting, hpcv1alpha1.PhaseWaiting}))
		Expect(siteStatus().GPU.BookedNodeMinutes).To(Equal(int64(480)))
	})

	// PRD-HPC-1461 D-10..D-13, AC-21: the project's own share, bounded by what the site reports left.
	shareOf := func(share, siteLeft int64) func(*hpcv1alpha1.HPCSite) {
		return func(s *hpcv1alpha1.HPCSite) {
			at := metav1.NewTime(time.Now())
			s.Spec.Budget = hpcv1alpha1.Budget{Source: hpcv1alpha1.BudgetSourceShare, GPUNodeHours: share,
				SiteLeft: &hpcv1alpha1.SiteLeft{GPUNodeHours: siteLeft, ObservedAt: &at}}
		}
	}

	It("share budget: never overbooks the share, five 4-hour jobs on a 10-hour share bounded by a larger site remainder", func() {
		newSite(0, shareOf(10, 100))
		var phases []hpcv1alpha1.Phase
		for range 5 {
			_, got := reconcileJob(newJob(envNS, 240))
			phases = append(phases, got.Status.Phase)
		}
		Expect(phases).To(Equal([]hpcv1alpha1.Phase{hpcv1alpha1.PhaseAdmitted, hpcv1alpha1.PhaseAdmitted,
			hpcv1alpha1.PhaseWaiting, hpcv1alpha1.PhaseWaiting, hpcv1alpha1.PhaseWaiting}))
		Expect(siteStatus().GPU.BookedNodeMinutes).To(Equal(int64(480)))
		Expect(siteStatus().GPU.LeftNodeMinutes).To(Equal(int64(120)))
	})

	It("share budget: the site remainder below the share is the limit (min of share left and site left)", func() {
		newSite(0, shareOf(10, 3)) // 180 node-minutes at the site
		_, got := reconcileJob(newJob(envNS, 240))
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRefused))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonSiteLimit), "the site's remainder binds (AC-23)")
		_, got = reconcileJob(newJob(envNS, 120))
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
		_, got = reconcileJob(newJob(envNS, 120)) // fits the site's 180 only once the first settles
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseWaiting))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonWaitingForBudget))
		Expect(siteStatus().GPU.LeftNodeMinutes).To(Equal(int64(60)))
	})

	It("share budget: a project with no site figure is limited by its share alone, and block refuses at the limit", func() {
		newSite(1, nil) // source share is the default, 60 node-minutes
		_, got := reconcileJob(newJob(envNS, 120))
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRefused))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonBudgetBlocked))
	})

	It("admits a waiting job once a running job settles below its booking", func() {
		newSite(5, nil) // 300 node-minutes
		first := newJob(envNS, 240)
		_, got := reconcileJob(first)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
		second := newJob(envNS, 120)
		res, got := reconcileJob(second)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseWaiting))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonWaitingForBudget))
		Expect(res.RequeueAfter).To(Equal(WaitingResync))

		start := metav1.NewTime(time.Now().Add(-30 * time.Minute))
		end := metav1.NewTime(time.Now())
		zero := int32(0)
		report(first, hpcv1alpha1.RunStatus{SiteJobID: "100", State: "COMPLETED", ExitCode: &zero,
			StartTime: &start, EndTime: &end, Terminal: true})
		_, got = reconcileJob(first)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseSucceeded))
		Expect(*got.Status.SettledNodeMinutes).To(Equal(int64(30)))

		_, got = reconcileJob(second)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
		st := siteStatus()
		Expect(st.GPU.UsedNodeMinutes).To(Equal(int64(30)))
		Expect(st.GPU.BookedNodeMinutes).To(Equal(int64(120)))
	})

	It("never settles a negative or absurd attempt: the live node-sharing garbage (2026-11-06)", func() {
		newSite(100, nil)
		guest := newJob(envNS, 60)
		host := newJob(envNS, 60)
		reconcileJob(guest)
		reconcileJob(host)
		noVal := metav1.NewTime(time.Date(2106, 2, 7, 6, 28, 14, 0, time.UTC)) // Slurm NO_VAL seconds
		gEnd := metav1.NewTime(time.Now())
		zero := int32(0)
		report(guest, hpcv1alpha1.RunStatus{SiteJobID: "5427315", State: "CANCELLED", ExitCode: &zero,
			StartTime: &noVal, EndTime: &gEnd, Terminal: true})
		hStart := metav1.NewTime(time.Now().Add(-4 * time.Minute))
		report(host, hpcv1alpha1.RunStatus{SiteJobID: "5427313", State: "COMPLETED", ExitCode: &zero,
			StartTime: &hStart, Terminal: true}) // no endTime
		_, got := reconcileJob(guest)
		Expect(*got.Status.SettledNodeMinutes).To(BeZero(), "a never-started guest settles 0, not -41683737")
		_, got = reconcileJob(host)
		Expect(*got.Status.SettledNodeMinutes).To(BeNumerically("~", 4, 1), "a host without endTime settles up to now")
		Expect(siteStatus().GPU.UsedNodeMinutes).To(BeNumerically("~", 4, 1))
	})

	It("settles a failed host whose terminal report carries no start from its booking, never 0 (live 2026-11-08, site job 5435560)", func() {
		newSite(100, nil)
		j := newJob(envNS, 60)
		reconcileJob(j)
		one := int32(1)
		end := metav1.NewTime(time.Now().Add(11 * time.Minute)) // the booking is made now: ~11 minutes of node
		report(j, hpcv1alpha1.RunStatus{SiteJobID: "5435560", State: "FAILED", ExitCode: &one, EndTime: &end, Terminal: true})
		_, got := reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		Expect(*got.Status.SettledNodeMinutes).To(BeNumerically("~", 11, 1), "a failed attempt that ran is never settled 0")
		Expect(siteStatus().GPU.UsedNodeMinutes).To(BeNumerically("~", 11, 1))
	})

	It("settles a failed non-host from the site's own start and end", func() {
		newSite(100, nil)
		j := newJob(envNS, 60)
		reconcileJob(j)
		one := int32(1)
		start := metav1.NewTime(time.Now().Add(-10 * time.Minute))
		end := metav1.NewTime(time.Now())
		report(j, hpcv1alpha1.RunStatus{SiteJobID: "5435561", State: "FAILED", ExitCode: &one, StartTime: &start, EndTime: &end, Terminal: true})
		_, got := reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		Expect(*got.Status.SettledNodeMinutes).To(Equal(int64(10)))
	})

	It("settles a failed attempt with neither start nor end up to now, capped by its booking", func() {
		newSite(100, nil)
		j := newJob(envNS, 60)
		_, booked := reconcileJob(j)
		old := booked.DeepCopy()
		booked.Status.Booking.At = metav1.NewTime(time.Now().Add(-90 * time.Minute))
		Expect(k8sClient.Status().Patch(ctx, booked, client.MergeFrom(old))).To(Succeed())
		one := int32(1)
		report(j, hpcv1alpha1.RunStatus{SiteJobID: "5435562", State: "FAILED", ExitCode: &one, Terminal: true})
		_, got := reconcileJob(j)
		Expect(*got.Status.SettledNodeMinutes).To(Equal(int64(60)), "90 minutes since the booking, but only 60 were booked")
	})

	It("still settles a cancelled attempt that never started 0", func() {
		newSite(100, nil)
		j := newJob(envNS, 60)
		reconcileJob(j)
		zero := int32(0)
		end := metav1.NewTime(time.Now())
		report(j, hpcv1alpha1.RunStatus{SiteJobID: "5435563", State: "CANCELLED", ExitCode: &zero, EndTime: &end, Terminal: true})
		_, got := reconcileJob(j)
		Expect(*got.Status.SettledNodeMinutes).To(BeZero())
	})

	It("waits at the concurrency limit and is never refused for it (D-49)", func() {
		newSite(100, func(s *hpcv1alpha1.HPCSite) { s.Spec.Limits.MaxConcurrentJobs = 1 })
		_, got := reconcileJob(newJob(envNS, 60))
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
		_, got = reconcileJob(newJob(envNS, 60))
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseWaiting))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonConcurrencyLimit))
	})

	It("refuses a job whose namespace belongs to no project", func() {
		ns := project + "-stray"
		newNS(ns, "")
		_, got := reconcileJob(newJob(ns, 60))
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRefused))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonNoProject))
	})

	It("refuses a job of a project with no site for its class", func() {
		_, got := reconcileJob(newJob(envNS, 60))
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRefused))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonNoSite))
	})

	It("moves to Running when the submitter reports the site job", func() {
		newSite(10, nil)
		j := newJob(envNS, 60)
		reconcileJob(j)
		report(j, hpcv1alpha1.RunStatus{SiteJobID: "5425070", State: "PENDING"})
		_, got := reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRunning))
		Expect(got.Status.Run.SiteJobID).To(Equal("5425070"), "the operator never overwrites status.run")
	})

	It("charges a guest on a shared node nothing: its host's booking covers the node (D-26)", func() {
		newSite(10, nil)
		j := newJob(envNS, 60)
		reconcileJob(j)
		slot := int32(2)
		report(j, hpcv1alpha1.RunStatus{SiteJobID: "5425072", State: "PENDING", HostSiteJobID: "5425070", Slot: &slot})
		_, got := reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRunning))
		Expect(siteStatus().GPU.BookedNodeMinutes).To(BeZero())
	})

	It("continues a resumable step under the same HPCArgoWorkflowJob: settled, re-admitted, re-booked, resume info set", func() {
		newSite(10, nil)
		j := newResumable(envNS, 60)
		_, got := reconcileJob(j)
		Expect(got.Status.Attempt).To(Equal(int32(1)))
		Expect(got.Status.Site).NotTo(BeNil())
		bookedAt := got.Status.Booking.At
		end85(j, 1, 50, "lakefs://outputs-app/ckpt-commit-1")

		res, got := reconcileJob(j)
		Expect(res.RequeueAfter).To(Equal(ContinueResync), "the next attempt is judged at once")
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhasePending))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonContinuing))
		Expect(got.Status.Attempt).To(Equal(int32(2)))
		Expect(got.Status.Continuations).To(Equal(int32(1)))
		Expect(got.Status.Resume).To(Equal(&hpcv1alpha1.ResumeInfo{CheckpointRef: "lakefs://outputs-app/ckpt-commit-1", FromAttempt: 1}))
		Expect(got.Status.Booking).To(BeNil())
		Expect(got.Status.Attempts).To(HaveLen(1))
		Expect(got.Status.Attempts[0].Outcome).To(Equal("Continued"))
		// PRD 2649 AC-120: what this job waited and ran stays known after its booking and its run are gone.
		Expect(got.Status.Attempts[0].BookedAt).To(HaveValue(Equal(bookedAt)))
		Expect(got.Status.Attempts[0].StartTime).To(Equal(got.Status.Run.StartTime))
		Expect(got.Status.Attempts[0].StepEndTime).To(Equal(got.Status.Run.EndTime))

		_, got = reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted), "the continuation is admitted like a new step")
		Expect(got.Status.Booking.NodeMinutes).To(Equal(int64(10)), "what is left of the cap of 60")
		st := siteStatus()
		Expect(st.GPU.UsedNodeMinutes).To(Equal(int64(50)))
		Expect(st.GPU.BookedNodeMinutes).To(Equal(int64(10)))

		// The runner's late report of attempt 1 is ignored once attempt 2 is the current one.
		_, got = reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))

		zero := int32(0)
		start := metav1.NewTime(time.Now().Add(-20 * time.Minute))
		endT := metav1.NewTime(time.Now())
		report(j, hpcv1alpha1.RunStatus{Attempt: 2, SiteJobID: "102", State: "COMPLETED", ExitCode: &zero,
			StartTime: &start, EndTime: &endT, Terminal: true})
		_, got = reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseSucceeded))
		Expect(*got.Status.SettledNodeMinutes).To(Equal(int64(70)), "50 + 20 over both attempts")
		Expect(got.Status.Attempts).To(HaveLen(2))
	})

	// AC-73 (reverses D-44's gate): a resumable step may be a guest on a host's node. A guest that checkpoints
	// and exits 85 is continued like a step alone, and holds no node of its own: it settles 0.
	It("continues a resumable guest that exited 85 on a shared node, settled 0, not failed", func() {
		newSite(10, nil)
		j := newResumable(envNS, 60)
		_, got := reconcileJob(j)
		Expect(got.Status.Site).NotTo(BeNil())
		code := hpcv1alpha1.ExitCodeContinue
		start := metav1.NewTime(time.Now().Add(-50 * time.Minute))
		endT := metav1.NewTime(time.Now())
		slot := int32(1)
		report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5439977", HostSiteJobID: "5439966", Slot: &slot, State: "FAILED",
			ExitCode: &code, StartTime: &start, EndTime: &endT, Terminal: true, CheckpointRef: "lakefs://outputs-app/ckpt-commit-1"})

		res, got := reconcileJob(j)
		Expect(res.RequeueAfter).To(Equal(ContinueResync))
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhasePending))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonContinuing))
		Expect(got.Status.Continuations).To(Equal(int32(1)))
		Expect(got.Status.Resume.CheckpointRef).To(Equal("lakefs://outputs-app/ckpt-commit-1"))
		Expect(got.Status.Attempts).To(HaveLen(1))
		Expect(got.Status.Attempts[0].Outcome).To(Equal("Continued"))
		Expect(got.Status.Attempts[0].SettledNodeMinutes).To(Equal(int64(0)), "a guest holds no node of its own: its host's booking is the charge")
		Expect(got.Status.Booking).To(BeNil())
		Expect(siteStatus().GPU.UsedNodeMinutes).To(Equal(int64(0)))

		// The continuation is admitted and booked like a new step; it may itself be a host or a guest.
		_, got = reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
		Expect(got.Status.Booking).NotTo(BeNil())
	})

	It("does not continue without a staged-out checkpoint: Timeout, checkpoint upload incomplete (T-19)", func() {
		newSite(10, nil)
		j := newResumable(envNS, 60)
		reconcileJob(j)
		end85(j, 1, 55, "")
		_, got := reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonCheckpointMissing))
		Expect(got.Status.Message).To(ContainSubstring("checkpoint not saved"))
	})

	It("ends a step when its jobs together have used the platform's cap, with no count of continuations", func() {
		newSite(100, nil)
		j := newResumable(envNS, 60)
		reconcileJob(j)
		end85(j, 1, 50, "c1")
		reconcileJob(j) // continuing
		reconcileJob(j) // admitted as attempt 2, for what is left of the cap
		end85(j, 2, 50, "c2")
		_, got := reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonWallTimeReached))
		Expect(got.Status.Message).To(ContainSubstring("it reached the platform's cap of 1 h"))
	})

	// D-75: the cap counts the time each job ran, whoever pays for the node. A guest is billed 0 (its host pays,
	// D-26), so a step continued as a guest every time would otherwise never reach its cap.
	It("ends a step continued as a guest every time at the platform's cap, and bills the guest nothing", func() {
		newSite(100, nil)
		j := newResumable(envNS, 60)
		reconcileJob(j)
		guest85 := func(attempt int32, progress int64) {
			code, slot := hpcv1alpha1.ExitCodeContinue, int32(1)
			start, endT := metav1.NewTime(time.Now().Add(-25*time.Minute)), metav1.NewTime(time.Now())
			report(j, hpcv1alpha1.RunStatus{Attempt: attempt, SiteJobID: fmt.Sprintf("20%d", attempt), HostSiteJobID: "9000",
				Slot: &slot, State: "FAILED", ExitCode: &code, StartTime: &start, EndTime: &endT, Terminal: true,
				CheckpointRef: fmt.Sprintf("c%d", attempt), Checkpoint: &hpcv1alpha1.CheckpointInfo{ProgressValues: []int64{progress}}})
		}
		guest85(1, 1)
		reconcileJob(j) // continuing
		reconcileJob(j) // admitted as attempt 2
		guest85(2, 2)
		_, got := reconcileJob(j)
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonContinuing), "50 of 60 minutes: one more job")
		_, got = reconcileJob(j)
		Expect(got.Status.Placement.TimeLimitMinutes).To(Equal(int32(10)), "the third job gets what is left of the cap")
		guest85(3, 3)
		_, got = reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed), got.Status.Message)
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonWallTimeReached))
		Expect(got.Status.Message).To(ContainSubstring("it reached the platform's cap of 1 h (3 jobs)"))
		Expect(got.Status.Attempts).To(HaveLen(3))
		for _, a := range got.Status.Attempts {
			Expect(a.SettledNodeMinutes).To(BeZero(), "a guest holds no node of its own: its host's booking is the charge")
			Expect(a.WallMinutes).To(Equal(int64(25)), "the time it ran counts toward the cap")
		}
		Expect(*got.Status.SettledNodeMinutes).To(BeZero())
		Expect(siteStatus().GPU.UsedNodeMinutes).To(BeZero())
	})

	It("refuses a continuation the share can no longer cover, like a new step (block, A4)", func() {
		newSite(1, nil) // 60 node-minutes
		j := newResumable(envNS, 60)
		reconcileJob(j)
		end85(j, 1, 50, "c1")
		reconcileJob(j)            // continuing
		other := newJob(envNS, 10) // takes the 10 minutes the first job left, and uses them
		_, got := reconcileJob(other)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted), got.Status.Message)
		zero := int32(0)
		start, endT := metav1.NewTime(time.Now().Add(-10*time.Minute)), metav1.NewTime(time.Now())
		report(other, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "77", State: "COMPLETED", ExitCode: &zero,
			StartTime: &start, EndTime: &endT, Terminal: true})
		_, got = reconcileJob(other)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseSucceeded))
		_, got = reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseRefused), got.Status.Message)
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonBudgetBlocked))
	})

	It("ends a step that is not resumable at its wall time", func() {
		newSite(10, nil)
		j := newJob(envNS, 60)
		reconcileJob(j)
		start := metav1.NewTime(time.Now().Add(-60 * time.Minute))
		endT := metav1.NewTime(time.Now())
		report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "1", State: "TIMEOUT", StartTime: &start, EndTime: &endT, Terminal: true})
		_, got := reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonWallTimeReached))
	})

	It("ends a step the idle watchdog stopped as Failed/Idle: event, metric, node-minutes saved (D-72)", func() {
		newSite(10, nil)
		rec := record.NewFakeRecorder(10)
		r.Recorder = rec
		j := newJob(envNS, 240)
		reconcileJob(j)
		before := testutil.ToFloat64(metrics.IdleKills.WithLabelValues(string(hpcv1alpha1.TierGPU), project))
		code := hpcv1alpha1.ExitCodeIdle
		start := metav1.NewTime(time.Now().Add(-30 * time.Minute))
		endT := metav1.NewTime(time.Now())
		report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "1", State: "FAILED", ExitCode: &code,
			StartTime: &start, EndTime: &endT, Terminal: true, LastLog: "epoch 3 done\nwaiting for rank 1"})
		_, got := reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonIdle))
		Expect(got.Status.Message).To(ContainSubstring("waiting for rank 1"))
		Expect(got.Status.Attempts).To(HaveLen(1))
		Expect(got.Status.Attempts[0].Outcome).To(Equal(hpcv1alpha1.ReasonIdle))
		Expect(got.Status.Attempts[0].NodeMinutesSaved).To(HaveValue(Equal(int64(210))))
		Expect(rec.Events).To(Receive(And(ContainSubstring("Warning Idle"), ContainSubstring("waiting for rank 1"))))
		Expect(testutil.ToFloat64(metrics.IdleKills.WithLabelValues(string(hpcv1alpha1.TierGPU), project))).To(Equal(before + 1))
		// Reconciling the ended job again counts nothing twice.
		reconcileJob(j)
		Expect(testutil.ToFloat64(metrics.IdleKills.WithLabelValues(string(hpcv1alpha1.TierGPU), project))).To(Equal(before + 1))
	})

	It("saves no node-minutes for an idle guest on a shared node", func() {
		newSite(10, nil)
		j := newJob(envNS, 240)
		reconcileJob(j)
		code := hpcv1alpha1.ExitCodeIdle
		start := metav1.NewTime(time.Now().Add(-30 * time.Minute))
		endT := metav1.NewTime(time.Now())
		report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "1", HostSiteJobID: "9", State: "FAILED", ExitCode: &code,
			StartTime: &start, EndTime: &endT, Terminal: true})
		_, got := reconcileJob(j)
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonIdle))
		Expect(got.Status.Attempts[0].NodeMinutesSaved).To(HaveValue(Equal(int64(0))))
	})

	// hostEnded reports a shared-node host whose step ended 1 minute after its start.
	hostEnded := func(j *hpcv1alpha1.HPCArgoWorkflowJob, start time.Time) {
		st, en := metav1.NewTime(start), metav1.NewTime(start.Add(time.Minute))
		report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5430776", State: "COMPLETED", Terminal: true,
			StartTime: &st, EndTime: &en})
	}

	It("settles a host from its Slurm job's end when that is reported after its step (idempotently)", func() {
		newSite(10, nil)
		j := newJob(envNS, 240)
		reconcileJob(j)
		start := time.Now().Add(-10 * time.Minute)
		hostEnded(j, start)
		_, got := reconcileJob(j)
		Expect(got.Status.Attempts).To(HaveLen(1))
		Expect(got.Status.Attempts[0].SettledNodeMinutes).To(Equal(int64(1)), "the step's own end")
		before := testutil.ToFloat64(metrics.NodeMinutesSettled.WithLabelValues(string(hpcv1alpha1.TierGPU), project))

		// The runner follows the host job to its end, 2 minutes after the step's: 3 minutes in all.
		st, en := metav1.NewTime(start), metav1.NewTime(start.Add(3*time.Minute))
		report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5430776", State: "COMPLETED", Terminal: true,
			StartTime: &st, EndTime: &en})
		for range 3 { // the same report seen again changes nothing
			_, got = reconcileJob(j)
		}
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseSucceeded))
		Expect(got.Status.Attempts).To(HaveLen(1))
		Expect(got.Status.Attempts[0].SettledNodeMinutes).To(Equal(int64(3)))
		Expect(got.Status.Attempts[0].EndTime.Unix()).To(Equal(en.Unix()))
		Expect(got.Status.SettledNodeMinutes).To(HaveValue(Equal(int64(3))))
		Expect(testutil.ToFloat64(metrics.NodeMinutesSettled.WithLabelValues(string(hpcv1alpha1.TierGPU), project))).
			To(Equal(before + 2))
	})

	It("never lowers a host's settlement and ignores an implausible late end (NO_VAL)", func() {
		newSite(10, nil)
		j := newJob(envNS, 240)
		reconcileJob(j)
		start := time.Now().Add(-10 * time.Minute)
		hostEnded(j, start)
		reconcileJob(j)
		st := metav1.NewTime(start)
		for _, end := range []time.Time{start.Add(30 * time.Second), time.Unix(4294967294, 0)} {
			en := metav1.NewTime(end)
			report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5430776", State: "COMPLETED", Terminal: true,
				StartTime: &st, EndTime: &en})
			_, got := reconcileJob(j)
			Expect(got.Status.Attempts[0].SettledNodeMinutes).To(Equal(int64(1)))
		}
	})

	// Live 2026-11-10 (job 5442274): a step the slot manager stopped (GPUViolation) must end Failed, not Succeeded.
	It("fails a step the slot manager stopped (exit 137 on a shared node), settled by its own run, not Succeeded", func() {
		newSite(10, nil)
		j := newJob(envNS, 60)
		reconcileJob(j)
		code := int32(137)
		start := metav1.NewTime(time.Now().Add(-10 * time.Minute))
		endT := metav1.NewTime(time.Now())
		report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5442274", State: "FAILED", ExitCode: &code,
			StartTime: &start, EndTime: &endT, Terminal: true})
		_, got := reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		Expect(got.Status.Reason).To(Equal("SiteFAILED"))
		Expect(got.Status.Attempts[0].Outcome).To(Equal("SiteFAILED"))
	})

	// Live 2026-11-11 (guest 5447505): the runner reports exit 240 for a step stopped for GPUViolation.
	It("ends a step stopped for using another step's GPU Failed with reason GPUViolation", func() {
		newSite(10, nil)
		j := newJob(envNS, 60)
		reconcileJob(j)
		code := hpcv1alpha1.ExitCodeGPUViolation
		start := metav1.NewTime(time.Now().Add(-10 * time.Minute))
		endT := metav1.NewTime(time.Now())
		report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5447505", HostSiteJobID: "5447506", State: "FAILED",
			ExitCode: &code, StartTime: &start, EndTime: &endT, Terminal: true})
		_, got := reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonGPUViolation))
		Expect(got.Status.Attempts[0].Outcome).To(Equal(hpcv1alpha1.ReasonGPUViolation))
		Expect(got.Status.Attempts[0].SettledNodeMinutes).To(Equal(int64(0)))
	})

	It("ends a step stopped for memory Failed/MemoryLimit with a message that says memory", func() {
		newSite(10, nil)
		j := newJob(envNS, 60)
		reconcileJob(j)
		code := hpcv1alpha1.ExitCodeMemoryLimit
		start := metav1.NewTime(time.Now().Add(-10 * time.Minute))
		endT := metav1.NewTime(time.Now())
		report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5447505", HostSiteJobID: "5447506", State: "FAILED",
			ExitCode: &code, StartTime: &start, EndTime: &endT, Terminal: true})
		_, got := reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseFailed))
		Expect(got.Status.Reason).To(Equal(hpcv1alpha1.ReasonMemoryLimit))
		Expect(got.Status.Attempts[0].Outcome).To(Equal(hpcv1alpha1.ReasonMemoryLimit))
		Expect(got.Status.Message).To(ContainSubstring("memory"))
		Expect(got.Status.Message).To(ContainSubstring("Use less memory"))
	})

	It("keeps a guest at zero when a later end is reported", func() {
		newSite(10, nil)
		j := newJob(envNS, 240)
		reconcileJob(j)
		start := time.Now().Add(-10 * time.Minute)
		st, en := metav1.NewTime(start), metav1.NewTime(start.Add(time.Minute))
		report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5430777", HostSiteJobID: "5430776", State: "COMPLETED",
			Terminal: true, StartTime: &st, EndTime: &en})
		reconcileJob(j)
		en = metav1.NewTime(start.Add(3 * time.Minute))
		report(j, hpcv1alpha1.RunStatus{Attempt: 1, SiteJobID: "5430777", HostSiteJobID: "5430776", State: "COMPLETED",
			Terminal: true, StartTime: &st, EndTime: &en})
		_, got := reconcileJob(j)
		Expect(got.Status.Attempts[0].SettledNodeMinutes).To(Equal(int64(0)))
		Expect(got.Status.SettledNodeMinutes).To(HaveValue(Equal(int64(0))))
	})

	It("defaults idleTimeoutMinutes to 20 and keeps an explicit 0 (watchdog off)", func() {
		newSite(10, nil)
		j := newJob(envNS, 60)
		Expect(j.Spec.IdleTimeoutMinutes).To(HaveValue(Equal(int32(20))))
		Expect(j.EffectiveIdleTimeoutMinutes()).To(Equal(int32(20)))
		seq++
		off := &hpcv1alpha1.HPCArgoWorkflowJob{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("job-%d", seq), Namespace: envNS},
			Spec: hpcv1alpha1.HPCArgoWorkflowJobSpec{App: "app", Context: `{"version":1}`, Class: "meluxina-gpu", Image: "reg.example/img:1", WallTimeMinutes: 60,
				IdleTimeoutMinutes: ptr.To(int32(0))},
		}
		Expect(k8sClient.Create(ctx, off)).To(Succeed())
		Expect(off.Spec.IdleTimeoutMinutes).To(HaveValue(Equal(int32(0))))
		Expect(off.EffectiveIdleTimeoutMinutes()).To(Equal(int32(0)))
	})

	It("ignores a report without an attempt number once the job has continued", func() {
		newSite(10, nil)
		j := newResumable(envNS, 60)
		reconcileJob(j)
		end85(j, 1, 50, "c1")
		reconcileJob(j) // continuing
		reconcileJob(j) // attempt 2 admitted
		code := hpcv1alpha1.ExitCodeContinue
		start := metav1.NewTime(time.Now().Add(-50 * time.Minute))
		endT := metav1.NewTime(time.Now())
		report(j, hpcv1alpha1.RunStatus{SiteJobID: "101", State: "FAILED", ExitCode: &code,
			StartTime: &start, EndTime: &endT, Terminal: true, CheckpointRef: "c1"}) // no attempt number
		_, got := reconcileJob(j)
		Expect(got.Status.Phase).To(Equal(hpcv1alpha1.PhaseAdmitted))
		Expect(got.Status.Attempts).To(HaveLen(1))
	})

	It("is idempotent: reconciling the same state again records nothing twice", func() {
		newSite(10, nil)
		j := newResumable(envNS, 60)
		reconcileJob(j)
		end85(j, 1, 50, "c1")
		reconcileJob(j)
		for range 3 {
			reconcileJob(j)
		}
		_, got := reconcileJob(j)
		Expect(got.Status.Attempts).To(HaveLen(1))
		Expect(got.Status.Continuations).To(Equal(int32(1)))
		Expect(got.Status.Attempt).To(Equal(int32(2)))
		Expect(siteStatus().GPU.BookedNodeMinutes).To(Equal(int64(10)), "one booking for attempt 2, not one per reconcile")
	})

	It("fails a decision made on a stale copy of the job instead of applying it (optimistic lock)", func() {
		site := newSite(10, nil)
		j := newResumable(envNS, 60)
		reconcileJob(j)
		end85(j, 1, 50, "c1")
		stale := &hpcv1alpha1.HPCArgoWorkflowJob{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), stale)).To(Succeed())
		reconcileJob(j) // the real decision: continuing, attempt 2
		_, err := r.endAttempt(ctx, stale, site)
		Expect(err).To(HaveOccurred(), "the stale write must conflict")
		got := &hpcv1alpha1.HPCArgoWorkflowJob{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), got)).To(Succeed())
		Expect(got.Status.Attempts).To(HaveLen(1))
		Expect(got.Status.Continuations).To(Equal(int32(1)))
	})

	It("never overbooks when its own bookings are not visible yet (a lagging cache)", func() {
		newSite(10, nil)
		lag := &laggingClient{Client: k8sClient}
		r.Client = lag
		var admitted int
		for range 5 {
			j := newJob(envNS, 240)
			lag.freeze = true // list calls keep returning the jobs as they were before our writes
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(j)})
			Expect(err).NotTo(HaveOccurred())
			got := &hpcv1alpha1.HPCArgoWorkflowJob{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), got)).To(Succeed())
			if got.Status.Phase == hpcv1alpha1.PhaseAdmitted {
				admitted++
			}
		}
		Expect(admitted).To(Equal(2), "600 node-minutes hold two 240-minute jobs, whatever the cache shows")
	})

	It("rejects a change to a job's spec (CEL)", func() {
		j := newJob(envNS, 60)
		j.Spec.WallTimeMinutes = 90
		Expect(k8sClient.Update(ctx, j)).NotTo(Succeed())
	})
})

// laggingClient answers List for HPCArgoWorkflowJobs with the jobs' state from before this test's own admission
// writes, the way an informer cache can lag behind the controller's writes.
type laggingClient struct {
	client.Client
	freeze bool
}

func (c *laggingClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	if jobs, ok := list.(*hpcv1alpha1.HPCArgoWorkflowJobList); ok && c.freeze {
		for i := range jobs.Items {
			jobs.Items[i].Status = hpcv1alpha1.HPCArgoWorkflowJobStatus{} // no booking visible yet
		}
	}
	return nil
}
