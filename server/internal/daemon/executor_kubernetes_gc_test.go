package daemon

import (
	"context"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestKubernetesSessionPVCUpdatesLastUsed(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	fixture.executor.now = func() time.Time { return now }
	sessionKey := validAttemptEnvelope().SessionKey
	if err := fixture.executor.ensureSessionPVC(context.Background(), sessionKey); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Hour)
	if err := fixture.executor.ensureSessionPVC(context.Background(), sessionKey); err != nil {
		t.Fatal(err)
	}
	pvc, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), kubernetesSessionPVCName(sessionKey), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := pvc.Annotations[kubernetesSessionLastUsedAnnotation]; got != now.Format(time.RFC3339Nano) {
		t.Fatalf("last used = %q, want %q", got, now.Format(time.RFC3339Nano))
	}
}

func TestKubernetesSessionGCDeletesOnlyExpiredIdlePVC(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	fixture.executor.now = func() time.Time { return now }
	expired := fixture.executor.buildSessionPVC("workspace/agent/issue:expired")
	expired.CreationTimestamp = metav1.NewTime(now.Add(-48 * time.Hour))
	expired.Annotations[kubernetesSessionLastUsedAnnotation] = now.Add(-25 * time.Hour).Format(time.RFC3339Nano)
	fresh := fixture.executor.buildSessionPVC("workspace/agent/issue:fresh")
	fresh.CreationTimestamp = metav1.NewTime(now.Add(-48 * time.Hour))
	fresh.Annotations[kubernetesSessionLastUsedAnnotation] = now.Add(-time.Hour).Format(time.RFC3339Nano)
	foreign := fixture.executor.buildSessionPVC("workspace/agent/issue:foreign")
	foreign.Labels[kubernetesAttemptPartOfLabel] = "another-application"
	foreign.CreationTimestamp = metav1.NewTime(now.Add(-48 * time.Hour))
	invalid := fixture.executor.buildSessionPVC("workspace/agent/issue:invalid")
	invalid.CreationTimestamp = metav1.NewTime(now.Add(-48 * time.Hour))
	invalid.Annotations[kubernetesSessionLastUsedAnnotation] = "not-a-timestamp"
	for _, pvc := range []*corev1.PersistentVolumeClaim{expired, fresh, foreign, invalid} {
		if err := fixture.client.Tracker().Add(pvc); err != nil {
			t.Fatal(err)
		}
	}
	fixture.executor.collectSessionPVCs(context.Background(), now)
	if _, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), expired.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expired PVC was not deleted: %v", err)
	}
	for _, pvc := range []*corev1.PersistentVolumeClaim{fresh, foreign, invalid} {
		if _, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("retained PVC %s: %v", pvc.Name, err)
		}
	}
}

func TestKubernetesSessionGCSkipsActiveJobsAndPods(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	fixture.executor.now = func() time.Time { return now }
	withJob := fixture.executor.buildSessionPVC("workspace/agent/issue:with-job")
	withPod := fixture.executor.buildSessionPVC("workspace/agent/issue:with-pod")
	for _, pvc := range []*corev1.PersistentVolumeClaim{withJob, withPod} {
		pvc.CreationTimestamp = metav1.NewTime(now.Add(-48 * time.Hour))
		pvc.Annotations[kubernetesSessionLastUsedAnnotation] = now.Add(-48 * time.Hour).Format(time.RFC3339Nano)
		if err := fixture.client.Tracker().Add(pvc); err != nil {
			t.Fatal(err)
		}
	}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name:      "active-job",
		Namespace: fixture.executor.cfg.Namespace,
		Labels: map[string]string{
			kubernetesAttemptPartOfLabel: kubernetesAttemptPartOf,
			kubernetesSessionHashLabel:   withJob.Labels[kubernetesSessionHashLabel],
		},
	}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "active-pod",
			Namespace: fixture.executor.cfg.Namespace,
			Labels: map[string]string{
				kubernetesAttemptPartOfLabel: kubernetesAttemptPartOf,
				kubernetesSessionHashLabel:   withPod.Labels[kubernetesSessionHashLabel],
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if err := fixture.client.Tracker().Add(job); err != nil {
		t.Fatal(err)
	}
	if err := fixture.client.Tracker().Add(pod); err != nil {
		t.Fatal(err)
	}
	fixture.executor.collectSessionPVCs(context.Background(), now)
	for _, pvc := range []*corev1.PersistentVolumeClaim{withJob, withPod} {
		if _, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("active PVC %s was deleted: %v", pvc.Name, err)
		}
	}
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	pod.Status.Phase = corev1.PodFailed
	if err := fixture.client.Tracker().Update(batchv1.SchemeGroupVersion.WithResource("jobs"), job, fixture.executor.cfg.Namespace); err != nil {
		t.Fatal(err)
	}
	if err := fixture.client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), pod, fixture.executor.cfg.Namespace); err != nil {
		t.Fatal(err)
	}
	fixture.executor.collectSessionPVCs(context.Background(), now)
	for _, pvc := range []*corev1.PersistentVolumeClaim{withJob, withPod} {
		if _, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("terminal PVC %s was not deleted: %v", pvc.Name, err)
		}
	}
}

func TestKubernetesSessionGCSerializesWithAttempt(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	fixture.executor.now = func() time.Time { return now }
	pvc := fixture.executor.buildSessionPVC("workspace/agent/issue:locked")
	pvc.CreationTimestamp = metav1.NewTime(now.Add(-48 * time.Hour))
	pvc.Annotations[kubernetesSessionLastUsedAnnotation] = now.Add(-48 * time.Hour).Format(time.RFC3339Nano)
	if err := fixture.client.Tracker().Add(pvc); err != nil {
		t.Fatal(err)
	}
	release, err := fixture.executor.sessions.acquire(context.Background(), pvc.Annotations[kubernetesSessionKeyAnnotation])
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		fixture.executor.collectSessionPVCs(context.Background(), now)
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("GC finished while the session was locked")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("GC did not finish after releasing the session")
	}
	if _, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expired PVC was not deleted after unlocking: %v", err)
	}
}

func TestKubernetesSessionGCFIFOEvictsOldestBeforeTTL(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.executor.cfg.SessionMaxCount = 2
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	fixture.executor.now = func() time.Time { return now }
	pvcs := make([]*corev1.PersistentVolumeClaim, 0, 4)
	for i, name := range []string{"oldest", "older", "newer", "newest"} {
		pvc := fixture.executor.buildSessionPVC("workspace/agent/issue:" + name)
		pvc.CreationTimestamp = metav1.NewTime(now.Add(-4 * time.Hour))
		pvc.Annotations[kubernetesSessionLastUsedAnnotation] = now.Add(time.Duration(i-4) * time.Hour).Format(time.RFC3339Nano)
		pvcs = append(pvcs, pvc)
		if err := fixture.client.Tracker().Add(pvc); err != nil {
			t.Fatal(err)
		}
	}
	fixture.executor.collectSessionPVCs(context.Background(), now)
	for _, pvc := range pvcs[:2] {
		if _, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("FIFO PVC %s was not deleted: %v", pvc.Name, err)
		}
	}
	for _, pvc := range pvcs[2:] {
		if _, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("newest PVC %s was deleted: %v", pvc.Name, err)
		}
	}
}

func TestKubernetesSessionGCFIFOSkipsActiveOldest(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.executor.cfg.SessionMaxCount = 2
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	fixture.executor.now = func() time.Time { return now }
	active := fixture.executor.buildSessionPVC("workspace/agent/issue:active-oldest")
	idle := fixture.executor.buildSessionPVC("workspace/agent/issue:idle-middle")
	newest := fixture.executor.buildSessionPVC("workspace/agent/issue:newest")
	for i, pvc := range []*corev1.PersistentVolumeClaim{active, idle, newest} {
		pvc.CreationTimestamp = metav1.NewTime(now.Add(-3 * time.Hour))
		pvc.Annotations[kubernetesSessionLastUsedAnnotation] = now.Add(time.Duration(i-3) * time.Hour).Format(time.RFC3339Nano)
		if err := fixture.client.Tracker().Add(pvc); err != nil {
			t.Fatal(err)
		}
	}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name:      "active-oldest-job",
		Namespace: fixture.executor.cfg.Namespace,
		Labels: map[string]string{
			kubernetesAttemptPartOfLabel: kubernetesAttemptPartOf,
			kubernetesSessionHashLabel:   active.Labels[kubernetesSessionHashLabel],
		},
	}}
	if err := fixture.client.Tracker().Add(job); err != nil {
		t.Fatal(err)
	}
	fixture.executor.collectSessionPVCs(context.Background(), now)
	for _, pvc := range []*corev1.PersistentVolumeClaim{active, newest} {
		if _, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("protected PVC %s was deleted: %v", pvc.Name, err)
		}
	}
	if _, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), idle.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("next oldest idle PVC was not deleted: %v", err)
	}
}

func TestKubernetesSessionGCFIFODisabled(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.executor.cfg.SessionTTL = 0
	fixture.executor.cfg.SessionMaxCount = 0
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	fixture.executor.now = func() time.Time { return now }
	pvcs := make([]*corev1.PersistentVolumeClaim, 0, 4)
	for _, name := range []string{"one", "two", "three", "four"} {
		pvc := fixture.executor.buildSessionPVC("workspace/agent/issue:" + name)
		pvc.CreationTimestamp = metav1.NewTime(now.Add(-72 * time.Hour))
		pvc.Annotations[kubernetesSessionLastUsedAnnotation] = now.Add(-72 * time.Hour).Format(time.RFC3339Nano)
		pvcs = append(pvcs, pvc)
		if err := fixture.client.Tracker().Add(pvc); err != nil {
			t.Fatal(err)
		}
	}
	fixture.executor.collectSessionPVCs(context.Background(), now)
	for _, pvc := range pvcs {
		if _, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("PVC %s was deleted with TTL and FIFO disabled: %v", pvc.Name, err)
		}
	}
}

func TestLoadKubernetesExecutorConfigSessionMaxCount(t *testing.T) {
	t.Setenv("MULTICA_DAEMON_KUBERNETES_SESSION_MAX_COUNT", "5")
	cfg, err := loadKubernetesExecutorConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SessionMaxCount != 5 {
		t.Fatalf("session max count = %d, want 5", cfg.SessionMaxCount)
	}
	t.Setenv("MULTICA_DAEMON_KUBERNETES_SESSION_MAX_COUNT", "0")
	cfg, err = loadKubernetesExecutorConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SessionMaxCount != 0 {
		t.Fatalf("session max count = %d, want 0", cfg.SessionMaxCount)
	}
	t.Setenv("MULTICA_DAEMON_KUBERNETES_SESSION_MAX_COUNT", "-1")
	if _, err := loadKubernetesExecutorConfig(); err == nil {
		t.Fatal("negative session max count was accepted")
	}
}
