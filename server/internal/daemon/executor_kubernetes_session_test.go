package daemon

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

func TestKubernetesSessionPVCRetainedAndMounted(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	envelope := validAttemptEnvelope()
	envelope.Restore = &AttemptRestore{WorkDir: "/work/workspaces/workspace/task/workdir", KimiCodeHome: "/work/kimi"}
	body, err := MarshalAttemptEnvelope(envelope)
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.executor.ensureSessionPVC(context.Background(), envelope.SessionKey); err != nil {
		t.Fatalf("create session PVC: %v", err)
	}
	if err := fixture.executor.ensureSessionPVC(context.Background(), envelope.SessionKey); err != nil {
		t.Fatalf("reuse session PVC: %v", err)
	}
	pvcName := kubernetesSessionPVCName(envelope.SessionKey)
	pvc, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), pvcName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(pvc.OwnerReferences) != 0 || pvc.Annotations[kubernetesSessionKeyAnnotation] != envelope.SessionKey {
		t.Fatalf("PVC retention/ownership = %+v / %+v", pvc.OwnerReferences, pvc.Annotations)
	}
	if len(pvc.Spec.AccessModes) != 1 || pvc.Spec.AccessModes[0] != corev1.ReadWriteOnce ||
		pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "nvme-network-retain" ||
		pvc.Spec.Resources.Requests.Storage().String() != "10Gi" {
		t.Fatalf("PVC spec = %+v", pvc.Spec)
	}

	secret, job, err := fixture.executor.buildAttempt(envelope, body)
	if err != nil {
		t.Fatal(err)
	}
	pod := job.Spec.Template.Spec
	if pod.Containers[0].VolumeMounts[1].Name != kubernetesSessionVolumeName ||
		pod.Containers[0].VolumeMounts[1].MountPath != "/work" ||
		pod.Volumes[1].PersistentVolumeClaim == nil || pod.Volumes[1].PersistentVolumeClaim.ClaimName != pvcName {
		t.Fatalf("session volume = %+v / %+v", pod.Containers[0].VolumeMounts, pod.Volumes)
	}
	if err := fixture.client.CoreV1().Secrets(fixture.executor.cfg.Namespace).Delete(context.Background(), secret.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	if err := fixture.client.BatchV1().Jobs(fixture.executor.cfg.Namespace).Delete(context.Background(), job.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	if _, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).Get(context.Background(), pvcName, metav1.GetOptions{}); err != nil {
		t.Fatalf("session PVC was not retained: %v", err)
	}
}

func TestKubernetesAttemptRestoreUsesStableSessionPaths(t *testing.T) {
	task := validAttemptEnvelope().Task
	task.PriorWorkDir = "/work/workspaces/workspace/task/workdir"
	restore, err := kubernetesAttemptRestore(task)
	if err != nil {
		t.Fatal(err)
	}
	if restore.WorkDir != task.PriorWorkDir || restore.KimiCodeHome != "/work/kimi" {
		t.Fatalf("restore = %+v", restore)
	}
	task.PriorWorkDir = "/Users/host/multica-workspaces/workspace/task/workdir"
	if _, err := kubernetesAttemptRestore(task); err == nil {
		t.Fatal("host-specific prior workdir was accepted")
	}
}

func TestKubernetesExecutorSerializesOneSession(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.setStatus("running")
	var sequence atomic.Int32
	fixture.executor.newID = func() string {
		return fmt.Sprintf("00000000-0000-4000-8000-%012d", sequence.Add(1))
	}
	var active, maxActive atomic.Int32
	var creates atomic.Int32
	firstCreated := make(chan struct{})
	var firstOnce sync.Once
	fixture.client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		current := active.Add(1)
		for {
			maximum := maxActive.Load()
			if current <= maximum || maxActive.CompareAndSwap(maximum, current) {
				break
			}
		}
		creates.Add(1)
		firstOnce.Do(func() { close(firstCreated) })
		return false, nil, nil
	})
	fixture.client.PrependReactor("delete", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		active.Add(-1)
		return false, nil, nil
	})
	first := validAttemptEnvelope().Task
	first.ID = "task-first"
	second := first
	second.ID = "task-second"
	firstDone := make(chan error, 1)
	go func() {
		_, err := fixture.executor.Execute(context.Background(), first, 0)
		firstDone <- err
	}()
	select {
	case <-firstCreated:
	case <-time.After(5 * time.Second):
		t.Fatal("first Job was not created")
	}
	secondDone := make(chan error, 1)
	go func() {
		_, err := fixture.executor.Execute(context.Background(), second, 0)
		secondDone <- err
	}()
	time.Sleep(50 * time.Millisecond)
	if got := creates.Load(); got != 1 {
		t.Fatalf("same session created %d Jobs while first writer was active", got)
	}
	fixture.setStatus("completed")
	if err := <-firstDone; err != nil {
		t.Fatalf("first attempt: %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second attempt: %v", err)
	}
	if creates.Load() != 2 || maxActive.Load() != 1 {
		t.Fatalf("creates=%d max active=%d, want 2 and 1", creates.Load(), maxActive.Load())
	}
}

func TestKubernetesExecutorRunsDifferentSessionsConcurrently(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.setStatus("running")
	var sequence atomic.Int32
	fixture.executor.newID = func() string {
		return fmt.Sprintf("00000000-0000-4000-8000-%012d", sequence.Add(1))
	}
	var entered atomic.Int32
	bothCreating := make(chan struct{})
	fixture.client.PrependReactor("create", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		if entered.Add(1) == 2 {
			close(bothCreating)
		}
		return false, nil, nil
	})
	first := validAttemptEnvelope().Task
	first.ID = "task-first"
	second := first
	second.ID = "task-second"
	second.IssueID = "issue-2"
	errs := make(chan error, 2)
	for _, task := range []Task{first, second} {
		go func() {
			_, err := fixture.executor.Execute(context.Background(), task, 0)
			errs <- err
		}()
	}
	select {
	case <-bothCreating:
	case <-time.After(5 * time.Second):
		t.Fatal("different sessions did not create two Jobs")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		jobs, err := fixture.client.BatchV1().Jobs(fixture.executor.cfg.Namespace).List(context.Background(), metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(jobs.Items) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("active Jobs = %d, want 2", len(jobs.Items))
		}
		time.Sleep(10 * time.Millisecond)
	}
	fixture.setStatus("completed")
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if entered.Load() != 2 {
		t.Fatalf("Job creations = %d, want 2", entered.Load())
	}
}

func TestKubernetesExecutorWaitsForRestoredSessionJob(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.setStatus("running")
	existingEnvelope := validAttemptEnvelope()
	existingEnvelope.AttemptID = "22222222-2222-4222-8222-222222222222"
	existingEnvelope.Task.ID = "task-existing"
	body, err := MarshalAttemptEnvelope(existingEnvelope)
	if err != nil {
		t.Fatal(err)
	}
	_, existingJob, err := fixture.executor.buildAttempt(existingEnvelope, body)
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.client.Tracker().Add(existingJob); err != nil {
		t.Fatal(err)
	}
	created := make(chan struct{})
	fixture.client.PrependReactor("create", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		close(created)
		return false, nil, nil
	})
	done := make(chan error, 1)
	go func() {
		_, err := fixture.executor.Execute(context.Background(), validAttemptEnvelope().Task, 0)
		done <- err
	}()
	select {
	case <-created:
		t.Fatal("new Job was created while the restored session Job was active")
	case <-time.After(50 * time.Millisecond):
	}
	existingJob.Status.Succeeded = 1
	if _, err := fixture.client.BatchV1().Jobs(fixture.executor.cfg.Namespace).Update(context.Background(), existingJob, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	fixture.setStatus("completed")
	select {
	case <-created:
	case <-time.After(5 * time.Second):
		t.Fatal("new Job was not created after the restored Job completed")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestKubernetesExecutorReportsSessionLocked(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	attemptID := "11111111-1111-4111-8111-111111111111"
	fixture.client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
		job.Status.Failed = 1
		return false, nil, nil
	})
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "locked", Namespace: fixture.executor.cfg.Namespace, Labels: map[string]string{kubernetesAttemptIDLabel: attemptID}},
		Status:     corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: kubernetesSessionTerminationMessage + "\n"}}}}},
	}
	if err := fixture.client.Tracker().Add(pod); err != nil {
		t.Fatal(err)
	}
	result, err := fixture.executor.Execute(context.Background(), validAttemptEnvelope().Task, 0)
	if err == nil || result.Outcome != AttemptOutcomeSessionLocked {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if len(fixture.failures) != 1 || !strings.HasPrefix(fixture.failures[0], "runtime_offline|session_locked:") {
		t.Fatalf("failures = %v", fixture.failures)
	}
}
