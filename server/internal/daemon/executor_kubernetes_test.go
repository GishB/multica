package daemon

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

type kubernetesExecutorFixture struct {
	executor *KubernetesExecutor
	client   *fake.Clientset

	mu       sync.Mutex
	status   string
	failures []string
	acks     int
	defers   []string
}

func newKubernetesExecutorFixture() *kubernetesExecutorFixture {
	d := New(Config{DaemonID: "controller-1", ServerBaseURL: "https://multica.test", MaxConcurrentTasks: 2}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.runtimeIndex["runtime-1"] = Runtime{ID: "runtime-1", Provider: "kimi"}
	client := fake.NewSimpleClientset()
	cfg := defaultKubernetesExecutorConfig()
	cfg.Image = "cr.example/multica-attempt:sha-test"
	cfg.ServiceAccountName = "multica-attempt"
	cfg.EnvSecretName = "multica-attempt-env"
	cfg.ImagePullSecretName = "registry-pull"
	cfg.PollInterval = 2 * time.Millisecond
	cfg.DeletionTimeout = 200 * time.Millisecond
	executor := newKubernetesExecutor(d, client, cfg)
	executor.newID = func() string { return "11111111-1111-4111-8111-111111111111" }
	fixture := &kubernetesExecutorFixture{executor: executor, client: client, status: "running"}
	executor.status = func(context.Context, string) (string, error) {
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		return fixture.status, nil
	}
	executor.fail = func(_ context.Context, _ string, message, reason string) error {
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		fixture.failures = append(fixture.failures, reason+"|"+message)
		return nil
	}
	executor.ack = func(context.Context, string) error {
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		fixture.acks++
		return nil
	}
	executor.deferTask = func(_ context.Context, task Task, reason string, _ time.Duration) error {
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		fixture.defers = append(fixture.defers, task.ID+"|"+reason)
		return nil
	}
	return fixture
}

func (f *kubernetesExecutorFixture) setStatus(status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status = status
}

func TestKubernetesAttemptBuildsSecureJobAndSecret(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	envelope := validAttemptEnvelope()
	body, err := MarshalAttemptEnvelope(envelope)
	if err != nil {
		t.Fatal(err)
	}
	secret, job, err := fixture.executor.buildAttempt(envelope, body)
	if err != nil {
		t.Fatalf("build attempt: %v", err)
	}
	if secret.Name != job.Name || secret.Name != "mca-attempt1" {
		t.Fatalf("attempt names = %s / %s", secret.Name, job.Name)
	}
	if secret.Immutable == nil || !*secret.Immutable || string(secret.Data[kubernetesClaimFileName]) != string(body) {
		t.Fatal("claim Secret is not immutable or has wrong payload")
	}
	if job.Labels[kubernetesSessionHashLabel] != attemptSessionHash(envelope.SessionKey) {
		t.Fatalf("session hash = %q", job.Labels[kubernetesSessionHashLabel])
	}
	if *job.Spec.BackoffLimit != 0 || *job.Spec.ActiveDeadlineSeconds != 7200 || *job.Spec.TTLSecondsAfterFinished != 3600 {
		t.Fatalf("Job lifecycle = %+v", job.Spec)
	}
	pod := job.Spec.Template.Spec
	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
		t.Fatal("worker automounts a Kubernetes token")
	}
	if pod.SecurityContext.RunAsNonRoot == nil || !*pod.SecurityContext.RunAsNonRoot || pod.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("pod security = %+v", pod.SecurityContext)
	}
	if len(pod.ImagePullSecrets) != 1 || pod.ImagePullSecrets[0].Name != "registry-pull" {
		t.Fatalf("image pull secrets = %+v", pod.ImagePullSecrets)
	}
	container := pod.Containers[0]
	if container.SecurityContext.ReadOnlyRootFilesystem == nil || !*container.SecurityContext.ReadOnlyRootFilesystem || container.SecurityContext.Capabilities.Drop[0] != "ALL" {
		t.Fatalf("container security = %+v", container.SecurityContext)
	}
	if container.Resources.Requests.Cpu().String() != "500m" || container.Resources.Requests.Memory().String() != "1Gi" || container.Resources.Limits.Cpu().String() != "1" || container.Resources.Limits.Memory().String() != "2Gi" {
		t.Fatalf("worker resources = %+v", container.Resources)
	}
	if len(container.EnvFrom) != 1 || container.EnvFrom[0].SecretRef.Name != "multica-attempt-env" {
		t.Fatalf("worker envFrom = %+v", container.EnvFrom)
	}
	if *pod.Volumes[0].Secret.DefaultMode != 0o400 || *pod.Volumes[0].Secret.Items[0].Mode != 0o400 {
		t.Fatalf("claim mode = %+v", pod.Volumes[0].Secret)
	}
	if strings.Contains(fmt.Sprintf("%#v", job), "mat_task_secret") {
		t.Fatal("Job contains the task credential")
	}
}

func TestKubernetesExecutorCompletesAndOwnsSecret(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.setStatus("completed")
	result, err := fixture.executor.Execute(context.Background(), validAttemptEnvelope().Task, 0)
	if err != nil || result.Outcome != AttemptOutcomeCompleted {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	secretName := "mca-11111111111141118111111111111111"
	secret, err := fixture.client.CoreV1().Secrets(fixture.executor.cfg.Namespace).Get(context.Background(), secretName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get claim Secret: %v", err)
	}
	if len(secret.OwnerReferences) != 1 || secret.OwnerReferences[0].Kind != "Job" || secret.OwnerReferences[0].Name != secretName {
		t.Fatalf("Secret owners = %+v", secret.OwnerReferences)
	}
	if _, err := fixture.client.BatchV1().Jobs(fixture.executor.cfg.Namespace).Get(context.Background(), secretName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("completed active Job was not removed: %v", err)
	}
}

func TestKubernetesExecutorCancellationDeletesWriterAndAcks(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.setStatus("cancelled")
	result, err := fixture.executor.Execute(context.Background(), validAttemptEnvelope().Task, 0)
	if err != nil || result.Outcome != AttemptOutcomeCancelled {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if fixture.acks != 1 {
		t.Fatalf("cancel acks = %d, want 1", fixture.acks)
	}
	if len(fixture.failures) != 0 {
		t.Fatalf("unexpected failures = %v", fixture.failures)
	}
}

func TestKubernetesExecutorClassifiesDeadline(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
		job.Status.Failed = 1
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded"}}
		return false, nil, nil
	})
	result, err := fixture.executor.Execute(context.Background(), validAttemptEnvelope().Task, 0)
	if err == nil || result.Outcome != AttemptOutcomeInfrastructureFailed {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if len(fixture.failures) != 1 || !strings.HasPrefix(fixture.failures[0], "timeout|deadline_exceeded:") {
		t.Fatalf("failures = %v", fixture.failures)
	}
}

func TestKubernetesExecutorClassifiesDeadlineFailureTarget(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
		job.Status.Failed = 1
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded"}}
		return false, nil, nil
	})
	result, err := fixture.executor.Execute(context.Background(), validAttemptEnvelope().Task, 0)
	if err == nil || result.Outcome != AttemptOutcomeInfrastructureFailed {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if len(fixture.failures) != 1 || !strings.HasPrefix(fixture.failures[0], "timeout|deadline_exceeded:") {
		t.Fatalf("failures = %v", fixture.failures)
	}
}

func TestKubernetesExecutorClassifiesImagePullFailure(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: fixture.executor.cfg.Namespace, Labels: map[string]string{kubernetesAttemptIDLabel: "11111111-1111-4111-8111-111111111111"}},
		Status:     corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}}},
	}
	if err := fixture.client.Tracker().Add(pod); err != nil {
		t.Fatal(err)
	}
	podLists := 0
	fixture.client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		podLists++
		if podLists > 1 {
			return true, &corev1.PodList{}, nil
		}
		return false, nil, nil
	})
	result, err := fixture.executor.Execute(context.Background(), validAttemptEnvelope().Task, 0)
	if err == nil || result.Outcome != AttemptOutcomeInfrastructureFailed {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if len(fixture.failures) != 1 || !strings.HasPrefix(fixture.failures[0], "runtime_offline|image_pull_failed:") {
		t.Fatalf("failures = %v", fixture.failures)
	}
}

func TestKubernetesExecutorJobCreateFailureIsSanitized(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.client.PrependReactor("create", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("Kubernetes API unavailable")
	})
	result, err := fixture.executor.Execute(context.Background(), validAttemptEnvelope().Task, 0)
	if err == nil || result.Outcome != AttemptOutcomeInfrastructureFailed {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if strings.Contains(err.Error(), "mat_task_secret") {
		t.Fatalf("error leaked claim: %v", err)
	}
	if len(fixture.failures) != 1 || !strings.HasPrefix(fixture.failures[0], "runtime_offline|job_create_failed:") {
		t.Fatalf("failures = %v", fixture.failures)
	}
}

func TestKubernetesExecutorRestoresActiveAttemptsWithoutCreatingJobs(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	objects := []runtime.Object{}
	for index, id := range []string{"11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"} {
		envelope := validAttemptEnvelope()
		envelope.AttemptID = id
		envelope.Task.ID = fmt.Sprintf("task-%d", index+1)
		body, err := MarshalAttemptEnvelope(envelope)
		if err != nil {
			t.Fatal(err)
		}
		secret, job, err := fixture.executor.buildAttempt(envelope, body)
		if err != nil {
			t.Fatal(err)
		}
		job.UID = types.UID("job-" + id)
		objects = append(objects, secret, job)
	}
	terminal := validAttemptEnvelope()
	terminal.AttemptID = "33333333-3333-4333-8333-333333333333"
	body, _ := MarshalAttemptEnvelope(terminal)
	secret, job, _ := fixture.executor.buildAttempt(terminal, body)
	job.Status.Succeeded = 1
	objects = append(objects, secret, job)
	fixture.client = fake.NewSimpleClientset(objects...)
	fixture.executor.client = fixture.client
	attempts, err := fixture.executor.RestoreAttempts(context.Background())
	if err != nil {
		t.Fatalf("restore attempts: %v", err)
	}
	if len(attempts) != 2 {
		t.Fatalf("restored %d attempts, want 2", len(attempts))
	}
	for _, action := range fixture.client.Actions() {
		if action.GetVerb() == "create" {
			t.Fatalf("reconcile created a resource: %+v", action)
		}
	}
}

func TestKubernetesExecutorClassifiesPodLoss(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.client.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: "batch", Resource: "jobs"}, "attempt")
	})
	result, err := fixture.executor.Execute(context.Background(), validAttemptEnvelope().Task, 0)
	if err == nil || result.Outcome != AttemptOutcomeInfrastructureFailed {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if len(fixture.failures) != 1 || !strings.HasPrefix(fixture.failures[0], "runtime_offline|pod_lost:") {
		t.Fatalf("failures = %v", fixture.failures)
	}
}

func TestKubernetesExecutorDoesNotOverwriteTerminalTaskOnInfraFailure(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.setStatus("completed")
	fixture.client.PrependReactor("create", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("Kubernetes API unavailable")
	})
	result, err := fixture.executor.Execute(context.Background(), validAttemptEnvelope().Task, 0)
	if err != nil || result.Outcome != AttemptOutcomeCompleted {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if len(fixture.failures) != 0 {
		t.Fatalf("terminal task was overwritten: %v", fixture.failures)
	}
}
