package daemon

import (
	"context"
	"fmt"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestKubernetesEphemeralChatBuildsEmptyDirAttempt(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.executor.cfg.ChatStorageMode = KubernetesStorageEphemeral
	envelope := validAttemptEnvelope()
	envelope.Task.IssueID = ""
	envelope.Task.ChatSessionID = "chat-1"
	body, err := MarshalAttemptEnvelope(envelope)
	if err != nil {
		t.Fatal(err)
	}
	_, job, err := fixture.executor.buildAttempt(envelope, body)
	if err != nil {
		t.Fatal(err)
	}
	if job.Labels[kubernetesStorageModeLabel] != KubernetesStorageEphemeral || job.Labels[kubernetesSessionKindLabel] != "chat" {
		t.Fatalf("storage labels = %+v", job.Labels)
	}
	pod := job.Spec.Template.Spec
	volume := pod.Volumes[1]
	if volume.PersistentVolumeClaim != nil || volume.EmptyDir == nil || volume.EmptyDir.SizeLimit == nil || volume.EmptyDir.SizeLimit.String() != "5Gi" {
		t.Fatalf("ephemeral volume = %+v", volume)
	}
	resources := pod.Containers[0].Resources
	if resources.Requests.StorageEphemeral().String() != "1Gi" || resources.Limits.StorageEphemeral().String() != "5Gi" {
		t.Fatalf("ephemeral storage resources = %+v", resources)
	}
}

func TestKubernetesEphemeralChatSkipsPVC(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.executor.cfg.ChatStorageMode = KubernetesStorageEphemeral
	fixture.setStatus("completed")
	task := validAttemptEnvelope().Task
	task.IssueID = ""
	task.ChatSessionID = "chat-1"
	result, err := fixture.executor.Execute(context.Background(), task, 0)
	if err != nil || result.Outcome != AttemptOutcomeCompleted {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	pvcs, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(pvcs.Items) != 0 {
		t.Fatalf("ephemeral chat created %d PVCs", len(pvcs.Items))
	}
}

func TestKubernetesEphemeralChatDefersAtSharedCapacity(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.executor.cfg.ChatStorageMode = KubernetesStorageEphemeral
	fixture.executor.cfg.MaxConcurrentEphemeralChats = 2
	for i := 0; i < 2; i++ {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("active-%d", i),
			Namespace: fixture.executor.cfg.Namespace,
			Labels: map[string]string{
				kubernetesAttemptPartOfLabel: kubernetesAttemptPartOf,
				kubernetesStorageModeLabel:   KubernetesStorageEphemeral,
				kubernetesSessionKindLabel:   "chat",
				kubernetesSessionHashLabel:   fmt.Sprintf("other-%d", i),
			},
		}}
		if _, err := fixture.client.BatchV1().Jobs(fixture.executor.cfg.Namespace).Create(context.Background(), job, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	task := validAttemptEnvelope().Task
	task.IssueID = ""
	task.ChatSessionID = "chat-new"
	result, err := fixture.executor.Execute(context.Background(), task, 0)
	if err != nil || result.Outcome != AttemptOutcomeDeferred {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if len(fixture.defers) != 1 || !strings.Contains(fixture.defers[0], "ephemeral chat capacity (2/2)") {
		t.Fatalf("defers = %v", fixture.defers)
	}
	if len(fixture.failures) != 0 {
		t.Fatalf("unexpected infrastructure failures = %v", fixture.failures)
	}
	jobs, _ := fixture.client.BatchV1().Jobs(fixture.executor.cfg.Namespace).List(context.Background(), metav1.ListOptions{})
	secrets, _ := fixture.client.CoreV1().Secrets(fixture.executor.cfg.Namespace).List(context.Background(), metav1.ListOptions{})
	pvcs, _ := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).List(context.Background(), metav1.ListOptions{})
	if len(jobs.Items) != 2 || len(secrets.Items) != 0 || len(pvcs.Items) != 0 {
		t.Fatalf("deferred task resources: jobs=%d secrets=%d pvcs=%d", len(jobs.Items), len(secrets.Items), len(pvcs.Items))
	}
	lease, err := fixture.client.CoordinationV1().Leases(fixture.executor.cfg.Namespace).Get(context.Background(), kubernetesEphemeralChatLeaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if lease.Spec.HolderIdentity != nil {
		t.Fatalf("admission lease still held by %q", *lease.Spec.HolderIdentity)
	}
}

func TestKubernetesEphemeralChatAdmitsBelowCapacity(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.executor.cfg.ChatStorageMode = KubernetesStorageEphemeral
	fixture.executor.cfg.MaxConcurrentEphemeralChats = 1
	fixture.setStatus("completed")
	task := validAttemptEnvelope().Task
	task.IssueID = ""
	task.ChatSessionID = "chat-1"
	result, err := fixture.executor.Execute(context.Background(), task, 0)
	if err != nil || result.Outcome != AttemptOutcomeCompleted {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if len(fixture.defers) != 0 {
		t.Fatalf("unexpected defers = %v", fixture.defers)
	}
	lease, err := fixture.client.CoordinationV1().Leases(fixture.executor.cfg.Namespace).Get(context.Background(), kubernetesEphemeralChatLeaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if lease.Spec.HolderIdentity != nil {
		t.Fatal("admission lease was not released")
	}
}

func TestKubernetesEphemeralChatCapacitySerializesControllers(t *testing.T) {
	first := newKubernetesExecutorFixture()
	second := newKubernetesExecutorFixture()
	second.executor.client = first.client
	for _, fixture := range []*kubernetesExecutorFixture{first, second} {
		fixture.executor.cfg.ChatStorageMode = KubernetesStorageEphemeral
		fixture.executor.cfg.MaxConcurrentEphemeralChats = 1
	}
	type admissionResult struct {
		deferred bool
		err      error
	}
	results := make(chan admissionResult, 2)
	for i, fixture := range []*kubernetesExecutorFixture{first, second} {
		envelope := validAttemptEnvelope()
		envelope.AttemptID = fmt.Sprintf("00000000-0000-4000-8000-%012d", i+1)
		envelope.Task.ID = fmt.Sprintf("task-%d", i+1)
		envelope.Task.IssueID = ""
		envelope.Task.ChatSessionID = fmt.Sprintf("chat-%d", i+1)
		envelope.SessionKey += fmt.Sprintf("-%d", i+1)
		body, err := MarshalAttemptEnvelope(envelope)
		if err != nil {
			t.Fatal(err)
		}
		secret, job, err := fixture.executor.buildAttempt(envelope, body)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			_, _, deferred, err := fixture.executor.createAttemptWithCapacity(context.Background(), envelope, secret, job)
			results <- admissionResult{deferred: deferred, err: err}
		}()
	}
	deferred := 0
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err != nil {
			t.Fatal(result.err)
		}
		if result.deferred {
			deferred++
		}
	}
	if deferred != 1 {
		t.Fatalf("deferred controllers = %d, want 1", deferred)
	}
	jobs, _ := first.client.BatchV1().Jobs(first.executor.cfg.Namespace).List(context.Background(), metav1.ListOptions{})
	secrets, _ := first.client.CoreV1().Secrets(first.executor.cfg.Namespace).List(context.Background(), metav1.ListOptions{})
	if len(jobs.Items) != 1 || len(secrets.Items) != 1 {
		t.Fatalf("admitted resources: jobs=%d secrets=%d, want one each", len(jobs.Items), len(secrets.Items))
	}
}

func TestKubernetesAutopilotUsesEphemeralSession(t *testing.T) {
	fixture := newKubernetesExecutorFixture()
	fixture.setStatus("completed")
	task := validAttemptEnvelope().Task
	task.IssueID = ""
	task.AutopilotRunID = "run-1"
	envelope := validAttemptEnvelope()
	envelope.Task = task
	body, err := MarshalAttemptEnvelope(envelope)
	if err != nil {
		t.Fatal(err)
	}
	_, job, err := fixture.executor.buildAttempt(envelope, body)
	if err != nil {
		t.Fatal(err)
	}
	pod := job.Spec.Template.Spec
	if job.Labels[kubernetesSessionKindLabel] != "autopilot" || job.Labels[kubernetesStorageModeLabel] != KubernetesStorageEphemeral ||
		pod.Volumes[1].EmptyDir == nil || pod.Volumes[1].EmptyDir.SizeLimit.String() != "5Gi" ||
		pod.Containers[0].Resources.Requests.StorageEphemeral().String() != "1Gi" || pod.Containers[0].Resources.Limits.StorageEphemeral().String() != "5Gi" {
		t.Fatalf("autopilot storage = labels %+v, volume %+v, resources %+v", job.Labels, pod.Volumes[1], pod.Containers[0].Resources)
	}
	result, err := fixture.executor.Execute(context.Background(), task, 0)
	if err != nil || result.Outcome != AttemptOutcomeCompleted {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	pvcs, err := fixture.client.CoreV1().PersistentVolumeClaims(fixture.executor.cfg.Namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(pvcs.Items) != 0 {
		t.Fatalf("autopilot created %d PVCs", len(pvcs.Items))
	}
}

func TestKubernetesExecutorStorageConfig(t *testing.T) {
	t.Setenv("MULTICA_DAEMON_KUBERNETES_CHAT_STORAGE", KubernetesStorageEphemeral)
	t.Setenv("MULTICA_DAEMON_KUBERNETES_EPHEMERAL_STORAGE_REQUEST", "512Mi")
	t.Setenv("MULTICA_DAEMON_KUBERNETES_EPHEMERAL_STORAGE_LIMIT", "2Gi")
	t.Setenv("MULTICA_DAEMON_KUBERNETES_MAX_CONCURRENT_EPHEMERAL_CHATS", "3")
	cfg, err := loadKubernetesExecutorConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ChatStorageMode != KubernetesStorageEphemeral || cfg.EphemeralStorageRequest != "512Mi" || cfg.EphemeralStorageLimit != "2Gi" || cfg.MaxConcurrentEphemeralChats != 3 {
		t.Fatalf("storage config = %+v", cfg)
	}
}

func TestKubernetesExecutorRejectsInvalidStorageConfig(t *testing.T) {
	for _, tc := range []struct {
		name  string
		mode  string
		limit string
		max   string
	}{
		{name: "mode", mode: "invalid", limit: "5Gi", max: "3"},
		{name: "request above limit", mode: KubernetesStorageEphemeral, limit: "512Mi", max: "3"},
		{name: "negative concurrency", mode: KubernetesStorageEphemeral, limit: "5Gi", max: "-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("MULTICA_DAEMON_KUBERNETES_CHAT_STORAGE", tc.mode)
			t.Setenv("MULTICA_DAEMON_KUBERNETES_EPHEMERAL_STORAGE_REQUEST", "1Gi")
			t.Setenv("MULTICA_DAEMON_KUBERNETES_EPHEMERAL_STORAGE_LIMIT", tc.limit)
			t.Setenv("MULTICA_DAEMON_KUBERNETES_MAX_CONCURRENT_EPHEMERAL_CHATS", tc.max)
			if _, err := loadKubernetesExecutorConfig(); err == nil {
				t.Fatal("invalid storage config was accepted")
			}
		})
	}
}
