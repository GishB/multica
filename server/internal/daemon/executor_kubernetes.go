package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/pkg/redact"
	"github.com/multica-ai/multica/server/pkg/taskfailure"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	TaskExecutorLocal      = "local"
	TaskExecutorKubernetes = "kubernetes"

	kubernetesAttemptPartOfLabel        = "app.kubernetes.io/part-of"
	kubernetesAttemptIDLabel            = "multica.ai/attempt-id"
	kubernetesTaskIDLabel               = "multica.ai/task-id"
	kubernetesRuntimeIDLabel            = "multica.ai/runtime-id"
	kubernetesSessionHashLabel          = "multica.ai/session-key-hash"
	kubernetesControllerIDLabel         = "multica.ai/controller-id"
	kubernetesStorageModeLabel          = "multica.ai/storage-mode"
	kubernetesSessionKindLabel          = "multica.ai/session-kind"
	kubernetesAttemptPartOf             = "multica-sandbox"
	kubernetesClaimFileName             = "claim.json"
	kubernetesSessionKeyAnnotation      = "multica.ai/session-key"
	kubernetesSessionLastUsedAnnotation = "multica.ai/session-last-used-at"
	kubernetesSessionVolumeName         = "session"
	kubernetesSessionRoot               = "/work"
	kubernetesWorkspacesRoot            = "/work/workspaces"
	kubernetesKimiHome                  = "/work/kimi"
	kubernetesSessionTerminationMessage = "session_locked"
)

type KubernetesExecutorConfig struct {
	Namespace                   string
	Image                       string
	ServiceAccountName          string
	EnvSecretName               string
	ImagePullSecretName         string
	ActiveDeadline              time.Duration
	TTLAfterFinished            time.Duration
	PollInterval                time.Duration
	DeletionTimeout             time.Duration
	CPURequest                  string
	CPULimit                    string
	MemoryRequest               string
	MemoryLimit                 string
	StorageClassName            string
	SessionStorageSize          string
	SessionTTL                  time.Duration
	SessionGCInterval           time.Duration
	SessionMaxCount             int
	ChatStorageMode             string
	EphemeralStorageRequest     string
	EphemeralStorageLimit       string
	MaxConcurrentEphemeralChats int
}

func defaultKubernetesExecutorConfig() KubernetesExecutorConfig {
	return KubernetesExecutorConfig{
		Namespace:                   "multica-sandbox",
		ActiveDeadline:              2 * time.Hour,
		TTLAfterFinished:            time.Hour,
		PollInterval:                2 * time.Second,
		DeletionTimeout:             2 * time.Minute,
		CPURequest:                  "500m",
		CPULimit:                    "1",
		MemoryRequest:               "1Gi",
		MemoryLimit:                 "2Gi",
		StorageClassName:            "nvme-network-retain",
		SessionStorageSize:          "10Gi",
		SessionTTL:                  24 * time.Hour,
		SessionGCInterval:           10 * time.Minute,
		SessionMaxCount:             3,
		ChatStorageMode:             KubernetesStoragePersistent,
		EphemeralStorageRequest:     "1Gi",
		EphemeralStorageLimit:       "5Gi",
		MaxConcurrentEphemeralChats: 0,
	}
}

func loadKubernetesExecutorConfig() (KubernetesExecutorConfig, error) {
	cfg := defaultKubernetesExecutorConfig()
	cfg.Namespace = envOrDefault("MULTICA_DAEMON_KUBERNETES_NAMESPACE", cfg.Namespace)
	cfg.Image = strings.TrimSpace(envOrDefault("MULTICA_DAEMON_KUBERNETES_IMAGE", ""))
	cfg.ServiceAccountName = strings.TrimSpace(envOrDefault("MULTICA_DAEMON_KUBERNETES_SERVICE_ACCOUNT", ""))
	cfg.EnvSecretName = strings.TrimSpace(envOrDefault("MULTICA_DAEMON_KUBERNETES_ENV_SECRET", ""))
	cfg.ImagePullSecretName = strings.TrimSpace(envOrDefault("MULTICA_DAEMON_KUBERNETES_IMAGE_PULL_SECRET", ""))
	cfg.CPURequest = envOrDefault("MULTICA_DAEMON_KUBERNETES_CPU_REQUEST", cfg.CPURequest)
	cfg.CPULimit = envOrDefault("MULTICA_DAEMON_KUBERNETES_CPU_LIMIT", cfg.CPULimit)
	cfg.MemoryRequest = envOrDefault("MULTICA_DAEMON_KUBERNETES_MEMORY_REQUEST", cfg.MemoryRequest)
	cfg.MemoryLimit = envOrDefault("MULTICA_DAEMON_KUBERNETES_MEMORY_LIMIT", cfg.MemoryLimit)
	cfg.StorageClassName = envOrDefault("MULTICA_DAEMON_KUBERNETES_STORAGE_CLASS", cfg.StorageClassName)
	cfg.SessionStorageSize = envOrDefault("MULTICA_DAEMON_KUBERNETES_SESSION_STORAGE_SIZE", cfg.SessionStorageSize)
	cfg.ChatStorageMode = envOrDefault("MULTICA_DAEMON_KUBERNETES_CHAT_STORAGE", cfg.ChatStorageMode)
	cfg.EphemeralStorageRequest = envOrDefault("MULTICA_DAEMON_KUBERNETES_EPHEMERAL_STORAGE_REQUEST", cfg.EphemeralStorageRequest)
	cfg.EphemeralStorageLimit = envOrDefault("MULTICA_DAEMON_KUBERNETES_EPHEMERAL_STORAGE_LIMIT", cfg.EphemeralStorageLimit)
	var err error
	if cfg.ActiveDeadline, err = durationFromEnv("MULTICA_DAEMON_KUBERNETES_ACTIVE_DEADLINE", cfg.ActiveDeadline); err != nil {
		return KubernetesExecutorConfig{}, err
	}
	if cfg.TTLAfterFinished, err = durationFromEnv("MULTICA_DAEMON_KUBERNETES_TTL", cfg.TTLAfterFinished); err != nil {
		return KubernetesExecutorConfig{}, err
	}
	if cfg.PollInterval, err = durationFromEnv("MULTICA_DAEMON_KUBERNETES_POLL_INTERVAL", cfg.PollInterval); err != nil {
		return KubernetesExecutorConfig{}, err
	}
	if cfg.DeletionTimeout, err = durationFromEnv("MULTICA_DAEMON_KUBERNETES_DELETION_TIMEOUT", cfg.DeletionTimeout); err != nil {
		return KubernetesExecutorConfig{}, err
	}
	if cfg.SessionTTL, err = durationFromEnv("MULTICA_DAEMON_KUBERNETES_SESSION_TTL", cfg.SessionTTL); err != nil {
		return KubernetesExecutorConfig{}, err
	}
	if cfg.SessionGCInterval, err = durationFromEnv("MULTICA_DAEMON_KUBERNETES_SESSION_GC_INTERVAL", cfg.SessionGCInterval); err != nil {
		return KubernetesExecutorConfig{}, err
	}
	if cfg.SessionMaxCount, err = intFromEnv("MULTICA_DAEMON_KUBERNETES_SESSION_MAX_COUNT", cfg.SessionMaxCount); err != nil {
		return KubernetesExecutorConfig{}, err
	}
	if cfg.MaxConcurrentEphemeralChats, err = intFromEnv("MULTICA_DAEMON_KUBERNETES_MAX_CONCURRENT_EPHEMERAL_CHATS", cfg.MaxConcurrentEphemeralChats); err != nil {
		return KubernetesExecutorConfig{}, err
	}
	if cfg.Namespace == "" || cfg.ActiveDeadline <= 0 || cfg.TTLAfterFinished < 0 || cfg.PollInterval <= 0 || cfg.DeletionTimeout <= 0 || cfg.SessionTTL < 0 || cfg.SessionGCInterval <= 0 {
		return KubernetesExecutorConfig{}, errors.New("invalid Kubernetes executor namespace or duration configuration")
	}
	for name, value := range map[string]string{
		"CPU request": cfg.CPURequest, "CPU limit": cfg.CPULimit,
		"memory request": cfg.MemoryRequest, "memory limit": cfg.MemoryLimit,
		"session storage size":      cfg.SessionStorageSize,
		"ephemeral storage request": cfg.EphemeralStorageRequest,
		"ephemeral storage limit":   cfg.EphemeralStorageLimit,
	} {
		quantity, err := resource.ParseQuantity(value)
		if err != nil {
			return KubernetesExecutorConfig{}, fmt.Errorf("Kubernetes executor %s: %w", name, err)
		}
		if (name == "session storage size" || strings.HasPrefix(name, "ephemeral storage ")) && quantity.Sign() <= 0 {
			return KubernetesExecutorConfig{}, fmt.Errorf("Kubernetes executor %s must be positive", name)
		}
	}
	if cfg.ChatStorageMode != KubernetesStoragePersistent && cfg.ChatStorageMode != KubernetesStorageEphemeral {
		return KubernetesExecutorConfig{}, fmt.Errorf("unsupported Kubernetes executor chat storage mode %q", cfg.ChatStorageMode)
	}
	ephemeralRequest, _ := resource.ParseQuantity(cfg.EphemeralStorageRequest)
	ephemeralLimit, _ := resource.ParseQuantity(cfg.EphemeralStorageLimit)
	if ephemeralRequest.Cmp(ephemeralLimit) > 0 {
		return KubernetesExecutorConfig{}, errors.New("Kubernetes executor ephemeral storage request exceeds limit")
	}
	if cfg.MaxConcurrentEphemeralChats < 0 {
		return KubernetesExecutorConfig{}, errors.New("Kubernetes executor max concurrent ephemeral chats must be non-negative")
	}
	if cfg.StorageClassName == "" {
		return KubernetesExecutorConfig{}, errors.New("Kubernetes executor storage class is required")
	}
	if cfg.SessionMaxCount < 0 {
		return KubernetesExecutorConfig{}, errors.New("Kubernetes executor session max count must be non-negative")
	}
	return cfg, nil
}

type KubernetesExecutor struct {
	client    kubernetes.Interface
	cfg       KubernetesExecutorConfig
	daemon    *Daemon
	logger    *slog.Logger
	newID     func() string
	now       func() time.Time
	status    func(context.Context, string) (string, error)
	fail      func(context.Context, string, string, string) error
	ack       func(context.Context, string) error
	deferTask func(context.Context, Task, string, time.Duration) error

	sessions kubernetesSessionLocks
}

func newKubernetesExecutor(d *Daemon, client kubernetes.Interface, cfg KubernetesExecutorConfig) *KubernetesExecutor {
	e := &KubernetesExecutor{client: client, cfg: cfg, daemon: d, logger: d.logger, newID: uuid.NewString, now: time.Now}
	e.status = d.client.GetTaskStatus
	e.fail = func(ctx context.Context, taskID, message, reason string) error {
		return d.reportTerminalTask(ctx, terminalTaskReport{
			kind:          terminalTaskReportFail,
			taskID:        taskID,
			errorMessage:  message,
			failureReason: reason,
		})
	}
	e.ack = func(ctx context.Context, taskID string) error {
		return d.client.AckTaskCancelled(ctx, taskID, TaskCancelAck{})
	}
	e.deferTask = d.client.DeferTask
	return e
}

func (d *Daemon) configureTaskExecutor() error {
	switch d.cfg.TaskExecutor {
	case "", TaskExecutorLocal:
		return nil
	case TaskExecutorKubernetes:
		if d.cfg.Kubernetes.Image == "" {
			return errors.New("MULTICA_DAEMON_KUBERNETES_IMAGE is required for the Kubernetes executor")
		}
		config, err := rest.InClusterConfig()
		if err != nil {
			return fmt.Errorf("load in-cluster Kubernetes config: %w", err)
		}
		client, err := kubernetes.NewForConfig(config)
		if err != nil {
			return fmt.Errorf("create Kubernetes client: %w", err)
		}
		d.executor = newKubernetesExecutor(d, client, d.cfg.Kubernetes)
		return nil
	default:
		return fmt.Errorf("unsupported task executor %q", d.cfg.TaskExecutor)
	}
}

func (e *KubernetesExecutor) Execute(ctx context.Context, task Task, _ int) (AttemptResult, error) {
	result := AttemptResult{TaskID: task.ID, Outcome: AttemptOutcomeInfrastructureFailed}
	runtime := e.daemon.findRuntime(task.RuntimeID)
	if runtime == nil || runtime.Provider != "kimi" {
		return e.failInfrastructure(ctx, result, "job_create_failed", "Kubernetes executor requires a tracked Kimi runtime", taskfailure.ReasonRuntimeOffline.String())
	}
	sessionKey, err := attemptSessionKey(task)
	if err != nil {
		return e.failInfrastructure(ctx, result, "invalid_claim", "invalid Kimi attempt identity", taskfailure.ReasonInvalidTaskIdentity.String())
	}
	releaseSession, err := e.sessions.acquire(ctx, sessionKey)
	if err != nil {
		return result, err
	}
	defer releaseSession()
	if err := e.waitForSessionJobs(ctx, sessionKey); err != nil {
		return e.failInfrastructure(ctx, result, "session_job_check_failed", sanitizedKubernetesError("check active session Jobs", err), taskfailure.ReasonRuntimeOffline.String())
	}
	restore, err := kubernetesAttemptRestore(task)
	if err != nil {
		return e.failInfrastructure(ctx, result, "invalid_claim", err.Error(), taskfailure.ReasonInvalidTaskIdentity.String())
	}
	envelope := AttemptEnvelope{
		Version:    AttemptEnvelopeVersion,
		AttemptID:  e.newID(),
		Task:       task,
		Provider:   "kimi",
		RuntimeID:  task.RuntimeID,
		SessionKey: sessionKey,
		Restore:    restore,
	}
	result.AttemptID = envelope.AttemptID
	body, err := MarshalAttemptEnvelope(envelope)
	if err != nil {
		return e.failInfrastructure(ctx, result, "invalid_claim", "claim validation failed", taskfailure.ReasonInvalidTaskIdentity.String())
	}
	if e.storageModeForTask(task) == KubernetesStoragePersistent {
		if err := e.ensureSessionPVC(ctx, sessionKey); err != nil {
			return e.failInfrastructure(ctx, result, "pvc_create_failed", sanitizedKubernetesError("ensure session PVC", err), taskfailure.ReasonRuntimeOffline.String())
		}
	}
	secret, job, err := e.buildAttempt(envelope, body)
	if err != nil {
		return e.failInfrastructure(ctx, result, "job_create_failed", redact.Text(err.Error()), taskfailure.ReasonRuntimeOffline.String())
	}
	createdSecret, createdJob, deferred, err := e.createAttemptWithCapacity(ctx, envelope, secret, job)
	if err != nil {
		return e.failInfrastructure(ctx, result, "job_create_failed", sanitizedKubernetesError("create admitted attempt", err), taskfailure.ReasonRuntimeOffline.String())
	}
	if deferred {
		result.Outcome = AttemptOutcomeDeferred
		return result, nil
	}
	if err := e.ensureSecretOwner(ctx, createdSecret.Name, createdJob); err != nil {
		_ = e.deleteJobAndWait(ctx, createdJob.Name, envelope.AttemptID)
		return e.failInfrastructure(ctx, result, "secret_owner_failed", sanitizedKubernetesError("own attempt Secret", err), taskfailure.ReasonRuntimeOffline.String())
	}
	return e.wait(ctx, restoredTaskAttempt{envelope: envelope, jobName: createdJob.Name})
}

func (e *KubernetesExecutor) buildAttempt(envelope AttemptEnvelope, body []byte) (*corev1.Secret, *batchv1.Job, error) {
	if len(body) > MaxAttemptEnvelopeBytes {
		return nil, nil, fmt.Errorf("claim exceeds %d bytes", MaxAttemptEnvelopeBytes)
	}
	name := "mca-" + strings.ReplaceAll(envelope.AttemptID, "-", "")
	if len(name) > 63 {
		name = name[:63]
	}
	labels, err := e.attemptLabels(envelope)
	if err != nil {
		return nil, nil, err
	}
	secretMode := int32(0o400)
	runAsNonRoot := true
	allowPrivilegeEscalation := false
	automountToken := false
	readOnlyRoot := true
	immutable := true
	backoffLimit := int32(0)
	activeDeadline := int64(e.cfg.ActiveDeadline.Seconds())
	ttl := int32(e.cfg.TTLAfterFinished.Seconds())
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.cfg.Namespace, Labels: copyStringMap(labels)},
		Immutable:  &immutable,
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{kubernetesClaimFileName: body},
	}
	container := corev1.Container{
		Name:                     "attempt",
		Image:                    e.cfg.Image,
		ImagePullPolicy:          corev1.PullIfNotPresent,
		Command:                  []string{"/usr/local/bin/multica", "daemon", "attempt", "--claim-file", "/run/attempt/" + kubernetesClaimFileName},
		TerminationMessagePath:   "/dev/termination-log",
		TerminationMessagePolicy: corev1.TerminationMessageReadFile,
		Env: []corev1.EnvVar{
			{Name: "MULTICA_SERVER_URL", Value: e.daemon.cfg.ServerBaseURL},
			{Name: "MULTICA_WORKSPACES_ROOT", Value: kubernetesWorkspacesRoot},
			{Name: "MULTICA_DAEMON_AUTO_UPDATE", Value: "false"},
			{Name: "MULTICA_DAEMON_AUTO_RELOAD", Value: "false"},
			{Name: "HOME", Value: "/work/home"},
			{Name: "KIMI_CODE_HOME", Value: kubernetesKimiHome},
			{Name: "GOMAXPROCS", Value: "1"},
		},
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: &allowPrivilegeEscalation,
			ReadOnlyRootFilesystem:   &readOnlyRoot,
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse(e.cfg.CPURequest),
				corev1.ResourceMemory: resource.MustParse(e.cfg.MemoryRequest),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse(e.cfg.CPULimit),
				corev1.ResourceMemory: resource.MustParse(e.cfg.MemoryLimit),
			},
		},
		VolumeMounts: []corev1.VolumeMount{
			{Name: "claim", MountPath: "/run/attempt", ReadOnly: true},
			{Name: kubernetesSessionVolumeName, MountPath: kubernetesSessionRoot},
			{Name: "tmp", MountPath: "/tmp"},
		},
	}
	if e.storageModeForTask(envelope.Task) == KubernetesStorageEphemeral {
		container.Resources.Requests[corev1.ResourceEphemeralStorage] = resource.MustParse(e.cfg.EphemeralStorageRequest)
		container.Resources.Limits[corev1.ResourceEphemeralStorage] = resource.MustParse(e.cfg.EphemeralStorageLimit)
	}
	if e.cfg.EnvSecretName != "" {
		container.EnvFrom = []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: e.cfg.EnvSecretName}}}}
	}
	podSpec := corev1.PodSpec{
		RestartPolicy:                corev1.RestartPolicyNever,
		ServiceAccountName:           e.cfg.ServiceAccountName,
		AutomountServiceAccountToken: &automountToken,
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot:   &runAsNonRoot,
			RunAsUser:      ptrInt64(10001),
			RunAsGroup:     ptrInt64(10001),
			FSGroup:        ptrInt64(10001),
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		Containers: []corev1.Container{container},
		Volumes: []corev1.Volume{
			{Name: "claim", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: name, DefaultMode: &secretMode, Items: []corev1.KeyToPath{{Key: kubernetesClaimFileName, Path: kubernetesClaimFileName, Mode: &secretMode}}}}},
			e.sessionVolume(envelope),
			{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		},
	}
	if e.cfg.ImagePullSecretName != "" {
		podSpec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: e.cfg.ImagePullSecretName}}
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.cfg.Namespace, Labels: copyStringMap(labels)},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			ActiveDeadlineSeconds:   &activeDeadline,
			TTLSecondsAfterFinished: &ttl,
			Template:                corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: copyStringMap(labels)}, Spec: podSpec},
		},
	}
	return secret, job, nil
}

func (e *KubernetesExecutor) attemptLabels(envelope AttemptEnvelope) (map[string]string, error) {
	values := map[string]string{
		kubernetesAttemptIDLabel:    envelope.AttemptID,
		kubernetesTaskIDLabel:       envelope.Task.ID,
		kubernetesRuntimeIDLabel:    envelope.RuntimeID,
		kubernetesControllerIDLabel: e.daemon.cfg.DaemonID,
	}
	for key, value := range values {
		if _, err := sanitizedKubernetesID(value); err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
	}
	return map[string]string{
		kubernetesAttemptPartOfLabel: kubernetesAttemptPartOf,
		kubernetesAttemptIDLabel:     envelope.AttemptID,
		kubernetesTaskIDLabel:        envelope.Task.ID,
		kubernetesRuntimeIDLabel:     envelope.RuntimeID,
		kubernetesSessionHashLabel:   attemptSessionHash(envelope.SessionKey),
		kubernetesControllerIDLabel:  e.daemon.cfg.DaemonID,
		kubernetesStorageModeLabel:   e.storageModeForTask(envelope.Task),
		kubernetesSessionKindLabel:   kubernetesSessionKind(envelope.Task),
	}, nil
}

func (e *KubernetesExecutor) ensureSecretOwner(ctx context.Context, name string, job *batchv1.Job) error {
	secret, err := e.client.CoreV1().Secrets(e.cfg.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	for _, ref := range secret.OwnerReferences {
		if ref.UID == job.UID && ref.Kind == "Job" {
			return nil
		}
	}
	controller := true
	blockDeletion := true
	secret.OwnerReferences = append(secret.OwnerReferences, metav1.OwnerReference{
		APIVersion:         "batch/v1",
		Kind:               "Job",
		Name:               job.Name,
		UID:                job.UID,
		Controller:         &controller,
		BlockOwnerDeletion: &blockDeletion,
	})
	_, err = e.client.CoreV1().Secrets(e.cfg.Namespace).Update(ctx, secret, metav1.UpdateOptions{})
	return err
}

func (e *KubernetesExecutor) RestoreAttempts(ctx context.Context) ([]restoredTaskAttempt, error) {
	selector := labels.Set{kubernetesAttemptPartOfLabel: kubernetesAttemptPartOf, kubernetesControllerIDLabel: e.daemon.cfg.DaemonID}.AsSelector().String()
	jobs, err := e.client.BatchV1().Jobs(e.cfg.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	var attempts []restoredTaskAttempt
	for i := range jobs.Items {
		job := &jobs.Items[i]
		if kubernetesJobTerminal(job) {
			continue
		}
		secret, err := e.client.CoreV1().Secrets(e.cfg.Namespace).Get(ctx, job.Name, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("read claim for active attempt %s: %w", job.Name, err)
		}
		envelope, err := ParseAttemptEnvelope(secret.Data[kubernetesClaimFileName])
		if err != nil {
			return nil, fmt.Errorf("decode claim for active attempt %s: %w", job.Name, err)
		}
		if err := e.ensureSecretOwner(ctx, secret.Name, job); err != nil {
			return nil, fmt.Errorf("restore Secret owner for active attempt %s: %w", job.Name, err)
		}
		attempts = append(attempts, restoredTaskAttempt{envelope: envelope, jobName: job.Name})
	}
	return attempts, nil
}

func (e *KubernetesExecutor) WaitRestored(ctx context.Context, attempt restoredTaskAttempt) (AttemptResult, error) {
	releaseSession, err := e.sessions.acquire(ctx, attempt.envelope.SessionKey)
	if err != nil {
		return AttemptResult{AttemptID: attempt.envelope.AttemptID, TaskID: attempt.envelope.Task.ID, Outcome: AttemptOutcomeInfrastructureFailed}, err
	}
	defer releaseSession()
	return e.wait(ctx, attempt)
}

func (e *KubernetesExecutor) wait(ctx context.Context, attempt restoredTaskAttempt) (AttemptResult, error) {
	result := AttemptResult{AttemptID: attempt.envelope.AttemptID, TaskID: attempt.envelope.Task.ID, Outcome: AttemptOutcomeInfrastructureFailed}
	for {
		job, err := e.client.BatchV1().Jobs(e.cfg.Namespace).Get(ctx, attempt.jobName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			if ctx.Err() != nil {
				return result, ctx.Err()
			}
			if err := sleepKubernetesAttempt(ctx, e.cfg.PollInterval); err != nil {
				return result, err
			}
			continue
		}
		status, statusErr := e.status(ctx, attempt.envelope.Task.ID)
		if statusErr == nil {
			if outcome, terminal := attemptOutcomeForTaskStatus(status); terminal {
				if job != nil && !kubernetesJobTerminal(job) {
					if err := e.deleteJobAndWait(ctx, job.Name, attempt.envelope.AttemptID); err != nil {
						return result, err
					}
				}
				result.Outcome = outcome
				if outcome == AttemptOutcomeCancelled {
					if err := e.ack(ctx, result.TaskID); err != nil {
						result.Outcome = AttemptOutcomeInfrastructureFailed
						return result, fmt.Errorf("acknowledge cancelled Kubernetes attempt: %w", err)
					}
				}
				return result, nil
			}
		}
		if apierrors.IsNotFound(err) {
			if statusErr != nil {
				if sleepErr := sleepKubernetesAttempt(ctx, e.cfg.PollInterval); sleepErr != nil {
					return result, sleepErr
				}
				continue
			}
			return e.failInfrastructure(ctx, result, "pod_lost", "Kubernetes attempt disappeared before reporting a terminal task", taskfailure.ReasonRuntimeOffline.String())
		}
		if kubernetesJobTerminal(job) {
			if statusErr != nil {
				if sleepErr := sleepKubernetesAttempt(ctx, e.cfg.PollInterval); sleepErr != nil {
					return result, sleepErr
				}
				continue
			}
			if e.sessionLockRejected(ctx, attempt.envelope.AttemptID) {
				result, err := e.failInfrastructure(ctx, result, kubernetesSessionTerminationMessage, "another attempt still holds the Kimi session writer lock", taskfailure.ReasonRuntimeOffline.String())
				if result.Outcome == AttemptOutcomeInfrastructureFailed {
					result.Outcome = AttemptOutcomeSessionLocked
				}
				return result, err
			}
			kind, message, reason := kubernetesJobFailure(job)
			return e.failInfrastructure(ctx, result, kind, message, reason)
		}
		if statusErr == nil {
			kind, ok := e.imagePullFailure(ctx, attempt.envelope.AttemptID)
			if ok {
				if err := e.deleteJobAndWait(ctx, job.Name, attempt.envelope.AttemptID); err != nil {
					return result, err
				}
				return e.failInfrastructure(ctx, result, kind, "Kubernetes worker image could not be pulled", taskfailure.ReasonRuntimeOffline.String())
			}
		}
		if err := sleepKubernetesAttempt(ctx, e.cfg.PollInterval); err != nil {
			return result, err
		}
	}
}

func (e *KubernetesExecutor) imagePullFailure(ctx context.Context, attemptID string) (string, bool) {
	pods, err := e.client.CoreV1().Pods(e.cfg.Namespace).List(ctx, metav1.ListOptions{LabelSelector: labels.Set{kubernetesAttemptIDLabel: attemptID}.AsSelector().String()})
	if err != nil {
		return "", false
	}
	for _, pod := range pods.Items {
		for _, status := range append(append([]corev1.ContainerStatus{}, pod.Status.InitContainerStatuses...), pod.Status.ContainerStatuses...) {
			if status.State.Waiting == nil {
				continue
			}
			switch status.State.Waiting.Reason {
			case "ImagePullBackOff", "ErrImagePull", "InvalidImageName":
				return "image_pull_failed", true
			}
		}
	}
	return "", false
}

func (e *KubernetesExecutor) failInfrastructure(ctx context.Context, result AttemptResult, kind, message, reason string) (AttemptResult, error) {
	status, err := e.status(ctx, result.TaskID)
	if err != nil {
		return result, fmt.Errorf("read task status before Kubernetes infrastructure report: %w", err)
	}
	if outcome, terminal := attemptOutcomeForTaskStatus(status); terminal {
		result.Outcome = outcome
		return result, nil
	}
	safeMessage := redact.Text(strings.TrimSpace(kind + ": " + message))
	if reportErr := e.fail(ctx, result.TaskID, safeMessage, reason); reportErr != nil {
		result.Outcome = AttemptOutcomeInfrastructureFailed
		return result, fmt.Errorf("report Kubernetes infrastructure failure: %w", reportErr)
	}
	result.Outcome = AttemptOutcomeInfrastructureFailed
	return result, fmt.Errorf("%s", safeMessage)
}

func (e *KubernetesExecutor) deleteJobAndWait(ctx context.Context, name, attemptID string) error {
	deleteCtx, cancel := context.WithTimeout(ctx, e.cfg.DeletionTimeout)
	defer cancel()
	propagation := metav1.DeletePropagationBackground
	err := e.client.BatchV1().Jobs(e.cfg.Namespace).Delete(deleteCtx, name, metav1.DeleteOptions{PropagationPolicy: &propagation})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete Kubernetes attempt: %w", err)
	}
	for {
		_, jobErr := e.client.BatchV1().Jobs(e.cfg.Namespace).Get(deleteCtx, name, metav1.GetOptions{})
		pods, podErr := e.client.CoreV1().Pods(e.cfg.Namespace).List(deleteCtx, metav1.ListOptions{LabelSelector: labels.Set{kubernetesAttemptIDLabel: attemptID}.AsSelector().String()})
		if apierrors.IsNotFound(jobErr) && podErr == nil && len(pods.Items) == 0 {
			return nil
		}
		if err := sleepKubernetesAttempt(deleteCtx, e.cfg.PollInterval); err != nil {
			return fmt.Errorf("wait for Kubernetes attempt deletion: %w", err)
		}
	}
}

func kubernetesJobTerminal(job *batchv1.Job) bool {
	if job == nil {
		return false
	}
	if job.Status.Succeeded > 0 || job.Status.Failed > 0 {
		return true
	}
	for _, condition := range job.Status.Conditions {
		if condition.Status == corev1.ConditionTrue && (condition.Type == batchv1.JobComplete || condition.Type == batchv1.JobFailed) {
			return true
		}
	}
	return false
}

func kubernetesJobFailure(job *batchv1.Job) (kind, message, reason string) {
	if job.Status.Succeeded > 0 {
		return "terminal_callback_missing", "Kubernetes worker exited without a terminal task callback", taskfailure.ReasonRuntimeOffline.String()
	}
	for _, condition := range job.Status.Conditions {
		if (condition.Type == batchv1.JobFailed || condition.Type == batchv1.JobFailureTarget) && condition.Status == corev1.ConditionTrue {
			if condition.Reason == "DeadlineExceeded" {
				return "deadline_exceeded", "Kubernetes attempt exceeded its active deadline", taskfailure.ReasonTimeout.String()
			}
			return "job_failed", "Kubernetes attempt failed: " + condition.Reason, taskfailure.ReasonRuntimeOffline.String()
		}
	}
	return "job_failed", "Kubernetes attempt failed before a terminal task callback", taskfailure.ReasonRuntimeOffline.String()
}

func attemptOutcomeForTaskStatus(status string) (AttemptOutcome, bool) {
	switch status {
	case "completed":
		return AttemptOutcomeCompleted, true
	case "failed":
		return AttemptOutcomeAgentFailed, true
	case "cancelled":
		return AttemptOutcomeCancelled, true
	default:
		return AttemptOutcomeInfrastructureFailed, false
	}
}

func sanitizedKubernetesError(action string, err error) string {
	return redact.Text(fmt.Sprintf("%s: %v", action, err))
}

func sleepKubernetesAttempt(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func copyStringMap(input map[string]string) map[string]string {
	output := make(map[string]string, len(input))
	for key, value := range input {
		output[key] = value
	}
	return output
}

func ptrInt64(value int64) *int64 { return &value }
