package daemon

import (
	"context"
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

const (
	KubernetesStoragePersistent = "persistent"
	KubernetesStorageEphemeral  = "ephemeral"

	kubernetesEphemeralChatLeaseName = "multica-ephemeral-chat-admission"
	kubernetesAdmissionLeaseDuration = 15 * time.Second
)

func (e *KubernetesExecutor) storageModeForTask(task Task) string {
	if task.ChatSessionID != "" {
		return e.cfg.ChatStorageMode
	}
	if task.AutopilotRunID != "" {
		return KubernetesStorageEphemeral
	}
	return KubernetesStoragePersistent
}

func kubernetesSessionKind(task Task) string {
	if task.ChatSessionID != "" {
		return "chat"
	}
	if task.IssueID != "" {
		return "issue"
	}
	if task.AutopilotRunID != "" {
		return "autopilot"
	}
	return "task"
}

func (e *KubernetesExecutor) sessionVolume(envelope AttemptEnvelope) corev1.Volume {
	if e.storageModeForTask(envelope.Task) == KubernetesStorageEphemeral {
		limit := resource.MustParse(e.cfg.EphemeralStorageLimit)
		return corev1.Volume{
			Name:         kubernetesSessionVolumeName,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &limit}},
		}
	}
	return corev1.Volume{
		Name: kubernetesSessionVolumeName,
		VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
			ClaimName: kubernetesSessionPVCName(envelope.SessionKey),
		}},
	}
}

func (e *KubernetesExecutor) createAttemptWithCapacity(ctx context.Context, envelope AttemptEnvelope, secret *corev1.Secret, job *batchv1.Job) (*corev1.Secret, *batchv1.Job, bool, error) {
	if e.storageModeForTask(envelope.Task) != KubernetesStorageEphemeral || e.cfg.MaxConcurrentEphemeralChats == 0 {
		createdSecret, createdJob, err := e.createAttemptResources(ctx, secret, job)
		return createdSecret, createdJob, false, err
	}
	release, err := e.acquireEphemeralChatLease(ctx, envelope.AttemptID)
	if err != nil {
		return nil, nil, false, fmt.Errorf("acquire ephemeral chat admission lease: %w", err)
	}
	defer release()
	active, err := e.countActiveEphemeralChats(ctx)
	if err != nil {
		return nil, nil, false, fmt.Errorf("count active ephemeral chats: %w", err)
	}
	if active >= e.cfg.MaxConcurrentEphemeralChats {
		reason := fmt.Sprintf("ephemeral chat capacity (%d/%d)", active, e.cfg.MaxConcurrentEphemeralChats)
		if err := e.deferTask(ctx, envelope.Task, reason, e.cfg.PollInterval); err != nil {
			return nil, nil, false, fmt.Errorf("defer ephemeral chat: %w", err)
		}
		e.logger.Info("ephemeral chat deferred until capacity is available", "task", envelope.Task.ID, "active", active, "limit", e.cfg.MaxConcurrentEphemeralChats)
		return nil, nil, true, nil
	}
	createdSecret, createdJob, err := e.createAttemptResources(ctx, secret, job)
	return createdSecret, createdJob, false, err
}

func (e *KubernetesExecutor) createAttemptResources(ctx context.Context, secret *corev1.Secret, job *batchv1.Job) (*corev1.Secret, *batchv1.Job, error) {
	createdSecret, err := e.client.CoreV1().Secrets(e.cfg.Namespace).Create(ctx, secret, metav1.CreateOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("create attempt Secret: %w", err)
	}
	createdJob, err := e.client.BatchV1().Jobs(e.cfg.Namespace).Create(ctx, job, metav1.CreateOptions{})
	if err != nil {
		_ = e.client.CoreV1().Secrets(e.cfg.Namespace).Delete(context.Background(), secret.Name, metav1.DeleteOptions{})
		return nil, nil, fmt.Errorf("create attempt Job: %w", err)
	}
	return createdSecret, createdJob, nil
}

func (e *KubernetesExecutor) countActiveEphemeralChats(ctx context.Context) (int, error) {
	selector := labels.Set{
		kubernetesAttemptPartOfLabel: kubernetesAttemptPartOf,
		kubernetesStorageModeLabel:   KubernetesStorageEphemeral,
		kubernetesSessionKindLabel:   "chat",
	}.AsSelector().String()
	jobs, err := e.client.BatchV1().Jobs(e.cfg.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return 0, err
	}
	active := 0
	for i := range jobs.Items {
		if !kubernetesJobTerminal(&jobs.Items[i]) {
			active++
		}
	}
	return active, nil
}

func (e *KubernetesExecutor) acquireEphemeralChatLease(ctx context.Context, attemptID string) (func(), error) {
	identity := strings.TrimSpace(e.daemon.cfg.DaemonID) + "-" + attemptID
	leases := e.client.CoordinationV1().Leases(e.cfg.Namespace)
	for {
		now := metav1.NewMicroTime(e.now().UTC())
		lease, err := leases.Get(ctx, kubernetesEphemeralChatLeaseName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			lease = &coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: kubernetesEphemeralChatLeaseName, Namespace: e.cfg.Namespace},
				Spec: coordinationv1.LeaseSpec{
					HolderIdentity:       &identity,
					LeaseDurationSeconds: admissionLeaseDurationSeconds(),
					AcquireTime:          &now,
					RenewTime:            &now,
				},
			}
			if _, err = leases.Create(ctx, lease, metav1.CreateOptions{}); err == nil {
				return e.releaseEphemeralChatLease(identity), nil
			}
			if !apierrors.IsAlreadyExists(err) {
				return nil, err
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		available := lease.Spec.HolderIdentity == nil || strings.TrimSpace(*lease.Spec.HolderIdentity) == "" ||
			lease.Spec.RenewTime == nil || lease.Spec.LeaseDurationSeconds == nil ||
			!now.Time.Before(lease.Spec.RenewTime.Add(time.Duration(*lease.Spec.LeaseDurationSeconds)*time.Second))
		if available {
			lease.Spec.HolderIdentity = &identity
			lease.Spec.LeaseDurationSeconds = admissionLeaseDurationSeconds()
			if lease.Spec.AcquireTime == nil || lease.Spec.RenewTime == nil || now.Time.After(lease.Spec.RenewTime.Add(kubernetesAdmissionLeaseDuration)) {
				lease.Spec.AcquireTime = &now
			}
			lease.Spec.RenewTime = &now
			if _, err = leases.Update(ctx, lease, metav1.UpdateOptions{}); err == nil {
				return e.releaseEphemeralChatLease(identity), nil
			}
			if !apierrors.IsConflict(err) {
				return nil, err
			}
		}
		if err := sleepKubernetesAttempt(ctx, e.cfg.PollInterval); err != nil {
			return nil, err
		}
	}
}

func admissionLeaseDurationSeconds() *int32 {
	seconds := int32(kubernetesAdmissionLeaseDuration / time.Second)
	return &seconds
}

func (e *KubernetesExecutor) releaseEphemeralChatLease(identity string) func() {
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		leases := e.client.CoordinationV1().Leases(e.cfg.Namespace)
		lease, err := leases.Get(ctx, kubernetesEphemeralChatLeaseName, metav1.GetOptions{})
		if err != nil || lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != identity {
			return
		}
		lease.Spec.HolderIdentity = nil
		now := metav1.NewMicroTime(e.now().UTC())
		lease.Spec.RenewTime = &now
		_, _ = leases.Update(ctx, lease, metav1.UpdateOptions{})
	}
}
