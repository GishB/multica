package daemon

import (
	"context"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

type kubernetesSessionPVCEntry struct {
	pvc      *corev1.PersistentVolumeClaim
	lastUsed time.Time
}

func (e *KubernetesExecutor) sessionGCLoop(ctx context.Context) {
	if e.cfg.SessionTTL == 0 && e.cfg.SessionMaxCount == 0 {
		e.logger.Info("kubernetes session gc: disabled")
		return
	}
	e.logger.Info("kubernetes session gc: started", "interval", e.cfg.SessionGCInterval, "ttl", e.cfg.SessionTTL, "max_count", e.cfg.SessionMaxCount)
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return
	case <-timer.C:
		e.collectSessionPVCs(ctx, e.now())
	}
	ticker := time.NewTicker(e.cfg.SessionGCInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.collectSessionPVCs(ctx, e.now())
		}
	}
}

func (e *KubernetesExecutor) collectSessionPVCs(ctx context.Context, now time.Time) {
	pvcs, err := e.listSessionPVCs(ctx)
	if err != nil {
		e.logger.Warn("kubernetes session gc: list PVCs failed", "error", err)
		return
	}
	for i := range pvcs {
		if ctx.Err() != nil {
			return
		}
		if err := e.collectSessionPVC(ctx, &pvcs[i], now); err != nil {
			e.logger.Warn("kubernetes session gc: collect PVC failed", "pvc", pvcs[i].Name, "error", err)
		}
	}
	if e.cfg.SessionMaxCount > 0 {
		e.collectSessionPVCsByCount(ctx, now)
	}
}

func (e *KubernetesExecutor) collectSessionPVCsByCount(ctx context.Context, now time.Time) {
	pvcs, err := e.listSessionPVCs(ctx)
	if err != nil {
		e.logger.Warn("kubernetes session gc: list PVCs for FIFO failed", "error", err)
		return
	}
	entries := make([]kubernetesSessionPVCEntry, 0, len(pvcs))
	for i := range pvcs {
		_, lastUsed, ok := e.sessionPVCMetadata(&pvcs[i])
		if ok {
			entries = append(entries, kubernetesSessionPVCEntry{pvc: &pvcs[i], lastUsed: lastUsed})
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].lastUsed.Equal(entries[j].lastUsed) {
			return entries[i].pvc.Name < entries[j].pvc.Name
		}
		return entries[i].lastUsed.Before(entries[j].lastUsed)
	})
	remaining := len(entries)
	for _, entry := range entries {
		if remaining <= e.cfg.SessionMaxCount || ctx.Err() != nil {
			return
		}
		deleted, err := e.deleteSessionPVC(ctx, entry.pvc, now, false, "fifo")
		if err != nil {
			e.logger.Warn("kubernetes session gc: FIFO collect PVC failed", "pvc", entry.pvc.Name, "error", err)
			continue
		}
		if deleted {
			remaining--
		}
	}
}

func (e *KubernetesExecutor) listSessionPVCs(ctx context.Context) ([]corev1.PersistentVolumeClaim, error) {
	selector := labels.Set{kubernetesAttemptPartOfLabel: kubernetesAttemptPartOf}.AsSelector().String()
	pvcs, err := e.client.CoreV1().PersistentVolumeClaims(e.cfg.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	return pvcs.Items, nil
}

func (e *KubernetesExecutor) collectSessionPVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim, now time.Time) error {
	_, err := e.deleteSessionPVC(ctx, pvc, now, true, "ttl")
	return err
}

func (e *KubernetesExecutor) deleteSessionPVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim, now time.Time, requireExpired bool, reason string) (bool, error) {
	sessionKey, _, eligible := e.sessionPVCMetadata(pvc)
	if eligible && requireExpired {
		sessionKey, _, eligible = e.expiredSessionPVC(pvc, now)
	}
	if !eligible {
		return false, nil
	}
	releaseSession, err := e.sessions.acquire(ctx, sessionKey)
	if err != nil {
		return false, err
	}
	defer releaseSession()

	current, err := e.client.CoreV1().PersistentVolumeClaims(e.cfg.Namespace).Get(ctx, pvc.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, lastUsed, eligible := e.sessionPVCMetadata(current)
	if eligible && requireExpired {
		_, lastUsed, eligible = e.expiredSessionPVC(current, now)
	}
	if !eligible || current.UID != pvc.UID {
		return false, nil
	}
	selector := labels.Set{
		kubernetesAttemptPartOfLabel: kubernetesAttemptPartOf,
		kubernetesSessionHashLabel:   attemptSessionHash(sessionKey),
	}.AsSelector().String()
	jobs, err := e.client.BatchV1().Jobs(e.cfg.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return false, err
	}
	for i := range jobs.Items {
		if !kubernetesJobTerminal(&jobs.Items[i]) {
			return false, nil
		}
	}
	pods, err := e.client.CoreV1().Pods(e.cfg.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return false, err
	}
	for i := range pods.Items {
		if pods.Items[i].Status.Phase != corev1.PodSucceeded && pods.Items[i].Status.Phase != corev1.PodFailed {
			return false, nil
		}
	}
	if err := e.client.CoreV1().PersistentVolumeClaims(e.cfg.Namespace).Delete(ctx, current.Name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &current.UID},
	}); apierrors.IsNotFound(err) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	e.logger.Info("kubernetes session gc: deleted PVC", "pvc", current.Name, "last_used", lastUsed, "reason", reason)
	return true, nil
}

func (e *KubernetesExecutor) expiredSessionPVC(pvc *corev1.PersistentVolumeClaim, now time.Time) (string, time.Time, bool) {
	sessionKey, lastUsed, ok := e.sessionPVCMetadata(pvc)
	if !ok || e.cfg.SessionTTL == 0 || now.Before(lastUsed.Add(e.cfg.SessionTTL)) {
		return "", time.Time{}, false
	}
	return sessionKey, lastUsed, true
}

func (e *KubernetesExecutor) sessionPVCMetadata(pvc *corev1.PersistentVolumeClaim) (string, time.Time, bool) {
	if pvc.DeletionTimestamp != nil {
		return "", time.Time{}, false
	}
	sessionKey := strings.TrimSpace(pvc.Annotations[kubernetesSessionKeyAnnotation])
	if sessionKey == "" ||
		pvc.Name != kubernetesSessionPVCName(sessionKey) ||
		pvc.Labels[kubernetesAttemptPartOfLabel] != kubernetesAttemptPartOf ||
		pvc.Labels[kubernetesSessionHashLabel] != attemptSessionHash(sessionKey) {
		return "", time.Time{}, false
	}
	lastUsed := pvc.CreationTimestamp.Time
	if value := strings.TrimSpace(pvc.Annotations[kubernetesSessionLastUsedAnnotation]); value != "" {
		parsed, err := time.Parse(time.RFC3339Nano, value)
		if err != nil {
			return "", time.Time{}, false
		}
		lastUsed = parsed
	}
	if lastUsed.IsZero() {
		return "", time.Time{}, false
	}
	return sessionKey, lastUsed, true
}
