package daemon

import (
	"context"
	"fmt"
	"path"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/util/retry"
)

func kubernetesSessionPVCName(sessionKey string) string {
	return "mca-session-" + attemptSessionHash(sessionKey)
}

func (e *KubernetesExecutor) buildSessionPVC(sessionKey string) *corev1.PersistentVolumeClaim {
	storageClass := e.cfg.StorageClassName
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      kubernetesSessionPVCName(sessionKey),
			Namespace: e.cfg.Namespace,
			Labels: map[string]string{
				kubernetesAttemptPartOfLabel: kubernetesAttemptPartOf,
				kubernetesSessionHashLabel:   attemptSessionHash(sessionKey),
			},
			Annotations: map[string]string{
				kubernetesSessionKeyAnnotation:      sessionKey,
				kubernetesSessionLastUsedAnnotation: e.now().UTC().Format(time.RFC3339Nano),
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: &storageClass,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(e.cfg.SessionStorageSize)},
			},
		},
	}
}

func (e *KubernetesExecutor) ensureSessionPVC(ctx context.Context, sessionKey string) error {
	desired := e.buildSessionPVC(sessionKey)
	_, err := e.client.CoreV1().PersistentVolumeClaims(e.cfg.Namespace).Create(ctx, desired, metav1.CreateOptions{})
	if err == nil {
		return nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return err
	}
	lastUsed := desired.Annotations[kubernetesSessionLastUsedAnnotation]
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, getErr := e.client.CoreV1().PersistentVolumeClaims(e.cfg.Namespace).Get(ctx, desired.Name, metav1.GetOptions{})
		if getErr != nil {
			return getErr
		}
		if existing.Labels[kubernetesSessionHashLabel] != desired.Labels[kubernetesSessionHashLabel] ||
			existing.Annotations[kubernetesSessionKeyAnnotation] != sessionKey {
			return fmt.Errorf("session PVC %s has different ownership metadata", desired.Name)
		}
		if existing.Annotations[kubernetesSessionLastUsedAnnotation] == lastUsed {
			return nil
		}
		existing.Annotations = copyStringMap(existing.Annotations)
		existing.Annotations[kubernetesSessionLastUsedAnnotation] = lastUsed
		_, updateErr := e.client.CoreV1().PersistentVolumeClaims(e.cfg.Namespace).Update(ctx, existing, metav1.UpdateOptions{})
		return updateErr
	})
}

func (e *KubernetesExecutor) waitForSessionJobs(ctx context.Context, sessionKey string) error {
	selector := labels.Set{
		kubernetesAttemptPartOfLabel: kubernetesAttemptPartOf,
		kubernetesSessionHashLabel:   attemptSessionHash(sessionKey),
	}.AsSelector().String()
	for {
		jobs, err := e.client.BatchV1().Jobs(e.cfg.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
		if err != nil {
			return err
		}
		active := false
		for i := range jobs.Items {
			if !kubernetesJobTerminal(&jobs.Items[i]) {
				active = true
				break
			}
		}
		if !active {
			return nil
		}
		if err := sleepKubernetesAttempt(ctx, e.cfg.PollInterval); err != nil {
			return err
		}
	}
}

func (e *KubernetesExecutor) sessionLockRejected(ctx context.Context, attemptID string) bool {
	pods, err := e.client.CoreV1().Pods(e.cfg.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: labels.Set{kubernetesAttemptIDLabel: attemptID}.AsSelector().String(),
	})
	if err != nil {
		return false
	}
	for _, pod := range pods.Items {
		for _, status := range pod.Status.ContainerStatuses {
			if status.State.Terminated != nil && strings.TrimSpace(status.State.Terminated.Message) == kubernetesSessionTerminationMessage {
				return true
			}
		}
	}
	return false
}

func kubernetesAttemptRestore(task Task) (*AttemptRestore, error) {
	workDir := strings.TrimSpace(task.PriorWorkDir)
	if workDir != "" {
		workDir = path.Clean(workDir)
		if !strings.HasPrefix(workDir, kubernetesWorkspacesRoot+"/") {
			return nil, fmt.Errorf("prior workdir is outside the Kubernetes session storage root")
		}
	}
	return &AttemptRestore{WorkDir: workDir, KimiCodeHome: kubernetesKimiHome}, nil
}

type kubernetesSessionLockEntry struct {
	token chan struct{}
	refs  int
}

type kubernetesSessionLocks struct {
	mu      sync.Mutex
	entries map[string]*kubernetesSessionLockEntry
}

func (l *kubernetesSessionLocks) acquire(ctx context.Context, key string) (func(), error) {
	l.mu.Lock()
	if l.entries == nil {
		l.entries = make(map[string]*kubernetesSessionLockEntry)
	}
	entry := l.entries[key]
	if entry == nil {
		entry = &kubernetesSessionLockEntry{token: make(chan struct{}, 1)}
		l.entries[key] = entry
	}
	entry.refs++
	l.mu.Unlock()

	select {
	case entry.token <- struct{}{}:
	case <-ctx.Done():
		l.releaseReference(key, entry)
		return nil, ctx.Err()
	}
	return func() {
		<-entry.token
		l.releaseReference(key, entry)
	}, nil
}

func (l *kubernetesSessionLocks) releaseReference(key string, entry *kubernetesSessionLockEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	entry.refs--
	if entry.refs == 0 {
		delete(l.entries, key)
	}
}
