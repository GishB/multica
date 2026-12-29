package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
)

type claimedTaskExecutor interface {
	Execute(context.Context, Task, int) (AttemptResult, error)
}

type restoredTaskAttempt struct {
	envelope AttemptEnvelope
	jobName  string
}

type restoredTaskExecutor interface {
	RestoreAttempts(context.Context) ([]restoredTaskAttempt, error)
	WaitRestored(context.Context, restoredTaskAttempt) (AttemptResult, error)
}

type localTaskExecutor struct {
	daemon *Daemon
}

func (e localTaskExecutor) Execute(ctx context.Context, task Task, slot int) (AttemptResult, error) {
	return e.daemon.executeClaimedTask(ctx, task, slot)
}

func (d *Daemon) claimedTaskExecutor() claimedTaskExecutor {
	if d.executor != nil {
		return d.executor
	}
	return localTaskExecutor{daemon: d}
}

func attemptSessionKey(task Task) (string, error) {
	if err := validateTaskIdentity(task); err != nil {
		return "", err
	}
	base := task.WorkspaceID + "/" + task.AgentID + "/"
	switch {
	case task.IssueID != "" && task.ChatSessionID == "":
		return base + "issue:" + task.IssueID, nil
	case task.ChatSessionID != "" && task.IssueID == "":
		return base + "chat:" + task.ChatSessionID, nil
	case task.AutopilotRunID != "" && task.IssueID == "" && task.ChatSessionID == "":
		return base + "autopilot:" + task.AutopilotRunID, nil
	default:
		return "", fmt.Errorf("task must identify exactly one issue, chat session, or autopilot run")
	}
}

func attemptSessionHash(sessionKey string) string {
	sum := sha256.Sum256([]byte(sessionKey))
	return hex.EncodeToString(sum[:16])
}

func sanitizedKubernetesID(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" || len(value) > 63 {
		return "", fmt.Errorf("identifier must contain between 1 and 63 characters")
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return "", fmt.Errorf("identifier contains unsupported characters")
	}
	return value, nil
}

func (d *Daemon) recoverOrphansAfterStartup(ctx context.Context, runtimeIDs []string) {
	// Live Kubernetes Jobs are restored by pollLoop; failing their tasks here
	// would terminate those workers before reconcile. Local tasks need recovery.
	if d.cfg.TaskExecutor == TaskExecutorKubernetes {
		return
	}
	for _, rid := range runtimeIDs {
		if err := d.client.RecoverOrphans(ctx, rid); err != nil {
			d.logger.Warn("recover-orphans failed", "runtime_id", rid, "error", err)
		}
	}
}

func (d *Daemon) restoreClaimedTasks(ctx context.Context, sem chan int, wakeup chan struct{}, taskWG *sync.WaitGroup) error {
	executor, ok := d.executor.(restoredTaskExecutor)
	if !ok {
		return nil
	}
	attempts, err := executor.RestoreAttempts(ctx)
	if err != nil {
		return fmt.Errorf("restore claimed task attempts: %w", err)
	}
	if len(attempts) > cap(sem) {
		return fmt.Errorf("restored attempts (%d) exceed configured capacity (%d)", len(attempts), cap(sem))
	}
	for _, attempt := range attempts {
		slot := <-sem
		taskWG.Add(1)
		d.activeTasks.Add(1)
		go func() {
			defer taskWG.Done()
			defer d.activeTasks.Add(-1)
			defer func() {
				sem <- slot
				signalPollerWakeup(wakeup)
			}()
			result, err := executor.WaitRestored(ctx, attempt)
			if err != nil && ctx.Err() == nil {
				d.logger.Error("restored attempt failed", "task", result.TaskID, "attempt_id", result.AttemptID, "outcome", result.Outcome, "error", err)
			}
		}()
	}
	return nil
}
