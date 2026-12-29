package daemon

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type claimedTaskExecutorFunc func(context.Context, Task, int) (AttemptResult, error)

func (f claimedTaskExecutorFunc) Execute(ctx context.Context, task Task, slot int) (AttemptResult, error) {
	return f(ctx, task, slot)
}

func TestHandleTaskUsesConfiguredExecutor(t *testing.T) {
	d := New(Config{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	called := 0
	d.executor = claimedTaskExecutorFunc(func(_ context.Context, task Task, slot int) (AttemptResult, error) {
		called++
		if task.ID != "task-executor" || slot != 3 {
			t.Fatalf("unexpected dispatch: task=%s slot=%d", task.ID, slot)
		}
		return AttemptResult{TaskID: task.ID, Outcome: AttemptOutcomeCompleted}, nil
	})
	d.runner = taskRunnerFunc(func(context.Context, Task, string, int, *slog.Logger) (TaskResult, error) {
		t.Fatal("local runner called through custom executor")
		return TaskResult{}, nil
	})
	d.handleTask(context.Background(), Task{ID: "task-executor"}, 3)
	if called != 1 {
		t.Fatalf("executor calls = %d, want 1", called)
	}
}

func TestAttemptSessionKey(t *testing.T) {
	base := validAttemptEnvelope().Task
	issue, err := attemptSessionKey(base)
	if err != nil || issue != "workspace-1/agent-1/issue:issue-1" {
		t.Fatalf("issue key = %q, err=%v", issue, err)
	}
	chat := base
	chat.IssueID = ""
	chat.ChatSessionID = "chat-1"
	chatKey, err := attemptSessionKey(chat)
	if err != nil || chatKey != "workspace-1/agent-1/chat:chat-1" {
		t.Fatalf("chat key = %q, err=%v", chatKey, err)
	}
	autopilot := base
	autopilot.IssueID = ""
	autopilot.AutopilotRunID = "run-1"
	autopilotKey, err := attemptSessionKey(autopilot)
	if err != nil || autopilotKey != "workspace-1/agent-1/autopilot:run-1" {
		t.Fatalf("autopilot key = %q, err=%v", autopilotKey, err)
	}
	ambiguous := base
	ambiguous.ChatSessionID = "chat-1"
	if _, err := attemptSessionKey(ambiguous); err == nil {
		t.Fatal("accepted a task with both issue and chat identities")
	}
}

func TestRecoverOrphansAfterStartupSkipsKubernetesWorkers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		executor  string
		wantCalls int
	}{
		{name: "local", executor: TaskExecutorLocal, wantCalls: 1},
		{name: "kubernetes", executor: TaskExecutorKubernetes, wantCalls: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls++
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"orphaned":0,"retried":0}`))
			}))
			t.Cleanup(srv.Close)
			d := New(Config{ServerBaseURL: srv.URL, TaskExecutor: tc.executor}, slog.New(slog.NewTextHandler(io.Discard, nil)))
			d.client.SetToken("mul_test")
			d.recoverOrphansAfterStartup(context.Background(), []string{"runtime-1"})
			if calls != tc.wantCalls {
				t.Fatalf("recover-orphans calls = %d, want %d", calls, tc.wantCalls)
			}
		})
	}
}

type fakeRestoredTaskExecutor struct {
	attempts []restoredTaskAttempt
	started  chan string
	release  chan struct{}
}

func (f *fakeRestoredTaskExecutor) Execute(context.Context, Task, int) (AttemptResult, error) {
	return AttemptResult{}, nil
}

func (f *fakeRestoredTaskExecutor) RestoreAttempts(context.Context) ([]restoredTaskAttempt, error) {
	return f.attempts, nil
}

func (f *fakeRestoredTaskExecutor) WaitRestored(ctx context.Context, attempt restoredTaskAttempt) (AttemptResult, error) {
	f.started <- attempt.envelope.AttemptID
	select {
	case <-f.release:
		return AttemptResult{AttemptID: attempt.envelope.AttemptID, TaskID: attempt.envelope.Task.ID, Outcome: AttemptOutcomeCompleted}, nil
	case <-ctx.Done():
		return AttemptResult{AttemptID: attempt.envelope.AttemptID, TaskID: attempt.envelope.Task.ID, Outcome: AttemptOutcomeCancelled}, ctx.Err()
	}
}

func TestRestoreClaimedTasksReservesCapacityUntilTerminal(t *testing.T) {
	first := validAttemptEnvelope()
	second := validAttemptEnvelope()
	second.AttemptID = "attempt-2"
	second.Task.ID = "task-2"
	executor := &fakeRestoredTaskExecutor{
		attempts: []restoredTaskAttempt{{envelope: first}, {envelope: second}},
		started:  make(chan string, 2),
		release:  make(chan struct{}),
	}
	d := New(Config{MaxConcurrentTasks: 2}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.executor = executor
	sem := newTaskSlotSemaphore(2)
	wakeup := make(chan struct{}, 1)
	var taskWG sync.WaitGroup
	if err := d.restoreClaimedTasks(context.Background(), sem, wakeup, &taskWG); err != nil {
		t.Fatalf("restore attempts: %v", err)
	}
	seen := map[string]bool{}
	for range 2 {
		select {
		case id := <-executor.started:
			seen[id] = true
		case <-time.After(2 * time.Second):
			t.Fatal("restored attempts did not start")
		}
	}
	if !seen["attempt-1"] || !seen["attempt-2"] {
		t.Fatalf("started attempts = %v", seen)
	}
	if len(sem) != 0 || d.activeTasks.Load() != 2 {
		t.Fatalf("capacity leaked: slots=%d active=%d", len(sem), d.activeTasks.Load())
	}
	close(executor.release)
	taskWG.Wait()
	if len(sem) != 2 || d.activeTasks.Load() != 0 {
		t.Fatalf("capacity not restored: slots=%d active=%d", len(sem), d.activeTasks.Load())
	}
}
