package daemon

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/multica-ai/multica/server/internal/daemon/execenv"
)

func attemptWriterLockPathForTest(d *Daemon, envelope AttemptEnvelope) string {
	root := d.cfg.WorkspacesRoot
	if envelope.Restore != nil && envelope.Restore.KimiCodeHome != "" {
		root = filepath.Dir(envelope.Restore.KimiCodeHome)
	}
	return filepath.Join(root, ".multica-session-writer-"+attemptSessionHash(envelope.SessionKey)+".lock")
}

func TestRunAttemptSessionLockedDoesNotStartWriter(t *testing.T) {
	d := newAttemptTestDaemon(t, "http://unused.invalid", io.Discard)
	envelope := validAttemptEnvelope()
	lock, locked, err := execenv.TryAcquireSessionWriterLock(attemptWriterLockPathForTest(d, envelope))
	if err != nil || !locked {
		t.Fatalf("acquire existing writer: locked=%t err=%v", locked, err)
	}
	defer lock.Release()
	runs := 0
	d.runner = taskRunnerFunc(func(context.Context, Task, string, int, *slog.Logger) (TaskResult, error) {
		runs++
		return TaskResult{Status: "completed"}, nil
	})
	result, err := d.RunAttempt(context.Background(), envelope)
	if err == nil || result.Outcome != AttemptOutcomeSessionLocked || runs != 0 {
		t.Fatalf("result=%+v err=%v runs=%d", result, err, runs)
	}
	requireAttemptOutcome(t, err, AttemptOutcomeSessionLocked)
}

func TestRunAttemptChecksKimiRolloutBeforeResume(t *testing.T) {
	for _, tc := range []struct {
		name       string
		writeLog   bool
		wantResume bool
	}{
		{name: "present rollout", writeLog: true, wantResume: true},
		{name: "missing rollout", writeLog: false, wantResume: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if strings.HasSuffix(r.URL.Path, "/status") {
					_, _ = w.Write([]byte(`{"status":"running"}`))
					return
				}
				_, _ = w.Write([]byte(`{}`))
			}))
			defer srv.Close()
			d := newAttemptTestDaemon(t, srv.URL, io.Discard)
			kimiHome := filepath.Join(t.TempDir(), "kimi")
			priorWorkDir := filepath.Join(t.TempDir(), "workdir")
			if tc.writeLog {
				dir := filepath.Join(kimiHome, "sessions", "workspace", "session-prior", "agents", "main")
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "wire.jsonl"), []byte("{}\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			d.runner = taskRunnerFunc(func(_ context.Context, task Task, _ string, _ int, _ *slog.Logger) (TaskResult, error) {
				if got := task.PriorSessionID != ""; got != tc.wantResume {
					t.Errorf("resume present = %t, want %t", got, tc.wantResume)
				}
				if !tc.wantResume && !task.PriorSessionResumeUnavailable {
					t.Error("missing rollout did not surface resume-unavailable notice")
				}
				return TaskResult{Status: "completed", Comment: "done"}, nil
			})
			envelope := validAttemptEnvelope()
			envelope.Task.PriorSessionID = "session-prior"
			envelope.Task.PriorWorkDir = priorWorkDir
			envelope.Restore = &AttemptRestore{WorkDir: priorWorkDir, KimiCodeHome: kimiHome}
			result, err := d.RunAttempt(context.Background(), envelope)
			if err != nil || result.Outcome != AttemptOutcomeCompleted {
				t.Fatalf("result=%+v err=%v", result, err)
			}
		})
	}
}

func TestAttemptWriterLockIsReleasedForNextAttempt(t *testing.T) {
	d := newAttemptTestDaemon(t, "http://unused.invalid", io.Discard)
	envelope := validAttemptEnvelope()
	path := attemptWriterLockPathForTest(d, envelope)
	first, locked, err := execenv.TryAcquireSessionWriterLock(path)
	if err != nil || !locked {
		t.Fatalf("first lock: locked=%t err=%v", locked, err)
	}
	if _, locked, err := execenv.TryAcquireSessionWriterLock(path); err != nil || locked {
		t.Fatalf("second lock: locked=%t err=%v", locked, err)
	}
	first.Release()
	second, locked, err := execenv.TryAcquireSessionWriterLock(path)
	if err != nil || !locked {
		t.Fatalf("lock after release: locked=%t err=%v", locked, err)
	}
	second.Release()
}
