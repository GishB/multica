package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multica-ai/multica/server/internal/cli"
)

func validAttemptEnvelope() AttemptEnvelope {
	return AttemptEnvelope{
		Version:    AttemptEnvelopeVersion,
		AttemptID:  "attempt-1",
		Provider:   "kimi",
		RuntimeID:  "runtime-1",
		SessionKey: "workspace-1/agent-1/issue:issue-1",
		Task: Task{
			ID:          "task-1",
			AgentID:     "agent-1",
			RuntimeID:   "runtime-1",
			WorkspaceID: "workspace-1",
			IssueID:     "issue-1",
			AuthToken:   "mat_task_secret",
			Agent: &AgentData{
				ID:   "agent-1",
				Name: "attempt-agent",
			},
		},
	}
}

func writeAttemptEnvelopeFile(t *testing.T, body []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "claim.json")
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatalf("write claim: %v", err)
	}
	return path
}

func requireAttemptOutcome(t *testing.T, err error, outcome AttemptOutcome) {
	t.Helper()
	var attemptErr *AttemptError
	if !errors.As(err, &attemptErr) {
		t.Fatalf("error %v is not AttemptError", err)
	}
	if attemptErr.Outcome != outcome {
		t.Fatalf("attempt error outcome = %s, want %s", attemptErr.Outcome, outcome)
	}
}

func TestAttemptEnvelopeRoundTrip(t *testing.T) {
	envelope := validAttemptEnvelope()
	envelope.Restore = &AttemptRestore{WorkDir: filepath.Join(t.TempDir(), "work"), KimiCodeHome: filepath.Join(t.TempDir(), "kimi")}
	body, err := MarshalAttemptEnvelope(envelope)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	got, err := LoadAttemptEnvelope(writeAttemptEnvelopeFile(t, body))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !reflect.DeepEqual(got, envelope) {
		t.Fatalf("round trip mismatch\ngot:  %#v\nwant: %#v", got, envelope)
	}
}

func TestAttemptEnvelopeRejectsInvalidClaims(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*AttemptEnvelope)
	}{
		{"version", func(e *AttemptEnvelope) { e.Version++ }},
		{"attempt id", func(e *AttemptEnvelope) { e.AttemptID = "" }},
		{"provider", func(e *AttemptEnvelope) { e.Provider = "codex" }},
		{"runtime", func(e *AttemptEnvelope) { e.RuntimeID = "runtime-2" }},
		{"session key", func(e *AttemptEnvelope) { e.SessionKey = "" }},
		{"task id", func(e *AttemptEnvelope) { e.Task.ID = "" }},
		{"workspace", func(e *AttemptEnvelope) { e.Task.WorkspaceID = "" }},
		{"agent payload", func(e *AttemptEnvelope) { e.Task.Agent = nil }},
		{"agent identity", func(e *AttemptEnvelope) { e.Task.Agent.ID = "agent-2" }},
		{"missing task token", func(e *AttemptEnvelope) { e.Task.AuthToken = "" }},
		{"owner token", func(e *AttemptEnvelope) { e.Task.AuthToken = "mul_owner" }},
		{"relative workdir", func(e *AttemptEnvelope) { e.Restore = &AttemptRestore{WorkDir: "relative/work"} }},
		{"relative kimi home", func(e *AttemptEnvelope) { e.Restore = &AttemptRestore{KimiCodeHome: "relative/kimi"} }},
		{"conflicting workdir", func(e *AttemptEnvelope) {
			e.Task.PriorWorkDir = filepath.Join(string(filepath.Separator), "prior")
			e.Restore = &AttemptRestore{WorkDir: filepath.Join(string(filepath.Separator), "other")}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			envelope := validAttemptEnvelope()
			tc.mutate(&envelope)
			_, err := MarshalAttemptEnvelope(envelope)
			requireAttemptOutcome(t, err, AttemptOutcomeInvalidClaim)
		})
	}
}

func TestLoadAttemptEnvelopeRejectsMalformedAndTrailingJSON(t *testing.T) {
	valid, err := MarshalAttemptEnvelope(validAttemptEnvelope())
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string][]byte{
		"malformed": []byte(`{"version":1,"task":`),
		"unknown":   append(valid[:len(valid)-1], []byte(`,"unknown":"value"}`)...),
		"trailing":  append(append([]byte(nil), valid...), []byte(`{}`)...),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadAttemptEnvelope(writeAttemptEnvelopeFile(t, body))
			requireAttemptOutcome(t, err, AttemptOutcomeInvalidClaim)
		})
	}
}

func TestAttemptEnvelopeSizeLimit(t *testing.T) {
	envelope := validAttemptEnvelope()
	envelope.Task.ChatMessage = strings.Repeat("x", MaxAttemptEnvelopeBytes)
	oversized, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	padding := 2*MaxAttemptEnvelopeBytes - len(oversized)
	if padding < 0 {
		t.Fatal("invalid test size calculation")
	}
	envelope.Task.ChatMessage = strings.Repeat("x", padding)
	exact, err := MarshalAttemptEnvelope(envelope)
	if err != nil {
		t.Fatalf("exact-limit envelope rejected: %v", err)
	}
	if len(exact) != MaxAttemptEnvelopeBytes {
		t.Fatalf("exact envelope size = %d, want %d", len(exact), MaxAttemptEnvelopeBytes)
	}
	if _, err := LoadAttemptEnvelope(writeAttemptEnvelopeFile(t, exact)); err != nil {
		t.Fatalf("load exact-limit envelope: %v", err)
	}

	envelope.Task.ChatMessage += "x"
	if _, err := MarshalAttemptEnvelope(envelope); err == nil {
		t.Fatal("marshal accepted oversized envelope")
	}
	tooLarge := append(append([]byte(nil), exact...), ' ')
	if _, err := LoadAttemptEnvelope(writeAttemptEnvelopeFile(t, tooLarge)); err == nil {
		t.Fatal("load accepted oversized claim")
	}
}

func TestLoadConfigLimitsAttemptAgentProviders(t *testing.T) {
	original := probeAgentCLIs
	probeAgentCLIs = func() map[string]AgentEntry {
		return map[string]AgentEntry{
			"kimi":  {Path: "/test/kimi", Command: "kimi"},
			"codex": {Path: "/test/codex", Command: "codex"},
		}
	}
	t.Cleanup(func() { probeAgentCLIs = original })
	cfg, err := LoadConfig(Overrides{
		ServerURL:      "https://multica.test",
		WorkspacesRoot: t.TempDir(),
		AllowNoAgents:  true,
		AgentProviders: []string{"kimi"},
	})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if len(cfg.Agents) != 1 || cfg.Agents["kimi"].Path != "/test/kimi" {
		t.Fatalf("attempt agents = %#v, want only Kimi", cfg.Agents)
	}
}

func TestAttemptDaemonAuthToken(t *testing.T) {
	for _, tc := range []struct {
		name    string
		value   string
		want    string
		wantErr bool
	}{
		{name: "owner", value: "  mul_owner\n", want: "mul_owner"},
		{name: "cloud node", value: "mcn_cloud", want: "mcn_cloud"},
		{name: "missing", value: " ", wantErr: true},
		{name: "task token", value: "mat_task", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(attemptDaemonAuthTokenEnv, tc.value)
			got, err := attemptDaemonAuthToken()
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("attemptDaemonAuthToken() = %q, %v; want %q, wantErr=%t", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func newAttemptTestDaemon(t *testing.T, serverURL string, logWriter io.Writer) *Daemon {
	t.Helper()
	t.Setenv(cli.TaskConfigRootEnv, filepath.Join(t.TempDir(), "multica-config"))
	t.Setenv(attemptDaemonAuthTokenEnv, "mul_daemon_test")
	d := New(Config{
		ServerBaseURL:  serverURL,
		WorkspacesRoot: t.TempDir(),
		Agents: map[string]AgentEntry{
			"kimi": {Path: "/test/kimi", Command: "kimi"},
		},
	}, slog.New(slog.NewTextHandler(logWriter, nil)))
	d.cancelPollInterval = time.Hour
	return d
}

func TestRunAttemptCompletesOneClaimWithoutDaemonAPIs(t *testing.T) {
	var (
		mu           sync.Mutex
		paths        []string
		completeBody map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer mul_daemon_test" {
			t.Errorf("Authorization = %q, want daemon owner credential", got)
		}
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		if strings.HasSuffix(r.URL.Path, "/complete") {
			mu.Lock()
			defer mu.Unlock()
			if err := json.NewDecoder(r.Body).Decode(&completeBody); err != nil {
				t.Errorf("decode complete body: %v", err)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/status") {
			_, _ = w.Write([]byte(`{"status":"running"}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)

	var logs bytes.Buffer
	d := newAttemptTestDaemon(t, srv.URL, &logs)
	priorWorkDir := filepath.Join(t.TempDir(), "prior-work")
	kimiHome := filepath.Join(t.TempDir(), "kimi-home")
	oldKimiHome, hadKimiHome := os.LookupEnv("KIMI_CODE_HOME")
	runs := 0
	d.runner = taskRunnerFunc(func(_ context.Context, task Task, provider string, _ int, _ *slog.Logger) (TaskResult, error) {
		runs++
		if provider != "kimi" {
			t.Errorf("provider = %q, want kimi", provider)
		}
		if task.PriorWorkDir != priorWorkDir {
			t.Errorf("prior workdir = %q, want %q", task.PriorWorkDir, priorWorkDir)
		}
		if got := os.Getenv("KIMI_CODE_HOME"); got != kimiHome {
			t.Errorf("KIMI_CODE_HOME = %q, want %q", got, kimiHome)
		}
		return TaskResult{
			Status:         "completed",
			Comment:        "done",
			BranchName:     "attempt-branch",
			SessionID:      "session-1",
			WorkDir:        "/work/session-1",
			DurableWorkDir: "/durable/session-1",
			Usage:          []TaskUsageEntry{{Provider: "kimi", Model: "k3.1-pro", InputTokens: 7}},
		}, nil
	})
	envelope := validAttemptEnvelope()
	envelope.Restore = &AttemptRestore{WorkDir: priorWorkDir, KimiCodeHome: kimiHome}
	result, err := d.RunAttempt(context.Background(), envelope)
	if err != nil {
		t.Fatalf("run attempt: %v", err)
	}
	if result.Outcome != AttemptOutcomeCompleted || runs != 1 {
		t.Fatalf("outcome = %s, runs = %d; want completed once", result.Outcome, runs)
	}
	mu.Lock()
	defer mu.Unlock()
	if got := completeBody["session_id"]; got != "session-1" {
		t.Errorf("complete session_id = %v", got)
	}
	if got := completeBody["branch_name"]; got != "attempt-branch" {
		t.Errorf("complete branch_name = %v", got)
	}
	if got := completeBody["durable_work_dir"]; got != "/durable/session-1" {
		t.Errorf("complete durable_work_dir = %v", got)
	}
	var usage, progress bool
	for _, path := range paths {
		if strings.Contains(path, "tasks/claim") || strings.Contains(path, "/register") || strings.Contains(path, "/deregister") || strings.Contains(path, "/heartbeat") || strings.Contains(path, "/recover-orphans") {
			t.Errorf("one-shot attempt called daemon API %s", path)
		}
		usage = usage || strings.HasSuffix(path, "/usage")
		progress = progress || strings.HasSuffix(path, "/progress")
	}
	if !usage || !progress {
		t.Errorf("attempt paths = %v, want usage and progress", paths)
	}
	if got, present := os.LookupEnv("KIMI_CODE_HOME"); present != hadKimiHome || got != oldKimiHome {
		t.Errorf("KIMI_CODE_HOME not restored: got %q/%t, want %q/%t", got, present, oldKimiHome, hadKimiHome)
	}
	for _, secret := range []string{"mat_task_secret", "mul_daemon_test"} {
		if strings.Contains(logs.String(), secret) {
			t.Errorf("logs contain credential %q", secret)
		}
	}
}

func TestRunAttemptAgentFailureAndTerminalDeliveryFailure(t *testing.T) {
	t.Run("agent failure", func(t *testing.T) {
		d := newAttemptTestDaemon(t, "http://unused.invalid", io.Discard)
		d.runner = taskRunnerFunc(func(context.Context, Task, string, int, *slog.Logger) (TaskResult, error) {
			return TaskResult{}, errors.New("provider failed")
		})
		var reports int
		d.terminalReportSend = func(context.Context, terminalTaskReport, []time.Duration) error {
			reports++
			return nil
		}
		result, err := d.RunAttempt(context.Background(), validAttemptEnvelope())
		if err != nil || result.Outcome != AttemptOutcomeAgentFailed || reports != 1 {
			t.Fatalf("result=%+v err=%v reports=%d", result, err, reports)
		}
	})

	t.Run("terminal delivery failure", func(t *testing.T) {
		d := newAttemptTestDaemon(t, "http://unused.invalid", io.Discard)
		d.runner = taskRunnerFunc(func(context.Context, Task, string, int, *slog.Logger) (TaskResult, error) {
			return TaskResult{Status: "completed", Comment: "done"}, nil
		})
		var reports int
		d.terminalReportSend = func(context.Context, terminalTaskReport, []time.Duration) error {
			reports++
			return errors.New("callback unavailable")
		}
		result, err := d.RunAttempt(context.Background(), validAttemptEnvelope())
		if err == nil || result.Outcome != AttemptOutcomeInfrastructureFailed || reports != 1 {
			t.Fatalf("result=%+v err=%v reports=%d", result, err, reports)
		}
		requireAttemptOutcome(t, err, AttemptOutcomeInfrastructureFailed)
	})
}

func TestRunAttemptCancellationAcknowledgesOnce(t *testing.T) {
	var acks, completes, failures atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/status"):
			_, _ = w.Write([]byte(`{"status":"cancelled"}`))
		case strings.HasSuffix(r.URL.Path, "/cancel-ack"):
			acks.Add(1)
			_, _ = w.Write([]byte(`{}`))
		case strings.HasSuffix(r.URL.Path, "/complete"):
			completes.Add(1)
			_, _ = w.Write([]byte(`{}`))
		case strings.HasSuffix(r.URL.Path, "/fail"):
			failures.Add(1)
			_, _ = w.Write([]byte(`{}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(srv.Close)
	d := newAttemptTestDaemon(t, srv.URL, io.Discard)
	d.cancelPollInterval = 5 * time.Millisecond
	d.runner = taskRunnerFunc(func(ctx context.Context, _ Task, _ string, _ int, _ *slog.Logger) (TaskResult, error) {
		<-ctx.Done()
		return TaskResult{}, ctx.Err()
	})
	result, err := d.RunAttempt(context.Background(), validAttemptEnvelope())
	if err != nil || result.Outcome != AttemptOutcomeCancelled {
		t.Fatalf("result=%+v err=%v, want cancelled", result, err)
	}
	if acks.Load() != 1 || completes.Load() != 0 || failures.Load() != 0 {
		t.Fatalf("acks=%d completes=%d failures=%d", acks.Load(), completes.Load(), failures.Load())
	}
}

func TestRunAttemptExternalCancellationSkipsTerminalCallback(t *testing.T) {
	d := newAttemptTestDaemon(t, "http://unused.invalid", io.Discard)
	var reports atomic.Int32
	d.terminalReportSend = func(context.Context, terminalTaskReport, []time.Duration) error {
		reports.Add(1)
		return nil
	}
	started := make(chan struct{})
	d.runner = taskRunnerFunc(func(ctx context.Context, _ Task, _ string, _ int, _ *slog.Logger) (TaskResult, error) {
		close(started)
		<-ctx.Done()
		return TaskResult{}, ctx.Err()
	})
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-started
		cancel()
	}()
	result, err := d.RunAttempt(ctx, validAttemptEnvelope())
	if !errors.Is(err, context.Canceled) || result.Outcome != AttemptOutcomeInfrastructureFailed {
		t.Fatalf("result=%+v err=%v, want infrastructure cancellation", result, err)
	}
	if reports.Load() != 0 {
		t.Fatalf("terminal callbacks = %d, want 0", reports.Load())
	}
}

func TestRunAttemptInvalidClaimStopsBeforeNetworkAndRedactsSecrets(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
	t.Cleanup(srv.Close)
	const secret = "mat_private_claim_secret"
	path := writeAttemptEnvelopeFile(t, []byte(`{"version":1,"task":{"auth_token":"`+secret+`",}`))
	var logs bytes.Buffer
	result, err := RunAttempt(context.Background(), path, Overrides{ServerURL: srv.URL, WorkspacesRoot: t.TempDir()}, slog.New(slog.NewTextHandler(&logs, nil)))
	if err == nil || result.Outcome != AttemptOutcomeInvalidClaim {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	requireAttemptOutcome(t, err, AttemptOutcomeInvalidClaim)
	if requests.Load() != 0 {
		t.Fatalf("invalid claim made %d network requests", requests.Load())
	}
	if strings.Contains(err.Error(), secret) || strings.Contains(logs.String(), secret) {
		t.Fatal("invalid claim exposed its task credential")
	}
}
