package daemon

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const attemptKimiACPFixture = `#!/bin/sh
while IFS= read -r line; do
  if [ -n "$KIMI_REQUESTS_FILE" ]; then
    printf '%s\n' "$line" >> "$KIMI_REQUESTS_FILE"
  fi
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"ses_attempt"}}\n' "$id"
      ;;
    *'"method":"session/prompt"'*)
      printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ses_attempt","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"sandbox-ok"}}}}\n'
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn","_meta":{"modelId":"k3.1-pro","usage":{"inputTokens":7,"outputTokens":3}}}}\n' "$id"
      exit 0
      ;;
    *)
      if [ -n "$id" ]; then
        printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
      fi
      ;;
  esac
done
`

func TestRunAttemptWithFakeKimiACP(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell-script agent fixture is POSIX-only")
	}
	var (
		mu           sync.Mutex
		paths        []string
		completeBody map[string]any
		usageBody    map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		switch {
		case strings.HasSuffix(r.URL.Path, "/complete"):
			mu.Lock()
			defer mu.Unlock()
			if err := json.NewDecoder(r.Body).Decode(&completeBody); err != nil {
				t.Errorf("decode complete: %v", err)
			}
		case strings.HasSuffix(r.URL.Path, "/usage"):
			mu.Lock()
			defer mu.Unlock()
			if err := json.NewDecoder(r.Body).Decode(&usageBody); err != nil {
				t.Errorf("decode usage: %v", err)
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

	fakePath := filepath.Join(t.TempDir(), "kimi")
	writeTestExecutable(t, fakePath, []byte(attemptKimiACPFixture))
	requestsFile := filepath.Join(t.TempDir(), "kimi-requests.jsonl")
	t.Setenv("KIMI_REQUESTS_FILE", requestsFile)
	d := newAttemptTestDaemon(t, srv.URL, io.Discard)
	d.cfg.Agents["kimi"] = AgentEntry{Path: fakePath, Command: fakePath}
	d.agentsAvailable.Store(&d.cfg.Agents)
	d.executionEnvironmentCommand = nil
	d.runner = taskRunnerFunc(d.runTask)

	envelope := validAttemptEnvelope()
	envelope.Task.Agent.Instructions = "Return the fixture response."
	envelope.Restore = &AttemptRestore{KimiCodeHome: filepath.Join(t.TempDir(), "kimi-home")}
	if err := os.MkdirAll(envelope.Restore.KimiCodeHome, 0o700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	result, err := d.RunAttempt(ctx, envelope)
	if err != nil {
		t.Fatalf("run fake Kimi attempt: %v", err)
	}
	if result.Outcome != AttemptOutcomeCompleted {
		t.Fatalf("outcome = %s, want completed", result.Outcome)
	}
	requests, err := os.ReadFile(requestsFile)
	if err != nil {
		t.Fatalf("read Kimi requests: %v", err)
	}
	for _, method := range []string{`"method":"session/new"`, `"method":"session/prompt"`} {
		if !strings.Contains(string(requests), method) {
			t.Errorf("Kimi requests do not contain %s:\n%s", method, requests)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if got := completeBody["output"]; got != "sandbox-ok" {
		t.Errorf("complete output = %v, want sandbox-ok", got)
	}
	if got := completeBody["session_id"]; got != "ses_attempt" {
		t.Errorf("complete session_id = %v, want ses_attempt", got)
	}
	if completeBody["work_dir"] == "" {
		t.Error("complete callback has no work_dir")
	}
	if usageBody["usage"] == nil {
		t.Error("provider usage was not reported")
	}
	var started, messages bool
	for _, path := range paths {
		if strings.Contains(path, "tasks/claim") || strings.Contains(path, "/register") || strings.Contains(path, "/deregister") || strings.Contains(path, "/heartbeat") {
			t.Errorf("fake Kimi attempt called daemon API %s", path)
		}
		started = started || strings.HasSuffix(path, "/start")
		messages = messages || strings.HasSuffix(path, "/messages")
	}
	if !started || !messages {
		t.Errorf("attempt paths = %v, want start and transcript messages", paths)
	}
}

const attemptKimiCancelFixture = `#!/bin/sh
trap 'exit 0' TERM INT
while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"ses_cancel"}}\n' "$id"
      ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' "$$" > "$KIMI_PID_FILE"
      while :; do sleep 1; done
      ;;
    *'"method":"session/cancel"'*)
      exit 0
      ;;
    *)
      if [ -n "$id" ]; then
        printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
      fi
      ;;
  esac
done
`

func TestRunAttemptCancelsFakeKimiProcessTree(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell-script agent fixture is POSIX-only")
	}
	pidFile := filepath.Join(t.TempDir(), "kimi.pid")
	var acks, completes, failures atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/status"):
			status := "running"
			if _, err := os.Stat(pidFile); err == nil {
				status = "cancelled"
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"status": status})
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

	fakePath := filepath.Join(t.TempDir(), "kimi")
	writeTestExecutable(t, fakePath, []byte(attemptKimiCancelFixture))
	t.Setenv("KIMI_PID_FILE", pidFile)
	d := newAttemptTestDaemon(t, srv.URL, io.Discard)
	d.cfg.Agents["kimi"] = AgentEntry{Path: fakePath, Command: fakePath}
	d.agentsAvailable.Store(&d.cfg.Agents)
	d.executionEnvironmentCommand = nil
	d.runner = taskRunnerFunc(d.runTask)
	d.cancelPollInterval = 5 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	result, err := d.RunAttempt(ctx, validAttemptEnvelope())
	if err != nil || result.Outcome != AttemptOutcomeCancelled {
		t.Fatalf("result=%+v err=%v, want cancelled", result, err)
	}
	if acks.Load() != 1 || completes.Load() != 0 || failures.Load() != 0 {
		t.Fatalf("acks=%d completes=%d failures=%d", acks.Load(), completes.Load(), failures.Load())
	}
	if _, err := os.ReadFile(pidFile); err != nil {
		t.Fatalf("fake Kimi never reached its prompt wait: %v", err)
	}
}
