package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/multica-ai/multica/server/internal/daemon/execenv"
	"github.com/multica-ai/multica/server/pkg/agent"
	"github.com/multica-ai/multica/server/pkg/redact"
)

const (
	AttemptEnvelopeVersion  = 1
	MaxAttemptEnvelopeBytes = 1 << 20
)

type AttemptOutcome string

const (
	AttemptOutcomeCompleted            AttemptOutcome = "completed"
	AttemptOutcomeAgentFailed          AttemptOutcome = "agent_failed"
	AttemptOutcomeCancelled            AttemptOutcome = "cancelled"
	AttemptOutcomeInfrastructureFailed AttemptOutcome = "infrastructure_failed"
	AttemptOutcomeSessionLocked        AttemptOutcome = "session_locked"
	AttemptOutcomeDeferred             AttemptOutcome = "deferred"
	AttemptOutcomeInvalidClaim         AttemptOutcome = "invalid_claim"
)

const attemptDaemonAuthTokenEnv = "MULTICA_DAEMON_AUTH_TOKEN"

type AttemptRestore struct {
	WorkDir      string `json:"work_dir,omitempty"`
	KimiCodeHome string `json:"kimi_code_home,omitempty"`
}

type AttemptEnvelope struct {
	Version    int             `json:"version"`
	AttemptID  string          `json:"attempt_id"`
	Task       Task            `json:"task"`
	Provider   string          `json:"provider"`
	RuntimeID  string          `json:"runtime_id"`
	SessionKey string          `json:"session_key"`
	Restore    *AttemptRestore `json:"restore,omitempty"`
}

type AttemptResult struct {
	AttemptID string         `json:"attempt_id"`
	TaskID    string         `json:"task_id"`
	Outcome   AttemptOutcome `json:"outcome"`
}

type AttemptError struct {
	Outcome AttemptOutcome
	Err     error
}

func (e *AttemptError) Error() string {
	return fmt.Sprintf("attempt %s: %v", e.Outcome, e.Err)
}

func (e *AttemptError) Unwrap() error { return e.Err }

func attemptError(outcome AttemptOutcome, err error) error {
	return &AttemptError{Outcome: outcome, Err: err}
}

func invalidAttemptClaim(format string, args ...any) error {
	return attemptError(AttemptOutcomeInvalidClaim, fmt.Errorf(format, args...))
}

func LoadAttemptEnvelope(path string) (AttemptEnvelope, error) {
	file, err := os.Open(path)
	if err != nil {
		return AttemptEnvelope{}, invalidAttemptClaim("open claim file: %w", err)
	}
	defer file.Close()

	body, err := io.ReadAll(io.LimitReader(file, MaxAttemptEnvelopeBytes+1))
	if err != nil {
		return AttemptEnvelope{}, invalidAttemptClaim("read claim file: %w", err)
	}
	if len(body) > MaxAttemptEnvelopeBytes {
		return AttemptEnvelope{}, invalidAttemptClaim("claim exceeds %d bytes", MaxAttemptEnvelopeBytes)
	}

	envelope, err := ParseAttemptEnvelope(body)
	if err != nil {
		return AttemptEnvelope{}, err
	}
	return envelope, nil
}

func ParseAttemptEnvelope(body []byte) (AttemptEnvelope, error) {
	if len(body) > MaxAttemptEnvelopeBytes {
		return AttemptEnvelope{}, invalidAttemptClaim("claim exceeds %d bytes", MaxAttemptEnvelopeBytes)
	}
	var envelope AttemptEnvelope
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&envelope); err != nil {
		return AttemptEnvelope{}, invalidAttemptClaim("decode claim: %v", redact.Text(err.Error()))
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return AttemptEnvelope{}, invalidAttemptClaim("claim must contain exactly one JSON document")
	}
	if err := validateAttemptEnvelope(envelope); err != nil {
		return AttemptEnvelope{}, err
	}
	return envelope, nil
}

func MarshalAttemptEnvelope(envelope AttemptEnvelope) ([]byte, error) {
	if err := validateAttemptEnvelope(envelope); err != nil {
		return nil, err
	}
	body, err := json.Marshal(envelope)
	if err != nil {
		return nil, invalidAttemptClaim("encode claim: %v", redact.Text(err.Error()))
	}
	if len(body) > MaxAttemptEnvelopeBytes {
		return nil, invalidAttemptClaim("claim exceeds %d bytes", MaxAttemptEnvelopeBytes)
	}
	return body, nil
}

func validateAttemptEnvelope(envelope AttemptEnvelope) error {
	if envelope.Version != AttemptEnvelopeVersion {
		return invalidAttemptClaim("unsupported claim version %d", envelope.Version)
	}
	if strings.TrimSpace(envelope.AttemptID) == "" {
		return invalidAttemptClaim("claim has no attempt_id")
	}
	if envelope.Provider != "kimi" {
		return invalidAttemptClaim("unsupported attempt provider %q", envelope.Provider)
	}
	if strings.TrimSpace(envelope.RuntimeID) == "" || envelope.RuntimeID != envelope.Task.RuntimeID {
		return invalidAttemptClaim("attempt runtime_id does not match task runtime_id")
	}
	if strings.TrimSpace(envelope.SessionKey) == "" {
		return invalidAttemptClaim("claim has no session_key")
	}
	if strings.TrimSpace(envelope.Task.ID) == "" {
		return invalidAttemptClaim("claim has no task id")
	}
	if strings.TrimSpace(envelope.Task.WorkspaceID) == "" {
		return invalidAttemptClaim("claim has no workspace_id")
	}
	if err := validateTaskIdentity(envelope.Task); err != nil {
		return invalidAttemptClaim("invalid task identity: %v", err)
	}
	if _, err := taskScopedAuthToken(envelope.Task); err != nil {
		return invalidAttemptClaim("invalid task credential: %v", err)
	}
	if envelope.Restore == nil {
		return nil
	}
	if envelope.Restore.WorkDir != "" {
		if !filepath.IsAbs(envelope.Restore.WorkDir) {
			return invalidAttemptClaim("restore work_dir must be absolute")
		}
		if envelope.Task.PriorWorkDir != "" && envelope.Task.PriorWorkDir != envelope.Restore.WorkDir {
			return invalidAttemptClaim("restore work_dir conflicts with task prior_work_dir")
		}
	}
	if envelope.Restore.KimiCodeHome != "" && !filepath.IsAbs(envelope.Restore.KimiCodeHome) {
		return invalidAttemptClaim("restore kimi_code_home must be absolute")
	}
	return nil
}

func attemptDaemonAuthToken() (string, error) {
	token := strings.TrimSpace(os.Getenv(attemptDaemonAuthTokenEnv))
	if token == "" {
		return "", fmt.Errorf("%s is required for one-shot daemon API authentication", attemptDaemonAuthTokenEnv)
	}
	if !strings.HasPrefix(token, "mul_") && !strings.HasPrefix(token, "mcn_") {
		return "", fmt.Errorf("%s must contain an owner or cloud-node PAT", attemptDaemonAuthTokenEnv)
	}
	return token, nil
}

func RunAttempt(ctx context.Context, claimFile string, overrides Overrides, logger *slog.Logger) (AttemptResult, error) {
	envelope, err := LoadAttemptEnvelope(claimFile)
	if err != nil {
		return AttemptResult{AttemptID: envelope.AttemptID, Outcome: AttemptOutcomeInvalidClaim}, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	overrides.AgentProviders = []string{"kimi"}
	overrides.AllowNoAgents = true
	overrides.DisableAutoUpdate = true
	overrides.DisableAutoReload = true
	cfg, err := LoadConfig(overrides)
	if err != nil {
		return AttemptResult{AttemptID: envelope.AttemptID, TaskID: envelope.Task.ID, Outcome: AttemptOutcomeInfrastructureFailed}, attemptError(AttemptOutcomeInfrastructureFailed, fmt.Errorf("load attempt config: %w", err))
	}
	if _, ok := cfg.Agents["kimi"]; !ok {
		return AttemptResult{AttemptID: envelope.AttemptID, TaskID: envelope.Task.ID, Outcome: AttemptOutcomeInfrastructureFailed}, attemptError(AttemptOutcomeInfrastructureFailed, errors.New("kimi CLI is not available"))
	}
	d := New(cfg, logger)
	return d.RunAttempt(ctx, envelope)
}

func (d *Daemon) RunAttempt(ctx context.Context, envelope AttemptEnvelope) (AttemptResult, error) {
	d.oneShotAttempt = true
	result := AttemptResult{AttemptID: envelope.AttemptID, TaskID: envelope.Task.ID, Outcome: AttemptOutcomeInfrastructureFailed}
	if err := validateAttemptEnvelope(envelope); err != nil {
		result.Outcome = AttemptOutcomeInvalidClaim
		return result, err
	}
	if _, ok := d.agents()["kimi"]; !ok {
		return result, attemptError(AttemptOutcomeInfrastructureFailed, errors.New("kimi CLI is not configured"))
	}
	if envelope.Restore != nil {
		if envelope.Restore.WorkDir != "" {
			envelope.Task.PriorWorkDir = envelope.Restore.WorkDir
		}
		if envelope.Restore.KimiCodeHome != "" {
			previous, present := os.LookupEnv("KIMI_CODE_HOME")
			if err := os.Setenv("KIMI_CODE_HOME", envelope.Restore.KimiCodeHome); err != nil {
				return result, attemptError(AttemptOutcomeInfrastructureFailed, fmt.Errorf("set Kimi home: %w", err))
			}
			defer func() {
				if present {
					_ = os.Setenv("KIMI_CODE_HOME", previous)
				} else {
					_ = os.Unsetenv("KIMI_CODE_HOME")
				}
			}()
		}
	}
	lockRoot := d.cfg.WorkspacesRoot
	if envelope.Restore != nil && envelope.Restore.KimiCodeHome != "" {
		lockRoot = filepath.Dir(envelope.Restore.KimiCodeHome)
	}
	lockPath := filepath.Join(lockRoot, ".multica-session-writer-"+attemptSessionHash(envelope.SessionKey)+".lock")
	writerLock, locked, err := execenv.TryAcquireSessionWriterLock(lockPath)
	if err != nil {
		return result, attemptError(AttemptOutcomeInfrastructureFailed, fmt.Errorf("acquire Kimi session writer lock: %w", err))
	}
	if !locked {
		result.Outcome = AttemptOutcomeSessionLocked
		return result, attemptError(AttemptOutcomeSessionLocked, errors.New("Kimi session is being written by another attempt"))
	}
	defer writerLock.Release()

	if envelope.Task.PriorSessionID != "" && !agent.KimiSessionExists(os.Getenv("KIMI_CODE_HOME"), envelope.Task.PriorSessionID) {
		d.logger.Info("dropping prior Kimi session: rollout is not present in session storage",
			"task", envelope.Task.ID, "session_id", envelope.Task.PriorSessionID)
		envelope.Task.PriorSessionID = ""
		envelope.Task.PriorSessionResumeUnavailable = true
	}
	if err := execenv.EnsureWorkspacesRootMarker(d.cfg.WorkspacesRoot); err != nil {
		return result, attemptError(AttemptOutcomeInfrastructureFailed, fmt.Errorf("prepare workspaces root: %w", err))
	}
	token, err := attemptDaemonAuthToken()
	if err != nil {
		return result, attemptError(AttemptOutcomeInfrastructureFailed, err)
	}
	d.client.SetToken(token)

	d.mu.Lock()
	d.runtimeIndex[envelope.RuntimeID] = Runtime{ID: envelope.RuntimeID, Provider: "kimi"}
	d.workspaces[envelope.Task.WorkspaceID] = newWorkspaceState(envelope.Task.WorkspaceID, []string{envelope.RuntimeID}, "", envelope.Task.Repos, nil)
	d.mu.Unlock()

	result, err = d.executeClaimedTask(ctx, envelope.Task, 0)
	result.AttemptID = envelope.AttemptID
	if err != nil {
		result.Outcome = AttemptOutcomeInfrastructureFailed
		return result, attemptError(AttemptOutcomeInfrastructureFailed, err)
	}
	return result, nil
}
