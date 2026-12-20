package main

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/spf13/cobra"

	"github.com/multica-ai/multica/server/internal/daemon"
)

func TestDaemonAttemptCommandIsHiddenWithRequiredClaimFile(t *testing.T) {
	if !daemonAttemptCmd.Hidden {
		t.Fatal("daemon attempt must be hidden")
	}
	flag := daemonAttemptCmd.Flag("claim-file")
	if flag == nil {
		t.Fatal("daemon attempt has no claim-file flag")
	}
	if required := flag.Annotations[cobra.BashCompOneRequiredFlag]; len(required) == 0 || required[0] != "true" {
		t.Fatal("claim-file is not marked required")
	}
}

func TestRunDaemonAttemptUsesOneShotEntryPoint(t *testing.T) {
	original := runDaemonAttemptFn
	t.Cleanup(func() { runDaemonAttemptFn = original })
	workspacesRoot := t.TempDir()
	t.Setenv("MULTICA_WORKSPACES_ROOT", workspacesRoot)
	cmd := &cobra.Command{Use: "attempt"}
	cmd.SetContext(context.Background())
	cmd.Flags().String("claim-file", "", "")
	cmd.Flags().String("profile", "", "")
	cmd.Flags().String("server-url", "", "")
	if err := cmd.Flags().Set("claim-file", "/run/attempt/claim.json"); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Flags().Set("profile", "sandbox-test"); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Flags().Set("server-url", "https://multica.test"); err != nil {
		t.Fatal(err)
	}
	calls := 0
	runDaemonAttemptFn = func(_ context.Context, claimFile string, overrides daemon.Overrides, _ *slog.Logger) (daemon.AttemptResult, error) {
		calls++
		if claimFile != "/run/attempt/claim.json" {
			t.Errorf("claim file = %q", claimFile)
		}
		if overrides.Profile != "sandbox-test" || overrides.ServerURL != "https://multica.test" || overrides.WorkspacesRoot != workspacesRoot {
			t.Errorf("unexpected overrides: %+v", overrides)
		}
		return daemon.AttemptResult{AttemptID: "attempt-1", TaskID: "task-1", Outcome: daemon.AttemptOutcomeCompleted}, nil
	}
	if err := runDaemonAttempt(cmd, nil); err != nil {
		t.Fatalf("run daemon attempt: %v", err)
	}
	if calls != 1 {
		t.Fatalf("one-shot entry point calls = %d, want 1", calls)
	}
}

func TestRunDaemonAttemptReportsSessionLockedTermination(t *testing.T) {
	originalRun := runDaemonAttemptFn
	originalWrite := writeDaemonAttemptTerminationMessage
	t.Cleanup(func() {
		runDaemonAttemptFn = originalRun
		writeDaemonAttemptTerminationMessage = originalWrite
	})
	t.Setenv("MULTICA_WORKSPACES_ROOT", t.TempDir())
	cmd := &cobra.Command{Use: "attempt"}
	cmd.SetContext(context.Background())
	cmd.Flags().String("claim-file", "", "")
	cmd.Flags().String("profile", "", "")
	cmd.Flags().String("server-url", "", "")
	_ = cmd.Flags().Set("claim-file", "/run/attempt/claim.json")
	_ = cmd.Flags().Set("server-url", "https://multica.test")
	want := errors.New("session locked")
	runDaemonAttemptFn = func(context.Context, string, daemon.Overrides, *slog.Logger) (daemon.AttemptResult, error) {
		return daemon.AttemptResult{Outcome: daemon.AttemptOutcomeSessionLocked}, want
	}
	var message string
	writeDaemonAttemptTerminationMessage = func(value string) error {
		message = value
		return nil
	}
	if err := runDaemonAttempt(cmd, nil); !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
	if message != string(daemon.AttemptOutcomeSessionLocked) {
		t.Fatalf("termination message = %q", message)
	}
}

func TestRunDaemonAttemptPropagatesFailure(t *testing.T) {
	original := runDaemonAttemptFn
	t.Cleanup(func() { runDaemonAttemptFn = original })
	t.Setenv("MULTICA_WORKSPACES_ROOT", t.TempDir())
	cmd := &cobra.Command{Use: "attempt"}
	cmd.SetContext(context.Background())
	cmd.Flags().String("claim-file", "", "")
	cmd.Flags().String("profile", "", "")
	cmd.Flags().String("server-url", "", "")
	_ = cmd.Flags().Set("claim-file", "/run/attempt/claim.json")
	_ = cmd.Flags().Set("server-url", "https://multica.test")
	want := errors.New("attempt failed")
	runDaemonAttemptFn = func(context.Context, string, daemon.Overrides, *slog.Logger) (daemon.AttemptResult, error) {
		return daemon.AttemptResult{}, want
	}
	if err := runDaemonAttempt(cmd, nil); !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}
