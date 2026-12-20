package main

import (
	"github.com/spf13/cobra"

	"github.com/multica-ai/multica/server/internal/daemon"
	logger_pkg "github.com/multica-ai/multica/server/internal/logger"
)

var daemonAttemptCmd = &cobra.Command{
	Use:    "attempt",
	Short:  "Execute one already-claimed task and exit",
	Hidden: true,
	Args:   cobra.NoArgs,
	RunE:   runDaemonAttempt,
}

var runDaemonAttemptFn = daemon.RunAttempt

func init() {
	daemonAttemptCmd.Flags().String("claim-file", "", "Path to the claimed-task attempt envelope")
	_ = daemonAttemptCmd.MarkFlagRequired("claim-file")
	daemonCmd.AddCommand(daemonAttemptCmd)
}

func runDaemonAttempt(cmd *cobra.Command, _ []string) error {
	profile := resolveProfile(cmd)
	workspacesRoot, err := resolveWorkspacesRootForProfile(profile, "")
	if err != nil {
		return err
	}
	claimFile, err := cmd.Flags().GetString("claim-file")
	if err != nil {
		return err
	}
	ctx, stop := notifyShutdownContext(cmd.Context())
	defer stop()
	logger := logger_pkg.NewLogger("daemon")
	result, err := runDaemonAttemptFn(ctx, claimFile, daemon.Overrides{
		ServerURL:      resolveDaemonServerURL(cmd, profile),
		WorkspacesRoot: workspacesRoot,
		Profile:        profile,
	}, logger)
	if err != nil {
		return err
	}
	logger.Info("attempt finished",
		"attempt_id", result.AttemptID,
		"task_id", result.TaskID,
		"outcome", result.Outcome,
	)
	return nil
}
