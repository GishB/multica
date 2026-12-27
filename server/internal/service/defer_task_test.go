package service

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestDeferTaskRequeuesExactClaimAndRevokesToken(t *testing.T) {
	ctx := context.Background()
	pool := newTaskClaimRacePool(t)
	queries := db.New(pool)
	svc := NewTaskService(queries, pool, nil, events.New())
	taskID, userID, workspaceID := dispatchedCommentTaskFixture(t, ctx, pool)
	claimed, err := queries.GetAgentTask(ctx, util.MustParseUUID(taskID))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := queries.CreateTaskToken(ctx, db.CreateTaskTokenParams{
		TokenHash:   fmt.Sprintf("defer-task-%d", time.Now().UnixNano()),
		TaskID:      claimed.ID,
		AgentID:     claimed.AgentID,
		WorkspaceID: util.MustParseUUID(workspaceID),
		UserID:      util.MustParseUUID(userID),
		ExpiresAt:   pgtype.Timestamptz{Time: time.Now().Add(time.Hour), Valid: true},
	}); err != nil {
		t.Fatal(err)
	}
	deferred, err := svc.DeferTask(ctx, claimed, "ephemeral chat capacity (3/3)", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if deferred.Status != "deferred" || deferred.DispatchedAt.Valid || deferred.PrepareLeaseExpiresAt.Valid || !deferred.FireAt.Valid {
		t.Fatalf("deferred task state = %+v", deferred)
	}
	if deferred.WaitReason.String != "ephemeral chat capacity (3/3)" || time.Until(deferred.FireAt.Time) <= 0 {
		t.Fatalf("defer scheduling = %+v / %v", deferred.WaitReason, deferred.FireAt.Time)
	}
	var tokens int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM task_token WHERE task_id=$1`, taskID).Scan(&tokens); err != nil {
		t.Fatal(err)
	}
	if tokens != 0 {
		t.Fatalf("task tokens after defer = %d, want 0", tokens)
	}
	if _, err := svc.DeferTask(ctx, claimed, "stale retry", time.Second); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("stale claim defer error = %v, want pgx.ErrNoRows", err)
	}
}
