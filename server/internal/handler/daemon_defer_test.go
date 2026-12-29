package handler

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestTaskDeferGenerationMatchesPreservesMicroseconds(t *testing.T) {
	dispatchedAt := time.Date(2026, 12, 27, 10, 12, 42, 666999000, time.UTC)
	claimed := db.AgentTaskQueue{
		RuntimeID:    util.MustParseUUID("32713581-8f78-4833-9704-32cdf274425c"),
		DispatchedAt: pgtype.Timestamptz{Time: dispatchedAt, Valid: true},
	}
	req := TaskDeferRequest{
		RuntimeID:    "32713581-8f78-4833-9704-32cdf274425c",
		DispatchedAt: dispatchedAt.Format(time.RFC3339Nano),
	}
	if !taskDeferGenerationMatches(claimed, req) {
		t.Fatal("exact microsecond claim generation was rejected")
	}
	req.DispatchedAt = dispatchedAt.Format(time.RFC3339)
	if taskDeferGenerationMatches(claimed, req) {
		t.Fatal("second-resolution timestamp must not replace exact claim generation")
	}
	req.DispatchedAt = dispatchedAt.Add(time.Microsecond).Format(time.RFC3339Nano)
	if taskDeferGenerationMatches(claimed, req) {
		t.Fatal("stale claim generation was accepted")
	}
}
