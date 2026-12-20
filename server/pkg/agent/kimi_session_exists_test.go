package agent

import (
	"path/filepath"
	"testing"
)

func TestKimiSessionExists(t *testing.T) {
	home := t.TempDir()
	if KimiSessionExists(home, "session-1") {
		t.Fatal("missing session was reported present")
	}
	writeKimiWireLog(t, home, "session-1", "main", "{}\n")
	if !KimiSessionExists(home, "session-1") {
		t.Fatal("stored session was not found")
	}
	if KimiSessionExists(filepath.Join(home, "missing"), "session-1") {
		t.Fatal("session was found in another Kimi home")
	}
	if KimiSessionExists(home, "../session-1") {
		t.Fatal("unsafe session id was accepted")
	}
}
