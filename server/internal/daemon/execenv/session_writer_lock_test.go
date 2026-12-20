package execenv

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestSessionWriterLockBusyAndRelease(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.lock")
	first, locked, err := TryAcquireSessionWriterLock(path)
	if err != nil || !locked {
		t.Fatalf("first lock: locked=%t err=%v", locked, err)
	}
	if _, locked, err := TryAcquireSessionWriterLock(path); err != nil || locked {
		t.Fatalf("second lock: locked=%t err=%v", locked, err)
	}
	first.Release()
	second, locked, err := TryAcquireSessionWriterLock(path)
	if err != nil || !locked {
		t.Fatalf("lock after release: locked=%t err=%v", locked, err)
	}
	second.Release()
}

func TestSessionWriterLockReleasesAfterProcessExit(t *testing.T) {
	if os.Getenv("MULTICA_SESSION_LOCK_HELPER") != "" {
		path := os.Getenv("MULTICA_SESSION_LOCK_HELPER")
		_, locked, err := TryAcquireSessionWriterLock(path)
		if err != nil || !locked {
			os.Exit(2)
		}
		os.Exit(0)
	}
	path := filepath.Join(t.TempDir(), "session.lock")
	cmd := exec.Command(os.Args[0], "-test.run=^TestSessionWriterLockReleasesAfterProcessExit$")
	cmd.Env = append(os.Environ(), "MULTICA_SESSION_LOCK_HELPER="+path)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("lock holder: %v: %s", err, output)
	}
	lock, locked, err := TryAcquireSessionWriterLock(path)
	if err != nil || !locked {
		t.Fatalf("lock after holder exit: locked=%t err=%v", locked, err)
	}
	lock.Release()
}
