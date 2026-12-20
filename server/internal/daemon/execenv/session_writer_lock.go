package execenv

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// SessionWriterLock excludes writers that share one persistent session store.
type SessionWriterLock struct {
	file *os.File
	once sync.Once
}

// TryAcquireSessionWriterLock takes path without waiting. The OS releases the
// lock when the holder exits, including when Release was never called.
func TryAcquireSessionWriterLock(path string) (*SessionWriterLock, bool, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, false, fmt.Errorf("create session writer lock directory: %w", err)
	}
	file, err := openLockFile(path)
	if err != nil {
		return nil, false, fmt.Errorf("open session writer lock: %w", err)
	}
	locked, err := lockFileExclusiveNonBlocking(file)
	if err != nil {
		_ = file.Close()
		return nil, false, fmt.Errorf("lock session writer: %w", err)
	}
	if !locked {
		_ = file.Close()
		return nil, false, nil
	}
	return &SessionWriterLock{file: file}, true, nil
}

// Release drops the writer lock. It is safe to call more than once.
func (l *SessionWriterLock) Release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		releaseLockFile(l.file)
		l.file = nil
	})
}
