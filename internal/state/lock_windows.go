//go:build windows

package state

import (
	"fmt"
	"os"
	"path/filepath"
)

var ErrLocked = fmt.Errorf("upgrade state is locked by another process")

type Lock struct{ file *os.File }

func AcquireLock(path string) (*Lock, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil { return nil, err }
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		if os.IsExist(err) { return nil, ErrLocked }
		return nil, err
	}
	_, _ = fmt.Fprintf(f, "pid=%d\n", os.Getpid())
	_ = f.Sync()
	return &Lock{file: f}, nil
}

func (l *Lock) Release() error {
	if l == nil || l.file == nil { return nil }
	name := l.file.Name()
	if err := l.file.Close(); err != nil { return err }
	l.file = nil
	return os.Remove(name)
}
