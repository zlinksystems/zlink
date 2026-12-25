package etcdnode

import (
	"errors"
	"io"
	"os"
	_ "unsafe" // for go:linkname

	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"golang.org/x/sys/windows"
)

// etcd tells a locked file by the text of this error. The text differs from that of Windows, so etcd takes
// every locked file for a free one and removes log files that its next start needs. With the error of
// Windows itself the texts are equal.
//
//go:linkname errLocked go.etcd.io/etcd/client/pkg/v3/fileutil.errLocked
var errLocked error

func init() {
	if errLocked == nil { // The linker does not report a name that is gone.
		panic("this etcd version tells a locked file in another way")
	}
	errLocked = windows.ERROR_LOCK_VIOLATION
}

// tryLock locks the file until it is closed or this process ends. It returns ErrInUse when another
// process holds the lock. fileutil.TryLockFile asks for every right on the file, which Windows may refuse.
func tryLock(path string) (io.Closer, error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE, fileutil.PrivateFileMode)
	if err != nil {
		return nil, err
	}
	err = windows.LockFileEx(windows.Handle(file.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, new(windows.Overlapped))
	if err == nil {
		return file, nil
	}
	file.Close()
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return nil, ErrInUse
	}
	return nil, err
}
