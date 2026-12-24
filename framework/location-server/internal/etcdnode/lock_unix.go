//go:build !windows

package etcdnode

import (
	"errors"
	"io"
	"os"

	"go.etcd.io/etcd/client/pkg/v3/fileutil"
)

// tryLock locks the file until it is closed or this process ends. It returns ErrInUse when another
// process holds the lock.
func tryLock(path string) (io.Closer, error) {
	file, err := fileutil.TryLockFile(path, os.O_WRONLY|os.O_CREATE, fileutil.PrivateFileMode)
	if errors.Is(err, fileutil.ErrLocked) {
		return nil, ErrInUse
	}
	if err != nil {
		return nil, err
	}
	return file, nil
}
