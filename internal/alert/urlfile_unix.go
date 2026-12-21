//go:build unix

package alert

import (
	"fmt"
	"os"
	"syscall"
)

// openSecretFile opens path for reading and checks it: a regular file,
// owned by root or by this user, with no permission for group or others.
func openSecretFile(path string) (*os.File, error) {
	// O_NONBLOCK: a FIFO at path does not block the open; it is refused
	// below as not a regular file.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	if err := checkSecretFile(path, f); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func checkSecretFile(path string, f *os.File) error {
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	switch {
	case !fi.Mode().IsRegular():
		return fmt.Errorf("%s is not a regular file", path)
	case fi.Mode().Perm()&0o077 != 0:
		return fmt.Errorf("%s is readable or writable by group or others (%v): it holds a token; chmod 600 it", path, fi.Mode().Perm())
	case !ok || (st.Uid != 0 && int(st.Uid) != os.Geteuid()):
		return fmt.Errorf("%s is owned neither by root nor by this user", path)
	}
	return nil
}
