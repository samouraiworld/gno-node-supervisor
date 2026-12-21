//go:build !unix

package alert

import (
	"errors"
	"os"
)

func openSecretFile(string) (*os.File, error) {
	return nil, errors.New("the supervisor runs on unix systems only")
}
