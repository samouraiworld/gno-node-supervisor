//go:build unix

package alert

import (
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A FIFO in place of the file does not block the supervisor's start.
func TestReadURLFileRefusesAFIFO(t *testing.T) {
	path := filepath.Join(t.TempDir(), "webhook-url")
	require.NoError(t, syscall.Mkfifo(path, 0o600))
	_, err := ReadURLFile(path)
	assert.ErrorContains(t, err, "not a regular file")
}
