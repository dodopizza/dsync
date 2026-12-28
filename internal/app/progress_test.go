package dsync

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWebServerStartMessageGoesToLogfile(t *testing.T) {
	t.Setenv("DSYNC_METADATA_POSTGRES", "")
	logfile := filepath.Join(t.TempDir(), "dsync.log")
	args := []string{"dsync", "--logfile", logfile, "--web-port", "0", "--cleanup", "/dev/random", "/dev/null"}

	_, err := captureOutput(t, func() error { return NewApp().Run(args) })

	require.NoError(t, err)
	content, err := os.ReadFile(logfile)
	require.NoError(t, err)
	assert.Contains(t, string(content), "Starting web server")
}
