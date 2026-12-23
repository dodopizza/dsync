package dsync

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	runnerLocal "github.com/adiom-data/dsync/runners/local"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWebProgressDoesNotCaptureWarnings(t *testing.T) {
	defer slog.SetDefault(slog.Default())
	for _, level := range []string{"INFO", "ERROR"} {
		t.Run(level, func(t *testing.T) {
			args := []string{"dsync", "--web-port", "0", "--verbosity", level, "--cleanup", "/dev/random", "/dev/null"}
			output, err := captureOutput(t, func() error {
				if err := NewApp().Run(args); err != nil {
					return err
				}
				slog.Warn("unique index conflict")
				slog.Error("failed write")
				return nil
			})
			require.NoError(t, err)
			assert.Contains(t, output, "failed write")
			if level == "INFO" {
				assert.Contains(t, output, "unique index conflict")
			} else {
				assert.NotContains(t, output, "unique index conflict")
				assert.False(t, slog.Default().Enabled(t.Context(), slog.LevelWarn), "web progress still accepts warnings filtered out of the log")
			}
		})
	}
}

func TestWebProgressKeepsEmptyLogField(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/progress", nil)
	progressUpdatesHandler(ctx, &runnerLocal.RunnerLocal{}, rec, req, &sync.Mutex{})

	var event map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(rec.Body.String(), "data: ")), &event))
	assert.JSONEq(t, `""`, string(event["ErrorLogString"]))
	assert.Contains(t, event, "RunnerSyncProgress")
}
