package logger

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReverseBufferKeepsNewestWithinLimit(t *testing.T) {
	var rb ReverseBuffer
	for _, entry := range []string{"oldest\n", strings.Repeat("x", maxReverseBufferBytes-7), "newest\n"} {
		_, err := rb.Write([]byte(entry))
		require.NoError(t, err)
	}
	assert.Equal(t, "newest\n"+strings.Repeat("x", maxReverseBufferBytes-7), rb.String())

	oversized := strings.Repeat("y", 2*maxReverseBufferBytes)
	n, err := rb.Write([]byte(oversized))
	require.NoError(t, err)
	assert.Equal(t, len(oversized), n)
	assert.Equal(t, oversized[:maxReverseBufferBytes], rb.String())
}
