package logger

import "sync"

const maxReverseBufferBytes = 64 << 10

type ReverseBuffer struct {
	mu   sync.Mutex
	data [maxReverseBufferBytes]byte
	size int
}

func (rb *ReverseBuffer) Write(p []byte) (int, error) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	n := min(len(p), len(rb.data))
	copy(rb.data[n:], rb.data[:rb.size])
	copy(rb.data[:], p[:n])
	rb.size = min(rb.size+n, len(rb.data))
	return len(p), nil
}

func (rb *ReverseBuffer) String() string {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return string(rb.data[:rb.size])
}
