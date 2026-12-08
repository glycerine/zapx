package zap

import (
	"io"
	"runtime"
	"testing"
)

// Writing encoded ints to a FileWriter that does not process (encrypt)
// its data writes them as they are, without first copying them.
func TestChunkedIntCoderWriteDoesNotCopy(t *testing.T) {
	c := newChunkedIntCoder(1024, 4095)
	for doc := uint64(0); doc < 4096; doc++ {
		if err := c.AddBytes(doc, make([]byte, 256)); err != nil {
			t.Fatal(err)
		}
	}
	c.Close()
	w := NewFileWriterEmpty(NewCountHashWriter(io.Discard))
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	if _, err := c.Write(w); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&m1)
	if n := m1.TotalAlloc - m0.TotalAlloc; n > 64<<10 {
		t.Fatalf("writing %d bytes allocated %d", c.FinalSize(), n)
	}
}
