package zap

import (
	"testing"
	"unsafe"
)

// interimLoc is held for every term location of every document while a
// segment is built: tens of millions of them for one 100 MB text field
// (its own field and _all). It refers to the analyzed location rather
// than copying it (56 bytes), so it must stay small.
func TestInterimLocIsSmall(t *testing.T) {
	if sz := unsafe.Sizeof(interimLoc{}); sz > 16 {
		t.Fatalf("interimLoc is %d bytes; want at most 16", sz)
	}
}
