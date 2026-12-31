package unixfs

import (
	"bytes"
	"testing"

	stortor "github.com/ipelmar/stortor/src"
)

func BenchmarkImportReader(b *testing.B) {
	payload := make([]byte, 16<<20)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for range b.N {
		if _, err := ImportReader(bytes.NewReader(payload), func(stortor.Block) error { return nil }); err != nil {
			b.Fatal(err)
		}
	}
}
