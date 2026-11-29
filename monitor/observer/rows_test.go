package main

import (
	"bytes"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

// TestHashEncodingPlain pins the encoding of high-entropy string columns (see rows.go).
func TestHashEncodingPlain(t *testing.T) {
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[TxRow](&buf, parquet.Compression(&parquet.Zstd))
	if _, err := w.Write([]TxRow{{Hash: "0x" + "ab", RunID: "r"}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	for _, rg := range f.Metadata().RowGroups {
		for _, c := range rg.Columns {
			if c.MetaData.PathInSchema[0] != "hash" {
				continue
			}
			for _, e := range c.MetaData.Encoding {
				if e == format.DeltaLengthByteArray {
					t.Fatalf("hash column uses DELTA_LENGTH_BYTE_ARRAY")
				}
			}
		}
	}
}
