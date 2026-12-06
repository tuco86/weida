package main

// The unit tier: the asset's compression and the module zip, in memory.

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"slices"
	"testing"
	"testing/fstest"
)

func TestTheSameArchiveGivesTheSameAsset(t *testing.T) {
	archive := bytes.Repeat([]byte("!<arch>\nweida "), 1000)
	var first, second bytes.Buffer
	sum1, err := compress(&first, bytes.NewReader(archive))
	if err != nil {
		t.Fatal(err)
	}
	sum2, _ := compress(&second, bytes.NewReader(archive))
	if sum1 != sum2 || !bytes.Equal(first.Bytes(), second.Bytes()) {
		t.Error("compressing the same archive twice gave two assets")
	}
	if want := sha256.Sum256(first.Bytes()); sum1 != hex.EncodeToString(want[:]) {
		t.Error("the checksum is not the asset's")
	}
	z, err := gzip.NewReader(&first)
	if err != nil {
		t.Fatal(err)
	}
	if back, _ := io.ReadAll(z); !bytes.Equal(back, archive) || z.Name != "" || !z.ModTime.IsZero() {
		t.Errorf("the asset does not decompress to the archive, or names a file (%q) or time (%v)", z.Name, z.ModTime)
	}
}

func TestTheModuleZipHoldsEveryFileUnderItsPrefix(t *testing.T) {
	tree := fstest.MapFS{
		"go.mod":                      {Data: []byte("module m\n")},
		"cgo.go":                      {Data: []byte("package m\n")},
		"include/weida.h":             {Data: []byte("/* h */\n")},
		"internal/archive/SHA256SUMS": {Data: []byte("")},
	}
	var b bytes.Buffer
	if err := moduleZip(&b, tree, "example.com/m@v1.0.0"); err != nil {
		t.Fatal(err)
	}
	r, err := zip.NewReader(bytes.NewReader(b.Bytes()), int64(b.Len()))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, f := range r.File {
		names = append(names, f.Name)
	}
	slices.Sort(names)
	want := []string{"example.com/m@v1.0.0/cgo.go", "example.com/m@v1.0.0/go.mod", "example.com/m@v1.0.0/include/weida.h", "example.com/m@v1.0.0/internal/archive/SHA256SUMS"}
	if !slices.Equal(names, want) {
		t.Errorf("zip entries %q, want %q", names, want)
	}
	for name, bad := range map[string]fstest.MapFS{
		"a nested module": {"go.mod": {}, "sub/go.mod": {}},
		"a vendor tree":   {"go.mod": {}, "vendor/x.go": {}},
	} {
		if err := moduleZip(io.Discard, bad, "example.com/m@v1.0.0"); err == nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}
