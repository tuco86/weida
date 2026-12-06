//go:build integration

package archive

// The integration tier: fetches over HTTP from a local server and from a
// file URL, into temporary directories.

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

const version = "v0.1.0-alpha.19"

// release is one asset of a release: the archive's bytes, compressed, and
// the pin of it.
func release(t *testing.T, archive []byte) (gz []byte, sums map[string]string) {
	t.Helper()
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	z.Write(archive)
	z.Close()
	sum := sha256.Sum256(b.Bytes())
	return b.Bytes(), map[string]string{Asset("linux", "amd64"): hex.EncodeToString(sum[:])}
}

func TestAFetchOverHTTPChecksAndDecompressesAndIsDoneOnce(t *testing.T) {
	gz, sums := release(t, []byte("!<arch>\nthe archive"))
	var gets atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pass, ok := r.BasicAuth(); !ok || pass != "secret" {
			http.Error(w, "private", http.StatusNotFound)
			return
		}
		if r.URL.Path != "/"+version+"/"+Asset("linux", "amd64") {
			http.NotFound(w, r)
			return
		}
		gets.Add(1)
		w.Write(gz)
	}))
	defer srv.Close()
	dir := filepath.Join(t.TempDir(), "lib")
	f := &Fetch{Base: srv.URL, Version: version, GOOS: "linux", GOARCH: "amd64", Dir: dir, Sums: sums, Token: "secret"}
	for range 2 {
		path, err := f.Run(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := os.ReadFile(path); string(got) != "!<arch>\nthe archive" || path != filepath.Join(dir, Archive) {
			t.Errorf("%s holds %q", path, got)
		}
	}
	if gets.Load() != 1 {
		t.Errorf("%d downloads, want 1: the second fetch found the archive in place", gets.Load())
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 2 {
		t.Errorf("the directory holds %d files, want the archive and its stamp", len(entries))
	}

	f.Token = ""
	f.Dir = t.TempDir()
	if _, err := f.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "WEIDA_FETCH_TOKEN") {
		t.Errorf("a fetch from a private release without a token: %v", err)
	}
}

func TestAnAssetWithOtherBytesIsRefusedAndNothingIsWritten(t *testing.T) {
	gz, _ := release(t, []byte("the archive"))
	_, otherSums := release(t, []byte("another archive"))
	base := t.TempDir()
	os.MkdirAll(filepath.Join(base, version), 0o755)
	os.WriteFile(filepath.Join(base, version, Asset("linux", "amd64")), gz, 0o644)
	dir := filepath.Join(t.TempDir(), "lib")
	f := &Fetch{Base: "file://" + base, Version: version, GOOS: "linux", GOARCH: "amd64", Dir: dir, Sums: otherSums}
	if _, err := f.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("an asset whose checksum the module does not pin: %v", err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Errorf("a refused fetch left %d files", len(entries))
	}

	_, sums := release(t, []byte("the archive"))
	f.Sums = sums
	if path, err := f.Run(t.Context()); err != nil {
		t.Errorf("the same asset from a file URL with its pin: %v", err)
	} else if got, _ := os.ReadFile(path); string(got) != "the archive" {
		t.Errorf("%s holds %q", path, got)
	}
}

func TestAPlatformOrAVersionWithoutAnArchiveSaysSo(t *testing.T) {
	_, sums := release(t, []byte("x"))
	f := &Fetch{Base: "file:///nowhere", Version: version, GOOS: "darwin", GOARCH: "arm64", Dir: t.TempDir(), Sums: sums}
	if _, err := f.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "no archive for darwin/arm64") {
		t.Errorf("a platform the release has no archive for: %v", err)
	}
	f.Sums = nil
	if _, err := f.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "pins no archive") {
		t.Errorf("a module version that pins nothing: %v", err)
	}
}
