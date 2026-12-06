//go:build integration

package main

// The integration tier: the release's assets against a stand-in of
// Forgejo's release API on a local HTTP server.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// fakeForge is Forgejo's release API of one repository, as publish uses it.
type fakeForge struct {
	mu       sync.Mutex
	releases map[string]*release
	files    map[int64][]byte
	next     int64
	calls    []string
}

func newFakeForge() *fakeForge {
	return &fakeForge{releases: map[string]*release{}, files: map[int64][]byte{}, next: 1}
}

func (f *fakeForge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	const repo = "/api/v1/repos/o/r"
	authorized := r.Header.Get("Authorization") == "token t"
	if _, pass, ok := r.BasicAuth(); ok && pass == "t" {
		authorized = true
	}
	if !authorized {
		http.Error(w, "no token", http.StatusUnauthorized)
		return
	}
	p := r.URL.Path
	switch {
	case r.Method == http.MethodGet && strings.HasPrefix(p, repo+"/releases/tags/"):
		rel, ok := f.releases[strings.TrimPrefix(p, repo+"/releases/tags/")]
		if !ok {
			http.NotFound(w, r)
			return
		}
		json.NewEncoder(w).Encode(rel)
	case r.Method == http.MethodPost && p == repo+"/releases":
		var req struct {
			Tag        string `json:"tag_name"`
			Prerelease bool   `json:"prerelease"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		rel := &release{ID: f.next, Tag: req.Tag}
		f.next++
		f.releases[req.Tag] = rel
		f.calls = append(f.calls, fmt.Sprintf("create %s prerelease=%v", req.Tag, req.Prerelease))
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(rel)
	case r.Method == http.MethodPost && strings.HasSuffix(p, "/assets"):
		rel := f.byID(p)
		file, _, err := r.FormFile("attachment")
		if rel == nil || err != nil {
			http.Error(w, "bad upload", http.StatusBadRequest)
			return
		}
		data, _ := io.ReadAll(file)
		a := asset{ID: f.next, Name: r.URL.Query().Get("name"), Size: int64(len(data))}
		f.next++
		f.files[a.ID] = data
		rel.Assets = append(rel.Assets, a)
		f.calls = append(f.calls, "upload "+a.Name)
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(a)
	case r.Method == http.MethodDelete && strings.Contains(p, "/assets/"):
		rel := f.byID(p)
		id, _ := strconv.ParseInt(p[strings.LastIndex(p, "/")+1:], 10, 64)
		rel.Assets = slices.DeleteFunc(rel.Assets, func(a asset) bool { return a.ID == id })
		f.calls = append(f.calls, "delete "+strconv.FormatInt(id, 10))
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodGet && strings.HasPrefix(p, "/o/r/releases/download/"):
		tag, name, _ := strings.Cut(strings.TrimPrefix(p, "/o/r/releases/download/"), "/")
		if rel, ok := f.releases[tag]; ok {
			for _, a := range rel.Assets {
				if a.Name == name {
					w.Write(f.files[a.ID])
					return
				}
			}
		}
		http.NotFound(w, r)
	default:
		http.Error(w, "unexpected "+r.Method+" "+p, http.StatusTeapot)
	}
}

// byID is the release whose id follows /releases/ in path p.
func (f *fakeForge) byID(p string) *release {
	rest := p[strings.Index(p, "/releases/")+len("/releases/"):]
	id, _ := strconv.ParseInt(strings.SplitN(rest, "/", 2)[0], 10, 64)
	for _, rel := range f.releases {
		if rel.ID == id {
			return rel
		}
	}
	return nil
}

func (f *fakeForge) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.calls
	f.calls = nil
	return c
}

func assetsDir(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestAReleaseIsCreatedFilledAndARerunLeavesIt(t *testing.T) {
	fake := newFakeForge()
	srv := httptest.NewServer(fake)
	defer srv.Close()
	f := &forge{api: srv.URL + "/api/v1", repo: "o/r", token: "t", client: srv.Client(), log: io.Discard}
	dir := assetsDir(t, map[string]string{
		"SHA256SUMS.txt":                 "sums",
		"libweida_full-linux-arm64.a.gz": "arm",
		"libweida_full-linux-amd64.a.gz": "amd",
	})
	if err := f.publish("v0.1.0-alpha.19", dir, false); err != nil {
		t.Fatal(err)
	}
	want := []string{"create v0.1.0-alpha.19 prerelease=true", "upload libweida_full-linux-amd64.a.gz", "upload libweida_full-linux-arm64.a.gz", "upload SHA256SUMS.txt"}
	if got := fake.take(); !slices.Equal(got, want) {
		t.Errorf("calls %q, want %q", got, want)
	}
	if err := f.publish("v0.1.0-alpha.19", dir, true); err != nil {
		t.Fatal(err)
	}
	if got := fake.take(); len(got) != 0 {
		t.Errorf("a rerun changed the release: %q", got)
	}
	// Another publish job's asset joins the release and leaves the others.
	swift := assetsDir(t, map[string]string{"CWeida.xcframework.zip": "zip"})
	if err := f.publish("v0.1.0-alpha.19", swift, true); err != nil {
		t.Fatal(err)
	}
	if got := fake.take(); !slices.Equal(got, []string{"upload CWeida.xcframework.zip"}) {
		t.Errorf("another job's asset: calls %q", got)
	}
}

func TestAnAssetWithOtherBytesIsReplacedOnlyWhileNothingPinsIt(t *testing.T) {
	fake := newFakeForge()
	srv := httptest.NewServer(fake)
	defer srv.Close()
	var log bytes.Buffer
	f := &forge{api: srv.URL + "/api/v1", repo: "o/r", token: "t", client: srv.Client(), log: &log}
	first := assetsDir(t, map[string]string{"libweida_full-linux-amd64.a.gz": "first build"})
	if err := f.publish("v1.0.0", first, false); err != nil {
		t.Fatal(err)
	}
	fake.take()
	second := assetsDir(t, map[string]string{"libweida_full-linux-amd64.a.gz": "second build"})
	if err := f.publish("v1.0.0", second, true); err == nil || !strings.Contains(err.Error(), "is pinned") {
		t.Errorf("other bytes under a pin: %v", err)
	}
	if got := fake.take(); len(got) != 0 {
		t.Errorf("a refused rerun changed the release: %q", got)
	}
	if err := f.publish("v1.0.0", second, false); err != nil {
		t.Fatal(err)
	}
	if got := fake.take(); len(got) != 2 || !strings.HasPrefix(got[0], "delete ") || got[1] != "upload libweida_full-linux-amd64.a.gz" {
		t.Errorf("replacing an unpinned asset: %q", got)
	}
	if !strings.Contains(log.String(), "replaced") {
		t.Errorf("the replacement is not reported:\n%s", log.String())
	}

	f.token = "wrong"
	if err := f.publish("v1.0.0", second, false); err == nil || !strings.Contains(err.Error(), "401") {
		t.Errorf("a token the forge refuses: %v", err)
	}
}
