//go:build integration

package main

// The integration tier: the release's assets against a stand-in of GitHub's
// release API, upload host and download host on a local HTTP server.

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

// fakeGitHub is GitHub's release API of one repository, as publish uses it:
// /api is api.github.com, /uploads uploads.github.com, /dl github.com.
type fakeGitHub struct {
	mu       sync.Mutex
	tags     map[string]bool
	releases map[string]*release
	files    map[int64][]byte
	next     int64
	calls    []string
	// raced makes the next release creation lose to another job, which
	// creates the release itself, as GitHub answers then.
	raced bool
}

func newFakeGitHub(tags ...string) *fakeGitHub {
	f := &fakeGitHub{tags: map[string]bool{}, releases: map[string]*release{}, files: map[int64][]byte{}, next: 1}
	for _, t := range tags {
		f.tags[t] = true
	}
	return f
}

func (f *fakeGitHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := r.URL.Path
	if tag, name, ok := strings.Cut(strings.TrimPrefix(p, "/dl/o/r/releases/download/"), "/"); ok && strings.HasPrefix(p, "/dl/") {
		// The download host serves anyone; a token here is a test failure.
		if r.Header.Get("Authorization") != "" {
			f.calls = append(f.calls, "download with a token")
		}
		if rel, ok := f.releases[tag]; ok {
			for _, a := range rel.Assets {
				if a.Name == name {
					w.Write(f.files[a.ID])
					return
				}
			}
		}
		http.NotFound(w, r)
		return
	}
	if r.Header.Get("Authorization") != "Bearer t" {
		http.Error(w, `{"message":"Bad credentials"}`, http.StatusUnauthorized)
		return
	}
	const api, uploads = "/api/repos/o/r", "/uploads/repos/o/r"
	switch {
	case r.Method == http.MethodGet && strings.HasPrefix(p, api+"/releases/tags/"):
		rel, ok := f.releases[strings.TrimPrefix(p, api+"/releases/tags/")]
		if !ok {
			http.NotFound(w, r)
			return
		}
		json.NewEncoder(w).Encode(rel)
	case r.Method == http.MethodGet && strings.HasPrefix(p, api+"/git/ref/tags/"):
		if !f.tags[strings.TrimPrefix(p, api+"/git/ref/tags/")] {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"object":{"type":"tag"}}`)
	case r.Method == http.MethodPost && p == api+"/releases":
		var req struct {
			Tag        string `json:"tag_name"`
			Prerelease bool   `json:"prerelease"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		rel := &release{ID: f.next, Tag: req.Tag}
		f.next++
		f.releases[req.Tag] = rel
		if f.raced {
			f.raced = false
			f.calls = append(f.calls, "another job creates "+req.Tag)
			w.WriteHeader(http.StatusUnprocessableEntity)
			fmt.Fprint(w, `{"message":"Validation Failed","errors":[{"resource":"Release","code":"already_exists","field":"tag_name"}]}`)
			return
		}
		f.calls = append(f.calls, fmt.Sprintf("create %s prerelease=%v", req.Tag, req.Prerelease))
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(rel)
	case r.Method == http.MethodPost && strings.HasPrefix(p, uploads+"/releases/") && strings.HasSuffix(p, "/assets"):
		id, _ := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(p, uploads+"/releases/"), "/assets"), 10, 64)
		rel := f.byID(id)
		if rel == nil || r.Header.Get("Content-Type") != "application/octet-stream" {
			http.Error(w, "bad upload", http.StatusBadRequest)
			return
		}
		data, _ := io.ReadAll(r.Body)
		a := asset{ID: f.next, Name: r.URL.Query().Get("name"), Size: int64(len(data))}
		f.next++
		f.files[a.ID] = data
		rel.Assets = append(rel.Assets, a)
		f.calls = append(f.calls, fmt.Sprintf("upload %s to %d", a.Name, rel.ID))
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(a)
	case r.Method == http.MethodDelete && strings.HasPrefix(p, api+"/releases/assets/"):
		id, _ := strconv.ParseInt(strings.TrimPrefix(p, api+"/releases/assets/"), 10, 64)
		for _, rel := range f.releases {
			rel.Assets = slices.DeleteFunc(rel.Assets, func(a asset) bool { return a.ID == id })
		}
		f.calls = append(f.calls, "delete "+strconv.FormatInt(id, 10))
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "unexpected "+r.Method+" "+p, http.StatusTeapot)
	}
}

func (f *fakeGitHub) byID(id int64) *release {
	for _, rel := range f.releases {
		if rel.ID == id {
			return rel
		}
	}
	return nil
}

func (f *fakeGitHub) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.calls
	f.calls = nil
	return c
}

// client is a github of the repository o/r on the fake's server.
func client(t *testing.T, fake *fakeGitHub, log io.Writer) *github {
	t.Helper()
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	return &github{api: srv.URL + "/api", uploads: srv.URL + "/uploads", downloads: srv.URL + "/dl", repo: "o/r", token: "t", client: srv.Client(), log: log}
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
	fake := newFakeGitHub("v0.1.0-alpha.20")
	g := client(t, fake, io.Discard)
	dir := assetsDir(t, map[string]string{
		"SHA256SUMS.txt":                 "sums",
		"libweida_full-linux-arm64.a.gz": "arm",
		"libweida_full-linux-amd64.a.gz": "amd",
	})
	if err := g.publish("v0.1.0-alpha.20", dir, false); err != nil {
		t.Fatal(err)
	}
	want := []string{"create v0.1.0-alpha.20 prerelease=true", "upload libweida_full-linux-amd64.a.gz to 1", "upload libweida_full-linux-arm64.a.gz to 1", "upload SHA256SUMS.txt to 1"}
	if got := fake.take(); !slices.Equal(got, want) {
		t.Errorf("calls %q, want %q", got, want)
	}
	// The rerun downloads every asset without a token and changes nothing.
	if err := g.publish("v0.1.0-alpha.20", dir, true); err != nil {
		t.Fatal(err)
	}
	if got := fake.take(); len(got) != 0 {
		t.Errorf("a rerun changed the release: %q", got)
	}
	// Another publish job's asset joins the release and leaves the others.
	swift := assetsDir(t, map[string]string{"CWeida.xcframework.zip": "zip"})
	if err := g.publish("v0.1.0-alpha.20", swift, true); err != nil {
		t.Fatal(err)
	}
	if got := fake.take(); !slices.Equal(got, []string{"upload CWeida.xcframework.zip to 1"}) {
		t.Errorf("another job's asset: calls %q", got)
	}
}

func TestAnAssetWithOtherBytesIsReplacedOnlyWhileNothingPinsIt(t *testing.T) {
	fake := newFakeGitHub("v1.0.0")
	var log bytes.Buffer
	g := client(t, fake, &log)
	first := assetsDir(t, map[string]string{"libweida_full-linux-amd64.a.gz": "first build"})
	if err := g.publish("v1.0.0", first, false); err != nil {
		t.Fatal(err)
	}
	fake.take()
	second := assetsDir(t, map[string]string{"libweida_full-linux-amd64.a.gz": "second build"})
	if err := g.publish("v1.0.0", second, true); err == nil || !strings.Contains(err.Error(), "is pinned") {
		t.Errorf("other bytes under a pin: %v", err)
	}
	if got := fake.take(); len(got) != 0 {
		t.Errorf("a refused rerun changed the release: %q", got)
	}
	if err := g.publish("v1.0.0", second, false); err != nil {
		t.Fatal(err)
	}
	if got := fake.take(); len(got) != 2 || !strings.HasPrefix(got[0], "delete ") || got[1] != "upload libweida_full-linux-amd64.a.gz to 1" {
		t.Errorf("replacing an unpinned asset: %q", got)
	}
	if !strings.Contains(log.String(), "replaced") {
		t.Errorf("the replacement is not reported:\n%s", log.String())
	}

	g.token = "wrong"
	if err := g.publish("v1.0.0", second, false); err == nil || !strings.Contains(err.Error(), "401") {
		t.Errorf("a token GitHub refuses: %v", err)
	}
}

func TestATagGitHubLacksGetsNoRelease(t *testing.T) {
	fake := newFakeGitHub()
	g := client(t, fake, io.Discard)
	dir := assetsDir(t, map[string]string{"CWeida.xcframework.zip": "zip"})
	if err := g.publish("v0.1.0-alpha.20", dir, true); err == nil || !strings.Contains(err.Error(), "is not on GitHub") {
		t.Errorf("a release of a tag GitHub lacks: %v", err)
	}
	if got := fake.take(); len(got) != 0 {
		t.Errorf("the refused release changed GitHub: %q", got)
	}
}

func TestAReleaseAnotherJobCreatedMeanwhileIsFilled(t *testing.T) {
	fake := newFakeGitHub("v0.1.0-alpha.20")
	fake.raced = true
	var log bytes.Buffer
	g := client(t, fake, &log)
	dir := assetsDir(t, map[string]string{"CWeida.xcframework.zip": "zip"})
	if err := g.publish("v0.1.0-alpha.20", dir, true); err != nil {
		t.Fatal(err)
	}
	want := []string{"another job creates v0.1.0-alpha.20", "upload CWeida.xcframework.zip to 1"}
	if got := fake.take(); !slices.Equal(got, want) {
		t.Errorf("calls %q, want %q", got, want)
	}
	if !strings.Contains(log.String(), "created meanwhile by another job") {
		t.Errorf("the lost race is not reported:\n%s", log.String())
	}
}
