// Command github-release makes the GitHub release of a tag hold a
// directory's files as its assets: the one GitHub client of the publish jobs
// that put release assets on github.com/tuco86/weida, where consumers fetch
// them (publish-go through crates/go/weida/publish.sh, publish-swift through
// crates/swift/weida/release.sh; decision 0050). Run it from anywhere with
// `go -C crates/github-release run . ...`; it needs the standard library only.
//
//	github-release [-repo <owner/name>] -tag <tag> [-pinned] <assets dir>
//
// The tag must be on GitHub already (push_tag of remotes.sh beside this file
// pushes it): GitHub would create a missing tag of a new release at the head
// of its default branch, so a release of a tag GitHub lacks is refused. It
// creates the release of the tag when GitHub has none (a prerelease for a
// prerelease version; one that another publish job created meanwhile is taken
// as it is), uploads every regular file of the directory that the release
// lacks, SHA256SUMS.txt last when there is one, and leaves an asset that has
// the same bytes, downloaded without a token as a consumer downloads it. An
// asset with other bytes is replaced while nothing pins the release's
// checksums, and refused with -pinned (a Go module tag that pins them, a
// Package.swift at the tag that names the checksum): a published version
// never changes. The files of other publish jobs on the same release are left
// as they are. The token is GITHUB_RELEASE_TOKEN, a fine-grained token of the
// repository with Contents read and write.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// sumsAsset is the asset that repeats checksums for a reader of the
// release; it goes last, once the files it names are there.
const sumsAsset = "SHA256SUMS.txt"

func main() {
	fl := flag.NewFlagSet("github-release", flag.ExitOnError)
	repo := fl.String("repo", "tuco86/weida", "the repository, owner/name")
	tag := fl.String("tag", "", "the release's tag, v<version>")
	pinned := fl.Bool("pinned", false, "the checksums of these assets are pinned already: an asset with other bytes is refused")
	fl.Parse(os.Args[1:])
	if *tag == "" || fl.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: github-release [-repo <owner/name>] -tag <tag> [-pinned] <assets dir>")
		os.Exit(2)
	}
	token := os.Getenv("GITHUB_RELEASE_TOKEN")
	if token == "" {
		fmt.Fprintln(os.Stderr, "github-release: GITHUB_RELEASE_TOKEN is empty")
		os.Exit(1)
	}
	g := &github{
		api:       "https://api.github.com",
		uploads:   "https://uploads.github.com",
		downloads: "https://github.com",
		repo:      *repo,
		token:     token,
		client:    http.DefaultClient,
		log:       os.Stdout,
	}
	if err := g.publish(*tag, fl.Arg(0), *pinned); err != nil {
		fmt.Fprintln(os.Stderr, "github-release:", err)
		os.Exit(1)
	}
}

// github is a GitHub repository's release API: the REST API, the host that
// takes uploads, and the one that serves a release's assets.
type github struct {
	api, uploads, downloads string
	repo, token             string
	client                  *http.Client
	log                     io.Writer
}

type release struct {
	ID     int64   `json:"id"`
	Tag    string  `json:"tag_name"`
	Assets []asset `json:"assets"`
}

type asset struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// publish makes the release of tag hold the files of dir, in name order and
// SHA256SUMS.txt last.
func (g *github) publish(tag, dir string, pinned bool) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var names []string
	for _, e := range entries {
		if e.Type().IsRegular() {
			names = append(names, e.Name())
		}
	}
	slices.SortFunc(names, func(a, b string) int {
		if c := cmpBool(a == sumsAsset, b == sumsAsset); c != 0 {
			return c
		}
		return strings.Compare(a, b)
	})
	rel, err := g.release(tag)
	if err != nil {
		return err
	}
	have := map[string]asset{}
	for _, a := range rel.Assets {
		have[a.Name] = a
	}
	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		if old, ok := have[name]; ok {
			same, err := g.same(tag, name, data)
			if err != nil {
				return err
			}
			if same {
				fmt.Fprintf(g.log, "%s of %s is on GitHub already\n", name, tag)
				continue
			}
			if pinned {
				return fmt.Errorf("%s of %s on GitHub has other bytes than this build, and its checksum is pinned: the release cannot change", name, tag)
			}
			if err := g.do(http.MethodDelete, fmt.Sprintf("%s/repos/%s/releases/assets/%d", g.api, g.repo, old.ID), "", nil, nil); err != nil {
				return err
			}
			fmt.Fprintf(g.log, "%s of %s had other bytes and nothing pinned them: replaced\n", name, tag)
		}
		if err := g.upload(rel.ID, name, data); err != nil {
			return err
		}
		fmt.Fprintf(g.log, "uploaded %s (%d bytes) to %s\n", name, len(data), tag)
	}
	return nil
}

func cmpBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return 1
	default:
		return -1
	}
}

// release is the release of tag, created when GitHub has none.
func (g *github) release(tag string) (*release, error) {
	rel, err := g.existing(tag)
	if !isStatus(err, http.StatusNotFound) {
		return rel, err
	}
	if err := g.do(http.MethodGet, g.api+"/repos/"+g.repo+"/git/ref/tags/"+url.PathEscape(tag), "", nil, nil); err != nil {
		if isStatus(err, http.StatusNotFound) {
			return nil, fmt.Errorf("the tag %s is not on GitHub: it is pushed before its release is made (push_tag of crates/github-release/remotes.sh), else GitHub would tag its default branch", tag)
		}
		return nil, err
	}
	version := strings.TrimPrefix(tag, "v")
	body, _ := json.Marshal(map[string]any{
		"tag_name": tag,
		"name":     "weida " + version,
		"body": "weida " + version + ". The assets are what the language packages that link the native library statically fetch: " +
			"the Go module's archives (libweida_full-<platform>.a.gz; the module tag crates/go/weida/" + tag + " pins their checksums, which SHA256SUMS.txt repeats) " +
			"and the Swift package's XCFramework (CWeida.xcframework.zip; Package.swift at " + tag + " pins its checksum). " +
			"docs/libraries/weida-go.md and docs/libraries/weida-swift.md say how a build fetches them.",
		"draft":      false,
		"prerelease": strings.Contains(version, "-"),
	})
	var created release
	err = g.do(http.MethodPost, g.api+"/repos/"+g.repo+"/releases", "application/json", bytes.NewReader(body), &created)
	if isStatus(err, http.StatusUnprocessableEntity) {
		// GitHub refuses a second release of a tag: another publish job made
		// it since the lookup above, and this one fills the same release.
		if rel, again := g.existing(tag); again == nil {
			fmt.Fprintf(g.log, "release %s was created meanwhile by another job (id %d, %d assets)\n", tag, rel.ID, len(rel.Assets))
			return rel, nil
		}
		return nil, err
	}
	if err != nil {
		return nil, err
	}
	fmt.Fprintf(g.log, "created release %s (id %d)\n", tag, created.ID)
	return &created, nil
}

// existing is the release of tag that GitHub has.
func (g *github) existing(tag string) (*release, error) {
	var rel release
	if err := g.do(http.MethodGet, g.api+"/repos/"+g.repo+"/releases/tags/"+url.PathEscape(tag), "", nil, &rel); err != nil {
		return nil, err
	}
	fmt.Fprintf(g.log, "release %s exists (id %d, %d assets)\n", tag, rel.ID, len(rel.Assets))
	return &rel, nil
}

// same reports whether the asset name of the release of tag has the bytes
// data, downloading it as a consumer of the release does: without a token.
func (g *github) same(tag, name string, data []byte) (bool, error) {
	u := g.downloads + "/" + g.repo + "/releases/download/" + url.PathEscape(tag) + "/" + url.PathEscape(name)
	resp, err := g.client.Get(u)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("GET %s: %s", u, resp.Status)
	}
	h := sha256.New()
	if _, err := io.Copy(h, resp.Body); err != nil {
		return false, err
	}
	want := sha256.Sum256(data)
	return bytes.Equal(h.Sum(nil), want[:]), nil
}

func (g *github) upload(id int64, name string, data []byte) error {
	u := fmt.Sprintf("%s/repos/%s/releases/%d/assets?name=%s", g.uploads, g.repo, id, url.QueryEscape(name))
	return g.do(http.MethodPost, u, "application/octet-stream", bytes.NewReader(data), nil)
}

type statusError struct {
	code int
	msg  string
}

func (e *statusError) Error() string { return e.msg }

func isStatus(err error, code int) bool {
	var status *statusError
	return errors.As(err, &status) && status.code == code
}

// do makes one API request to u with the token and decodes a JSON answer
// into out, when out is not nil.
func (g *github) do(method, u, contentType string, body io.Reader, out any) error {
	req, err := http.NewRequest(method, u, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+g.token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode/100 != 2 {
		return &statusError{resp.StatusCode, fmt.Sprintf("%s %s: %s: %s", method, req.URL.Path, resp.Status, bytes.TrimSpace(answer))}
	}
	if out != nil {
		return json.Unmarshal(answer, out)
	}
	return nil
}
