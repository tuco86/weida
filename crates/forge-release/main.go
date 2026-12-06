// Command forge-release makes the forge release of a tag hold a directory's
// files as its assets: the one forge client of the publish jobs that put
// release assets on git.doodleshnookie.net (publish-go through
// crates/go/weida/publish.sh, publish-swift through
// crates/swift/weida/release.sh). Run it from anywhere with
// `go -C crates/forge-release run . ...`; it needs the standard library only.
//
//	forge-release [-api <url>] [-repo <owner/name>] -tag <tag> [-pinned] <assets dir>
//
// It creates the release of the tag when the forge has none (a prerelease
// for a prerelease version), uploads every regular file of the directory that
// the release lacks, SHA256SUMS.txt last when there is one, and leaves an
// asset that has the same bytes. An asset with other bytes is replaced while
// nothing pins the release's checksums, and refused with -pinned (a Go module
// tag that pins them, a Package.swift at the tag that names the checksum):
// a published version never changes. The files of other publish jobs on the
// same release are left as they are. The token is FORGEJO_RELEASE_TOKEN.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"mime/multipart"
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
	fl := flag.NewFlagSet("forge-release", flag.ExitOnError)
	api := fl.String("api", "https://git.doodleshnookie.net/api/v1", "the forge's API")
	repo := fl.String("repo", "tuco86/weida", "the repository, owner/name")
	tag := fl.String("tag", "", "the release's tag, v<version>")
	pinned := fl.Bool("pinned", false, "the checksums of these assets are pinned already: an asset with other bytes is refused")
	fl.Parse(os.Args[1:])
	if *tag == "" || fl.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: forge-release [-api <url>] [-repo <owner/name>] -tag <tag> [-pinned] <assets dir>")
		os.Exit(2)
	}
	token := os.Getenv("FORGEJO_RELEASE_TOKEN")
	if token == "" {
		fmt.Fprintln(os.Stderr, "forge-release: FORGEJO_RELEASE_TOKEN is empty")
		os.Exit(1)
	}
	f := &forge{api: strings.TrimSuffix(*api, "/"), repo: *repo, token: token, client: http.DefaultClient, log: os.Stdout}
	if err := f.publish(*tag, fl.Arg(0), *pinned); err != nil {
		fmt.Fprintln(os.Stderr, "forge-release:", err)
		os.Exit(1)
	}
}

// forge is a Forgejo repository's release API.
type forge struct {
	api, repo, token string
	client           *http.Client
	log              io.Writer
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
func (f *forge) publish(tag, dir string, pinned bool) error {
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
	rel, err := f.release(tag)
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
			same, err := f.same(tag, name, data)
			if err != nil {
				return err
			}
			if same {
				fmt.Fprintf(f.log, "%s of %s is on the forge already\n", name, tag)
				continue
			}
			if pinned {
				return fmt.Errorf("%s of %s on the forge has other bytes than this build, and its checksum is pinned: the release cannot change", name, tag)
			}
			if err := f.do(http.MethodDelete, fmt.Sprintf("/repos/%s/releases/%d/assets/%d", f.repo, rel.ID, old.ID), "", nil, nil); err != nil {
				return err
			}
			fmt.Fprintf(f.log, "%s of %s had other bytes and nothing pinned them: replaced\n", name, tag)
		}
		if err := f.upload(rel.ID, name, data); err != nil {
			return err
		}
		fmt.Fprintf(f.log, "uploaded %s (%d bytes) to %s\n", name, len(data), tag)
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

// release is the release of tag, created when the forge has none.
func (f *forge) release(tag string) (*release, error) {
	var rel release
	err := f.do(http.MethodGet, "/repos/"+f.repo+"/releases/tags/"+url.PathEscape(tag), "", nil, &rel)
	var status *statusError
	switch {
	case err == nil:
		fmt.Fprintf(f.log, "release %s exists (id %d, %d assets)\n", tag, rel.ID, len(rel.Assets))
		return &rel, nil
	case errors.As(err, &status) && status.code == http.StatusNotFound:
	default:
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
	if err := f.do(http.MethodPost, "/repos/"+f.repo+"/releases", "application/json", bytes.NewReader(body), &rel); err != nil {
		return nil, err
	}
	fmt.Fprintf(f.log, "created release %s (id %d)\n", tag, rel.ID)
	return &rel, nil
}

// same reports whether the asset name of the release of tag has the bytes
// data, downloading it as a reader of the release would.
func (f *forge) same(tag, name string, data []byte) (bool, error) {
	u := strings.TrimSuffix(f.api, "/api/v1") + "/" + f.repo + "/releases/download/" + url.PathEscape(tag) + "/" + url.PathEscape(name)
	req, err := http.NewRequest(http.MethodGet, u, nil)
	if err != nil {
		return false, err
	}
	req.SetBasicAuth("token", f.token)
	resp, err := f.client.Do(req)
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

func (f *forge) upload(id int64, name string, data []byte) error {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	part, err := mw.CreateFormFile("attachment", name)
	if err != nil {
		return err
	}
	if _, err := part.Write(data); err != nil {
		return err
	}
	if err := mw.Close(); err != nil {
		return err
	}
	return f.do(http.MethodPost, fmt.Sprintf("/repos/%s/releases/%d/assets?name=%s", f.repo, id, url.QueryEscape(name)), mw.FormDataContentType(), &body, nil)
}

type statusError struct {
	code int
	msg  string
}

func (e *statusError) Error() string { return e.msg }

// do makes one API request with the token and decodes a JSON answer into
// out, when out is not nil.
func (f *forge) do(method, path, contentType string, body io.Reader, out any) error {
	req, err := http.NewRequest(method, f.api+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "token "+f.token)
	req.Header.Set("Accept", "application/json")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := f.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode/100 != 2 {
		return &statusError{resp.StatusCode, fmt.Sprintf("%s %s: %s: %s", method, path, resp.Status, bytes.TrimSpace(answer))}
	}
	if out != nil {
		return json.Unmarshal(answer, out)
	}
	return nil
}
