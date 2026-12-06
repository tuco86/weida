// Command release is the Go module's side of the publish-go job
// (.zeughaus-ci/publish-go.sh, through publish.sh beside go.mod); never part
// of a program built with the module.
//
//	release pack -out <dir> <goos>-<goarch>=<libweida_full.a>...
//	    compresses each archive into the release asset of its platform and
//	    writes SHA256SUMS (the module's pin) and SHA256SUMS.txt (its asset)
//	release proxy -out <dir> -version <v> [-time <rfc3339>] <module dir>
//	    writes a GOPROXY directory that serves the module tree at <v>, for
//	    the fetch-and-build test of a consumer with a fresh module cache
//	release forge -api <url> -repo <owner/name> -tag <tag> [-pinned] <assets dir>
//	    makes the forge release of the tag hold exactly the assets: creates
//	    the release when it is missing, uploads a missing asset, and leaves
//	    one with the same bytes; one with other bytes is replaced while no
//	    module tag pins the checksums, and refused once one does (-pinned).
//	    The token is FORGEJO_RELEASE_TOKEN.
package main

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/archive"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "pack":
		err = runPack(os.Args[2:])
	case "proxy":
		err = runProxy(os.Args[2:])
	case "forge":
		err = runForge(os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "release:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: release pack|proxy|forge ... (see the package doc)")
	os.Exit(2)
}

// ---- pack ----

func runPack(args []string) error {
	fl := flag.NewFlagSet("pack", flag.ExitOnError)
	out := fl.String("out", "", "the directory for the assets")
	fl.Parse(args)
	if *out == "" || fl.NArg() == 0 {
		return errors.New("pack needs -out and at least one <goos>-<goarch>=<archive>")
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		return err
	}
	var sums []string
	for _, arg := range fl.Args() {
		platform, path, ok := strings.Cut(arg, "=")
		goos, goarch, ok2 := strings.Cut(platform, "-")
		if !ok || !ok2 {
			return fmt.Errorf("%q is no <goos>-<goarch>=<archive>", arg)
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		asset := archive.Asset(goos, goarch)
		dst, err := os.Create(filepath.Join(*out, asset))
		if err != nil {
			in.Close()
			return err
		}
		sum, err := compress(dst, in)
		in.Close()
		if cerr := dst.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return fmt.Errorf("%s: %w", asset, err)
		}
		sums = append(sums, sum+"  "+asset+"\n")
		inInfo, err := os.Stat(path)
		if err != nil {
			return err
		}
		outInfo, err := os.Stat(filepath.Join(*out, asset))
		if err != nil {
			return err
		}
		fmt.Printf("%s: %d bytes, compressed %d bytes as %s\n", path, inInfo.Size(), outInfo.Size(), asset)
	}
	slices.SortFunc(sums, func(a, b string) int { return strings.Compare(a[66:], b[66:]) })
	text := []byte(strings.Join(sums, ""))
	if _, err := archive.ParseSums(string(text)); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(*out, archive.SumsAsset), text, 0o644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(*out, "SHA256SUMS"), text, 0o644)
}

// compress writes r to w as gzip with no name and no time in its header,
// so the same archive gives the same asset, and returns the asset's
// SHA-256.
func compress(w io.Writer, r io.Reader) (string, error) {
	h := sha256.New()
	z, err := gzip.NewWriterLevel(io.MultiWriter(w, h), gzip.BestCompression)
	if err != nil {
		return "", err
	}
	if _, err := io.Copy(z, r); err != nil {
		return "", err
	}
	if err := z.Close(); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// ---- proxy ----

func runProxy(args []string) error {
	fl := flag.NewFlagSet("proxy", flag.ExitOnError)
	out := fl.String("out", "", "the GOPROXY directory")
	version := fl.String("version", "", "the module version, v<semver>")
	stamp := fl.String("time", "", "the version's time, RFC 3339 (default: now)")
	fl.Parse(args)
	if *out == "" || *version == "" || fl.NArg() != 1 {
		return errors.New("proxy needs -out, -version and the module directory")
	}
	when := time.Now().UTC()
	if *stamp != "" {
		t, err := time.Parse(time.RFC3339, *stamp)
		if err != nil {
			return err
		}
		when = t.UTC()
	}
	root := fl.Arg(0)
	mod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		return err
	}
	dir := filepath.Join(*out, filepath.FromSlash(archive.ModulePath), "@v")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	var zipped bytes.Buffer
	if err := moduleZip(&zipped, os.DirFS(root), archive.ModulePath+"@"+*version); err != nil {
		return err
	}
	info, _ := json.Marshal(map[string]string{"Version": *version, "Time": when.Format(time.RFC3339)})
	for name, data := range map[string][]byte{
		"list":             []byte(*version + "\n"),
		*version + ".info": info,
		*version + ".mod":  mod,
		*version + ".zip":  zipped.Bytes(),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			return err
		}
	}
	return nil
}

// moduleZip writes the module zip of the tree fsys, every regular file under
// the prefix <path>@<version>/, as the go command downloads it. The tree is
// one module: no nested go.mod, no vendor directory, no symbolic link.
func moduleZip(w io.Writer, fsys fs.FS, prefix string) error {
	z := zip.NewWriter(w)
	err := fs.WalkDir(fsys, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name != "." && (d.Name() == ".git" || d.Name() == "vendor") {
				return fmt.Errorf("%s: no module zip holds it", name)
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("%s is no regular file", name)
		}
		if name != "go.mod" && filepath.Base(name) == "go.mod" {
			return fmt.Errorf("%s: a nested module", name)
		}
		data, err := fs.ReadFile(fsys, name)
		if err != nil {
			return err
		}
		f, err := z.Create(prefix + "/" + name)
		if err != nil {
			return err
		}
		_, err = f.Write(data)
		return err
	})
	if err != nil {
		return err
	}
	return z.Close()
}

// ---- forge ----

func runForge(args []string) error {
	fl := flag.NewFlagSet("forge", flag.ExitOnError)
	api := fl.String("api", "https://git.doodleshnookie.net/api/v1", "the forge's API")
	repo := fl.String("repo", "tuco86/weida", "the repository, owner/name")
	tag := fl.String("tag", "", "the release's tag, v<version>")
	pinned := fl.Bool("pinned", false, "a module tag pins these checksums already: an asset with other bytes is refused")
	fl.Parse(args)
	if *tag == "" || fl.NArg() != 1 {
		return errors.New("forge needs -tag and the assets directory")
	}
	token := os.Getenv("FORGEJO_RELEASE_TOKEN")
	if token == "" {
		return errors.New("FORGEJO_RELEASE_TOKEN is empty")
	}
	f := &forge{api: strings.TrimSuffix(*api, "/"), repo: *repo, token: token, client: http.DefaultClient, log: os.Stdout}
	return f.publish(*tag, fl.Arg(0), *pinned)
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

// publish makes the release of tag hold the files of dir: the archives
// first, SHA256SUMS.txt last.
func (f *forge) publish(tag, dir string, pinned bool) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var names []string
	for _, e := range entries {
		if e.Type().IsRegular() && e.Name() != "SHA256SUMS" {
			names = append(names, e.Name())
		}
	}
	slices.SortFunc(names, func(a, b string) int {
		if c := cmpBool(a == archive.SumsAsset, b == archive.SumsAsset); c != 0 {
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
				return fmt.Errorf("%s of %s on the forge has other bytes than this build, and the module tag pins them: the release cannot change", name, tag)
			}
			if err := f.do(http.MethodDelete, fmt.Sprintf("/repos/%s/releases/%d/assets/%d", f.repo, rel.ID, old.ID), "", nil, nil); err != nil {
				return err
			}
			fmt.Fprintf(f.log, "%s of %s had other bytes and no module tag pinned it: replaced\n", name, tag)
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
		"tag_name":   tag,
		"name":       "weida " + version,
		"body":       "weida " + version + ". The Go module's archives: libweida_full.a per platform, gzip-compressed; the module tag crates/go/weida/" + tag + " pins their checksums (SHA256SUMS.txt repeats them). docs/libraries/weida-go.md says how a Go build fetches them.",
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
