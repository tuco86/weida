// Package archive is what the module knows of its released archives: the
// libweida_full.a of each platform a release carries as an asset, the
// checksums a module version pins, and the fetch cmd/weida-fetch runs, so a
// program builds with the module and no Rust toolchain
// (docs/libraries/weida-go.md, "Packaging").
//
// A module version pins its archives by the file SHA256SUMS of this
// package: empty on every commit of the repository's branches, it holds the
// checksums on the commit the module tag crates/go/weida/v<version> names,
// which the release's publish-go job makes on top of the release commit. Go
// verifies a module version's content (go.sum), so the checksums a program
// fetches against are the ones its build verified.
package archive

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
)

// ModulePath is the module's path.
const ModulePath = "git.doodleshnookie.net/tuco86/weida/crates/go/weida"

// DefaultBase is where the forge serves a release's assets, as
// <base>/<tag>/<asset>.
const DefaultBase = "https://git.doodleshnookie.net/tuco86/weida/releases/download"

// Archive is the file the module's packages link (-lweida_full).
const Archive = "libweida_full.a"

// SumsAsset is the release asset that repeats the pinned checksums, for a
// reader of the release.
const SumsAsset = "SHA256SUMS.txt"

//go:embed SHA256SUMS
var pinned string

// Asset is the release asset of the archive for goos/goarch, compressed.
func Asset(goos, goarch string) string {
	return "libweida_full-" + goos + "-" + goarch + ".a.gz"
}

// Tag is the release tag of a module version: the workspace's own tag,
// v<version>, beside the module tag crates/go/weida/v<version>.
func Tag(version string) string {
	return "v" + strings.TrimPrefix(version, "v")
}

// ParseSums reads checksums in sha256sum's format, "<64 hex digits>
// <name>" per line (a "*" before the name, binary mode, is allowed).
func ParseSums(text string) (map[string]string, error) {
	sums := map[string]string{}
	sc := bufio.NewScanner(strings.NewReader(text))
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		sum, name, ok := strings.Cut(line, " ")
		name = strings.TrimPrefix(strings.TrimSpace(name), "*")
		if b, err := hex.DecodeString(sum); !ok || err != nil || len(b) != sha256.Size || name == "" {
			return nil, fmt.Errorf("SHA256SUMS line %d is no checksum and name: %q", n, line)
		}
		if _, twice := sums[name]; twice {
			return nil, fmt.Errorf("SHA256SUMS names %s twice", name)
		}
		sums[name] = strings.ToLower(sum)
	}
	return sums, sc.Err()
}

// Pinned is the checksums this module version pins: none on a commit of a
// branch, the release's on a module tag's.
func Pinned() (map[string]string, error) {
	return ParseSums(pinned)
}

// ModuleVersion is the version of the module in the build bi describes:
// the main module's when the program is one of its commands run with
// `go run <path>@<version>`, else the version the main module requires
// (`go run <path>` in a module that requires it, as `go generate` runs it).
// A build of the module's own checkout has none.
func ModuleVersion(bi *debug.BuildInfo) (string, error) {
	if bi.Main.Path == ModulePath {
		if bi.Main.Version == "" || bi.Main.Version == "(devel)" {
			return "", errors.New("this is a build of the module's own checkout, which names no release: link the archive develop.sh builds, or pass -version")
		}
		return bi.Main.Version, nil
	}
	for _, d := range bi.Deps {
		if d.Path == ModulePath {
			return d.Version, nil
		}
	}
	return "", fmt.Errorf("the build requires no %s: pass -version", ModulePath)
}

// Fetch puts the archive of one platform of one release into a directory.
type Fetch struct {
	// Base is where the release's assets are: an http(s) URL served as
	// <base>/<tag>/<asset> (DefaultBase), or a file URL of a directory laid
	// out the same way.
	Base string
	// Version is the module version, e.g. v0.1.0-alpha.19.
	Version string
	// GOOS and GOARCH name the platform.
	GOOS, GOARCH string
	// Dir receives libweida_full.a.
	Dir string
	// Sums is the checksums the module version pins (Pinned).
	Sums map[string]string
	// Token, when set, is a forge token sent as the password of HTTP basic
	// authentication: the release of a private repository needs one with
	// read:repository.
	Token string
	// Client makes the HTTP requests; http.DefaultClient when nil.
	Client *http.Client
}

// stamp names, beside the archive, the asset and checksum it came from, so
// a second fetch of the same release leaves the archive as it is.
const stamp = Archive + ".sha256"

// Run fetches the archive into Dir: the asset of the platform, checked
// against the pinned checksum before it is decompressed, unless Dir holds
// the archive of that very asset already. It returns the archive's path.
func (f *Fetch) Run(ctx context.Context) (string, error) {
	asset := Asset(f.GOOS, f.GOARCH)
	want, ok := f.Sums[asset]
	switch {
	case len(f.Sums) == 0:
		return "", fmt.Errorf("module version %s pins no archive: only a module tag's commit does (crates/go/weida/%s)", f.Version, Tag(f.Version))
	case !ok:
		return "", fmt.Errorf("release %s carries no archive for %s/%s (it pins %s)", Tag(f.Version), f.GOOS, f.GOARCH, strings.Join(names(f.Sums), ", "))
	}
	target := filepath.Join(f.Dir, Archive)
	line := want + "  " + asset + "\n"
	if have, err := os.ReadFile(filepath.Join(f.Dir, stamp)); err == nil && string(have) == line {
		if _, err := os.Stat(target); err == nil {
			return target, nil
		}
	}
	if err := os.MkdirAll(f.Dir, 0o755); err != nil {
		return "", err
	}
	compressed, err := os.CreateTemp(f.Dir, asset+".*")
	if err != nil {
		return "", err
	}
	defer os.Remove(compressed.Name())
	defer compressed.Close()
	if err := f.download(ctx, asset, compressed); err != nil {
		return "", err
	}
	if _, err := compressed.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	h := sha256.New()
	if _, err := io.Copy(h, compressed); err != nil {
		return "", err
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		return "", fmt.Errorf("%s of release %s has the checksum %s, the module pins %s: refused", asset, Tag(f.Version), got, want)
	}
	if _, err := compressed.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	if err := decompress(compressed, f.Dir, target); err != nil {
		return "", fmt.Errorf("%s: %w", asset, err)
	}
	return target, os.WriteFile(filepath.Join(f.Dir, stamp), []byte(line), 0o644)
}

// download copies the asset of the release into w.
func (f *Fetch) download(ctx context.Context, asset string, w io.Writer) error {
	tag := Tag(f.Version)
	if dir, ok := strings.CutPrefix(f.Base, "file://"); ok {
		in, err := os.Open(filepath.Join(filepath.FromSlash(dir), tag, asset))
		if err != nil {
			return err
		}
		defer in.Close()
		_, err = io.Copy(w, in)
		return err
	}
	url := strings.TrimSuffix(f.Base, "/") + "/" + tag + "/" + asset
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	if f.Token != "" {
		req.SetBasicAuth("token", f.Token)
	}
	client := f.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		hint := ""
		if resp.StatusCode == http.StatusNotFound && f.Token == "" {
			hint = " (a release of a private repository needs a token: WEIDA_FETCH_TOKEN)"
		}
		return fmt.Errorf("GET %s: %s%s", url, resp.Status, hint)
	}
	_, err = io.Copy(w, resp.Body)
	return err
}

// decompress writes the gzip stream r to target, through a file beside it
// that replaces target only once it is whole.
func decompress(r io.Reader, dir, target string) error {
	z, err := gzip.NewReader(r)
	if err != nil {
		return err
	}
	out, err := os.CreateTemp(dir, Archive+".*")
	if err != nil {
		return err
	}
	defer os.Remove(out.Name())
	if _, err := io.Copy(out, z); err != nil {
		out.Close()
		return err
	}
	if err := z.Close(); err != nil {
		out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Rename(out.Name(), target)
}

func names(sums map[string]string) []string {
	return slices.Sorted(maps.Keys(sums))
}

// LinkFile is the Go source that makes package pkg link the archive in its
// directory's subdirectory rel (slash-separated): a cgo directive whose -L
// joins the link of every program that imports the package. Its file name
// carries the platform (LinkFileName), so it applies to that platform only.
func LinkFile(pkg, rel string) []byte {
	return []byte(fmt.Sprintf(`// Code generated by weida-fetch; DO NOT EDIT.

// The link of the module %s's packages finds %s here
// (weida-fetch put it there; docs/libraries/weida-go.md, "Packaging").

package %s

// #cgo LDFLAGS: -L${SRCDIR}/%s
import "C"
`, ModulePath, Archive, pkg, rel))
}

// LinkFileName is the name of the link file for goos/goarch, whose suffix
// restricts it to that platform.
func LinkFileName(goos, goarch string) string {
	return "weida_full_" + goos + "_" + goarch + ".go"
}
