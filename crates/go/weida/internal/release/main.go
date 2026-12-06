// Command release is the Go module's side of the publish-go job
// (.zeughaus-ci/publish-go.sh, through publish.sh beside go.mod); never part
// of a program built with the module. The forge release itself is
// crates/forge-release, which every publish job with release assets shares.
//
//	release pack -out <dir> <goos>-<goarch>=<libweida_full.a>...
//	    compresses each archive into the release asset of its platform and
//	    writes SHA256SUMS (the module's pin) and SHA256SUMS.txt (its asset)
//	release proxy -out <dir> -version <v> [-time <rfc3339>] <module dir>
//	    writes a GOPROXY directory that serves the module tree at <v>, for
//	    the fetch-and-build test of a consumer with a fresh module cache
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
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "release:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: release pack|proxy ... (see the package doc)")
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
