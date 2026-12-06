// Command weida-fetch puts the libweida_full.a of a release in place, so a
// program builds with this module and no Rust toolchain: it downloads the
// archive of the platform from the forge release of the module's version,
// checks it against the checksums that module version pins, and
// decompresses it (docs/libraries/weida-go.md, "Packaging").
//
// Go runs no go:generate directive of a dependency, and its module cache is
// read-only, so the directive lives in a package of your module:
//
//	//go:generate go run git.doodleshnookie.net/tuco86/weida/crates/go/weida/cmd/weida-fetch
//
// `go generate` then writes weida_full/<goos>_<goarch>/libweida_full.a
// beside that package (keep it out of version control) and
// weida_full_<goos>_<goarch>.go, a cgo directive whose -L makes every
// program that imports the package link it: `go build` needs nothing else.
// The version is the one your go.mod requires.
//
// Run by hand (no $GOPACKAGE), it writes the archive into -dir (by default
// <user cache dir>/weida/<version>/<goos>_<goarch>) and prints the
// CGO_LDFLAGS a build sets to link it.
//
// A release of a private repository needs a forge token with
// read:repository in WEIDA_FETCH_TOKEN.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"runtime/debug"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/archive"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "weida-fetch:", err)
		os.Exit(1)
	}
}

func run() error {
	goos, goarch := os.Getenv("GOOS"), os.Getenv("GOARCH")
	if goos == "" {
		goos = runtime.GOOS
	}
	if goarch == "" {
		goarch = runtime.GOARCH
	}
	version := flag.String("version", "", "the module version, e.g. v0.1.0-alpha.19 (default: the one this build requires)")
	flag.StringVar(&goos, "goos", goos, "the platform's GOOS (default: $GOOS, else this machine's)")
	flag.StringVar(&goarch, "goarch", goarch, "the platform's GOARCH (default: $GOARCH, else this machine's)")
	dir := flag.String("dir", "", "the directory for libweida_full.a (default: weida_full/<goos>_<goarch> under go generate, else the user cache)")
	base := flag.String("base", archive.DefaultBase, "where the release assets are: <base>/<tag>/<asset>, http(s) or file://")
	flag.Parse()

	if *version == "" {
		bi, ok := debug.ReadBuildInfo()
		if !ok {
			return fmt.Errorf("no build information: pass -version")
		}
		v, err := archive.ModuleVersion(bi)
		if err != nil {
			return err
		}
		*version = v
	}
	sums, err := archive.Pinned()
	if err != nil {
		return err
	}
	pkg := os.Getenv("GOPACKAGE")
	platform := goos + "_" + goarch
	rel := path.Join("weida_full", platform)
	switch {
	case *dir != "":
	case pkg != "":
		*dir = filepath.FromSlash(rel)
	default:
		cache, err := os.UserCacheDir()
		if err != nil {
			return err
		}
		*dir = filepath.Join(cache, "weida", *version, platform)
	}
	f := &archive.Fetch{
		Base:    *base,
		Version: *version,
		GOOS:    goos,
		GOARCH:  goarch,
		Dir:     *dir,
		Sums:    sums,
		Token:   os.Getenv("WEIDA_FETCH_TOKEN"),
	}
	target, err := f.Run(context.Background())
	if err != nil {
		return err
	}
	if pkg != "" && *dir == filepath.FromSlash(rel) {
		name := archive.LinkFileName(goos, goarch)
		if err := os.WriteFile(name, archive.LinkFile(pkg, rel), 0o644); err != nil {
			return err
		}
		fmt.Printf("weida-fetch: %s and %s for %s/%s of %s\n", target, name, goos, goarch, *version)
		return nil
	}
	abs, err := filepath.Abs(filepath.Dir(target))
	if err != nil {
		return err
	}
	fmt.Printf("weida-fetch: %s for %s/%s of %s\nCGO_LDFLAGS=-L%s\n", target, goos, goarch, *version, abs)
	return nil
}
