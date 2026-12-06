// Command gen writes the module's include/ directory from the workspace:
// a copy of every library header libweida_full carries (weida.h and each
// weida_<p>.h, cbindgen's output in its C crate) and, generated from each,
// its go_<name> wrappers (weida_go.h, weida_<p>_go.h). weida_go_core.h,
// which every generated header includes, is the one file of include/ it
// does not write.
//
// Run from the module directory (crates/go/weida), which `go generate`
// does: `go run ./internal/gen` writes, `go run ./internal/gen -verify`
// writes nothing and fails when a file differs from what it would write,
// is missing, or is no file of its (the CI's check). A fetched module
// builds from the committed include/ and never runs it.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
)

func main() {
	verify := flag.Bool("verify", false, "write nothing; fail when include/ differs from what would be written")
	root := flag.String("root", "../../..", "the workspace root, from the module directory")
	out := flag.String("out", "include", "the directory to write, from the module directory")
	flag.Parse()
	if err := run(*root, *out, *verify); err != nil {
		fmt.Fprintln(os.Stderr, "gen:", err)
		os.Exit(1)
	}
}

func run(root, out string, verify bool) error {
	want := map[string][]byte{}
	for _, lib := range libraries {
		src, err := os.ReadFile(filepath.Join(root, lib.header))
		if err != nil {
			return err
		}
		fns, err := parse(string(src))
		if err != nil {
			return fmt.Errorf("%s: %w", lib.header, err)
		}
		wrappers, err := generate(lib, fns)
		if err != nil {
			return fmt.Errorf("%s: %w", lib.header, err)
		}
		want[filepath.Base(lib.header)] = src
		want[lib.wrappers()] = []byte(wrappers)
	}

	if !verify {
		if err := os.MkdirAll(out, 0o755); err != nil {
			return err
		}
	}
	var problems []string
	names := make([]string, 0, len(want))
	for name := range want {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		path := filepath.Join(out, name)
		if !verify {
			if err := os.WriteFile(path, want[name], 0o644); err != nil {
				return err
			}
			continue
		}
		have, err := os.ReadFile(path)
		switch {
		case os.IsNotExist(err):
			problems = append(problems, "missing: "+path)
		case err != nil:
			return err
		case !bytes.Equal(have, want[name]):
			problems = append(problems, "stale: "+path+" differs from what `go run ./internal/gen` writes")
		}
	}
	entries, err := os.ReadDir(out)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if _, ok := want[e.Name()]; ok || e.Name() == coreHeader {
			continue
		}
		path := filepath.Join(out, e.Name())
		if verify {
			problems = append(problems, "stray: "+path+" is no file of the generator")
		} else if err := os.Remove(path); err != nil {
			return err
		}
	}
	for _, p := range problems {
		fmt.Fprintln(os.Stderr, p)
	}
	if len(problems) > 0 {
		return fmt.Errorf("%s is not what the workspace's headers give: run `go run ./internal/gen` in crates/go/weida", out)
	}
	return nil
}
