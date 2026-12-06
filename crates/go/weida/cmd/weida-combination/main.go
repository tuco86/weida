// Command weida-combination is one binary importing every package of the
// module, all linking the one libweida_full.a (README §2 rule 4 of the
// plans: two Rust archives in one binary would collide). Each package adds
// a file of its own here that registers its part (weida.go is weida's); the
// program runs every part and checks each reports the version weida
// reports, so one archive serves them all. The CI's check (check.sh) builds
// it, checks it needs no weida shared library and defines the libraries'
// machinery once, and runs it; it prints "go combination: ok libweida_full
// <version> (<parts>)".
//
// A part needs no peer and no socket of its own: in-process transports
// only.
package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida"
)

// part is one package's part: it exercises the package over the archive and
// returns the version its library reports.
type part struct {
	name string
	run  func(ctx context.Context) (version string, err error)
}

var parts []part

// register adds a package's part; each file's init calls it.
func register(name string, run func(ctx context.Context) (string, error)) {
	parts = append(parts, part{name, run})
}

func main() {
	if err := runAll(); err != nil {
		fmt.Fprintln(os.Stderr, "go combination:", err)
		os.Exit(1)
	}
}

func runAll() error {
	slices.SortFunc(parts, func(a, b part) int { return strings.Compare(a.name, b.name) })
	want := weida.Version()
	var names []string
	for _, p := range parts {
		got, err := p.run(context.Background())
		if err != nil {
			return fmt.Errorf("%s: %w", p.name, err)
		}
		if got != want {
			return fmt.Errorf("%s reports the version %q, weida %q: not one archive", p.name, got, want)
		}
		names = append(names, p.name)
	}
	fmt.Printf("go combination: ok libweida_full %s (%s)\n", want, strings.Join(names, ", "))
	return nil
}
