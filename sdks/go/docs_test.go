//go:build felixfake

package felix

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// docsPrelude declares what the snippets use and the pages describe in words.
const docsPrelude = `package docs

import (
	"context"

	felix "github.com/GetFelix/felix/sdks/go"
)

var (
	ctx               context.Context
	client, admin     *felix.Client
	events, orders    *felix.Stream
	settings          *felix.Cache
	producer          *felix.Producer
	token             string
	expected          uint64
	readings          [][]byte
	batches           [][][]byte
	err               error
)

func handle(*felix.Event)            {}
func loadPositions() felix.Positions { return nil }
func savePositions(felix.Positions)  {}
func process([]byte) error           { return nil }
func raise(value []byte) []byte      { return value }
func apply(string, []byte)           {}
func remove(string)                  {}
`

var goBlock = regexp.MustCompile("(?ms)^```go\n(.*?)^```$")

// Every Go block in the README and on the client page is vetted as the program
// of somebody who depends on this module. A block that is not a file of its own
// becomes the body of a function.
func TestDocsSnippetsCompile(t *testing.T) {
	pages := []string{"README.md", "../../docs-site/src/content/docs/clients/go.md"}
	root := t.TempDir()
	module, err := os.Getwd()
	must(t, err)
	write := func(name, text string) {
		t.Helper()
		path := filepath.Join(root, name)
		must(t, os.MkdirAll(filepath.Dir(path), 0o755))
		must(t, os.WriteFile(path, []byte(text), 0o600))
	}
	write("go.mod", fmt.Sprintf(`module docs

go 1.26

require github.com/GetFelix/felix/sdks/go v0.0.0

replace github.com/GetFelix/felix/sdks/go => %q
`, filepath.ToSlash(module)))

	for p, page := range pages {
		data, err := os.ReadFile(page)
		if os.IsNotExist(err) {
			t.Logf("no %s here: this is a copy of the module alone", page)
			continue
		}
		must(t, err)
		// A checkout on Windows can have carriage returns.
		text := strings.ReplaceAll(string(data), "\r\n", "\n")
		blocks := goBlock.FindAllStringSubmatchIndex(text, -1)
		if len(blocks) != strings.Count(text, "```go") || len(blocks) == 0 {
			t.Fatalf("%s: read %d blocks", page, len(blocks))
		}
		for _, at := range blocks {
			code := text[at[2]:at[3]]
			line := 1 + strings.Count(text[:at[2]], "\n")
			dir := fmt.Sprintf("p%d/line%d", p, line)
			// Errors then name the page and its line.
			mark := fmt.Sprintf("//line %s:%d\n", filepath.Base(page), line)
			if strings.HasPrefix(code, "package ") {
				write(dir+"/main.go", mark+code)
				if !strings.Contains(code, "func main()") {
					write(dir+"/rest.go", "package main\n\nfunc main() {}\n")
				}
				continue
			}
			write(dir+"/prelude.go", docsPrelude)
			write(dir+"/block.go", "package docs\n\n"+importsFor(code)+"\nfunc _() error {\nif ctx != nil {\n"+mark+code+"\n}\nreturn err\n}\n")
		}
	}
	vet := exec.CommandContext(t.Context(), "go", "vet", "-tags", "felixfake", "./...")
	vet.Dir = root
	vet.Env = append(os.Environ(), "GOFLAGS=-mod=mod", "GOWORK=off", "GOPROXY=off")
	if out, err := vet.CombinedOutput(); err != nil {
		t.Errorf("%v\n%s", err, bytes.TrimSpace(out))
	}
}

func importsFor(code string) string {
	lines := []string{}
	for _, name := range []string{"errors", "fmt", "log", "time"} {
		if regexp.MustCompile(`\b` + name + `\.[A-Z]`).MatchString(code) {
			lines = append(lines, fmt.Sprintf("import %q\n", name))
		}
	}
	if strings.Contains(code, "felix.") {
		lines = append(lines, "import felix \"github.com/GetFelix/felix/sdks/go\"\n")
	}
	slices.Sort(lines)
	return strings.Join(lines, "")
}
