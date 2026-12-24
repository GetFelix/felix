package felix

import (
	"cmp"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// resultsEnv names the file that `felix-conformance verify` reads.
const resultsEnv = "FELIX_CONFORMANCE_RESULTS"

// pending is every scenario of the catalogue that no test covers, and why. They
// are reported as skipped, so a required one here would fail the verdict.
var pending = map[string]string{
	"ack.duplicate_reports_the_original_offset": "a producer numbers its batches itself, so no call sends one twice on purpose",
	"ack.offset_negotiated":                     "libfelix always offers the flag",
	"client.stream_deleted_is_reported":         "the fixture cannot delete a stream; the tests against the fake library cover it",
	"queue.group_configure_sets_claims":         "the C ABI has no call for it",
	"sharded.a_lost_shard_is_surfaced":          "it needs a broker killed, and the faults here all heal; the tests against the fake library cover it",
}

var conformance conformanceResults

// scenario says which scenarios of felix-conformance's catalogue the test
// covers. Call it first, so that it sees what every other cleanup reports.
func scenario(t *testing.T, ids ...string) {
	t.Helper()
	t.Cleanup(func() { conformance.record(t, ids...) })
}

func TestMain(m *testing.M) {
	code := m.Run()
	if path := os.Getenv(resultsEnv); path != "" {
		if err := conformance.write(path); err != nil {
			fmt.Fprintln(os.Stderr, "conformance results:", err)
			code = max(code, 1)
		}
	}
	os.Exit(code)
}

type conformanceOutcome struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
}

// conformanceResults holds the worst outcome of the tests of each scenario.
type conformanceResults struct {
	mu       sync.Mutex
	outcomes map[string]conformanceOutcome
}

func (r *conformanceResults) record(t interface {
	Failed() bool
	Skipped() bool
	Name() string
}, ids ...string) {
	status, detail := "pass", ""
	switch {
	case t.Failed():
		status, detail = "fail", t.Name()+" failed"
	case t.Skipped():
		status, detail = "skip", t.Name()+" was skipped"
	}
	rank := func(status string) int { return slices.Index([]string{"", "pass", "skip", "fail"}, status) }
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.outcomes == nil {
		r.outcomes = map[string]conformanceOutcome{}
	}
	for _, id := range ids {
		if rank(status) > rank(r.outcomes[id].Status) {
			r.outcomes[id] = conformanceOutcome{id, status, detail}
		}
	}
}

// write writes nothing when no scenario ran, so that the verdict is "not
// written" and not a list of skips.
func (r *conformanceResults) write(path string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.outcomes) == 0 {
		return nil
	}
	outcomes := slices.Collect(maps.Values(r.outcomes))
	for id, why := range pending {
		outcomes = append(outcomes, conformanceOutcome{id, "skip", why})
	}
	slices.SortFunc(outcomes, func(a, b conformanceOutcome) int { return cmp.Compare(a.ID, b.ID) })
	data, err := json.MarshalIndent(map[string]any{
		"client": "felix (Go)", "version": "devel", "outcomes": outcomes,
	}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o600)
}

type outcomeOf struct{ failed, skipped bool }

func (o outcomeOf) Failed() bool  { return o.failed }
func (o outcomeOf) Skipped() bool { return o.skipped }
func (o outcomeOf) Name() string  { return "TestX" }

func TestConformanceResults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "results.json")
	var r conformanceResults
	if err := r.write(path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("a run of no scenario wrote a file: %v", err)
	}

	pass, skip, fail := outcomeOf{}, outcomeOf{skipped: true}, outcomeOf{failed: true}
	r.record(pass, "0a", "0b", "0c")
	r.record(fail, "0b")
	r.record(skip, "0b", "0c")
	r.record(pass, "0b", "0c")
	if err := r.write(path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Client   string               `json:"client"`
		Outcomes []conformanceOutcome `json:"outcomes"`
	}
	if err := json.Unmarshal(data, &got); err != nil || got.Client == "" {
		t.Fatalf("%s: %v", data, err)
	}
	want := []conformanceOutcome{{"0a", "pass", ""}, {"0b", "fail", "TestX failed"}, {"0c", "skip", "TestX was skipped"}}
	if len(got.Outcomes) != len(want)+len(pending) || !slices.Equal(got.Outcomes[:3], want) {
		t.Fatalf("%s", data)
	}
	for _, o := range got.Outcomes[3:] {
		if o.Status != "skip" || o.Detail != pending[o.ID] || o.Detail == "" {
			t.Errorf("%+v", o)
		}
	}
}

func TestAScenarioTakesItsTestsOutcome(t *testing.T) {
	const passed, skipped = "test.passed", "test.skipped"
	defer func() {
		conformance.mu.Lock()
		defer conformance.mu.Unlock()
		if got := conformance.outcomes[passed].Status; got != "pass" {
			t.Errorf("a passing test is %q", got)
		}
		if got := conformance.outcomes[skipped].Status; got != "skip" {
			t.Errorf("a skipped test is %q", got)
		}
		// The verdict refuses ids that the catalogue does not have.
		delete(conformance.outcomes, passed)
		delete(conformance.outcomes, skipped)
	}()
	ids := []string{passed, skipped}
	t.Run("passes", func(t *testing.T) { scenario(t, ids[:1]...) })
	t.Run("is skipped", func(t *testing.T) {
		scenario(t, ids[1:]...)
		t.Skip("on purpose")
	})
}

// The catalogue is outside the module, so a copy of the module alone skips this.
func TestEveryScenarioIsCoveredOrPending(t *testing.T) {
	catalogue, err := os.ReadFile("../../crates/testing/felix-conformance/scenarios.toml")
	if os.IsNotExist(err) {
		t.Skip("no catalogue here")
	}
	if err != nil {
		t.Fatal(err)
	}
	tagged := scenarioTags(t)
	known := map[string]bool{}
	for _, m := range regexp.MustCompile(`(?m)^id = "(.+)"$`).FindAllStringSubmatch(strings.ReplaceAll(string(catalogue), "\r\n", "\n"), -1) {
		id := m[1]
		known[id] = true
		_, waits := pending[id]
		if tests := tagged[id]; len(tests) > 0 && waits {
			t.Errorf("%s is pending, but %v cover it", id, tests)
		} else if len(tests) == 0 && !waits {
			t.Errorf("no test covers %s, and it is not in pending", id)
		}
	}
	if len(known) == 0 {
		t.Fatal("found no scenario in the catalogue")
	}
	for id := range pending {
		if !known[id] {
			t.Errorf("pending has %s, which is not in the catalogue", id)
		}
	}
	for id, tests := range tagged {
		if !known[id] {
			t.Errorf("%v cover %s, which is not in the catalogue", tests, id)
		}
	}
}

// scenarioTags reads the scenario calls from the source, because this must also
// see the tests that a build tag leaves out.
func scenarioTags(t *testing.T) map[string][]string {
	t.Helper()
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	tags := map[string][]string{}
	for _, name := range files {
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			test, ok := decl.(*ast.FuncDecl)
			if !ok || !strings.HasPrefix(test.Name.Name, "Test") {
				continue
			}
			ast.Inspect(test, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				if f, ok := call.Fun.(*ast.Ident); !ok || f.Name != "scenario" && f.Name != "linkScenario" {
					return true
				}
				for _, arg := range call.Args[1:] {
					if id, ok := arg.(*ast.BasicLit); ok && id.Kind == token.STRING {
						text, err := strconv.Unquote(id.Value)
						if err != nil {
							t.Fatal(err)
						}
						tags[text] = append(tags[text], test.Name.Name)
					}
				}
				return true
			})
		}
	}
	return tags
}
