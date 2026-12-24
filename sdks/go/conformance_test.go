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

const (
	noTest = "no Go test yet"
	// These get their tests once the API they call has been reviewed.
	inReview = "no Go test yet: its API is in review"
)

// pending is every scenario of the catalogue that no test covers, and why. They
// are reported as skipped, so a required one here fails the verdict.
var pending = map[string]string{
	"reconnect.survives_broker_loss":                              noTest,
	"reconnect.discovers_brokers_from_one_seed":                   inReview,
	"reconnect.subscription_resumes_at_the_next_offset":           noTest,
	"redirect.follows_to_the_shard_owner":                         inReview,
	"redirect.carries_the_start_offset_through_every_hop":         inReview,
	"redirect.is_not_reported_as_a_failure":                       inReview,
	"retry.ambiguous_outcomes_are_not_silently_retried":           noTest,
	"retry.idempotent_producers_re_send_ambiguous_outcomes":       inReview,
	"retry.transport_failures_are_retried_against_another_broker": noTest,
	"retry.deadline_bounds_an_operation":                          noTest,
	"ack.none_does_not_wait_for_the_broker":                       noTest,
	"ack.at_least_once_may_duplicate_and_says_so":                 inReview,
	"ack.default_commits_durable":                                 noTest,
	"ack.duplicate_reports_the_original_offset":                   inReview,
	"ack.offset_negotiated":                                       noTest,
	"error.bad_offset_is_typed":                                   inReview,
	"error.shard_unavailable_is_retryable":                        noTest,
	"error.quorum_timeout_is_outcome_unknown":                     noTest,
	"client.concurrent_calls":                                     noTest,
	"client.stream_deleted_is_reported":                           noTest,
	"fault.publish_through_a_dropped_link":                        noTest,
	"fault.publish_through_a_reset_link":                          noTest,
	"fault.publish_through_a_stalled_link":                        noTest,
	"fault.subscription_through_a_dropped_link":                   noTest,
	"fault.subscription_through_a_reset_link":                     noTest,
	"fault.subscription_through_a_stalled_link":                   noTest,
	"fault.cache_through_a_reset_link":                            noTest,
	"queue.group_configure_sets_claims":                           noTest,
	"queue.group_nack_after_delays_redelivery":                    noTest,
	"queue.group_stream_forms_cover_every_shard":                  noTest,
	"watch.lag_is_reported_rather_than_silent":                    noTest,
	"watch.sharded_prefix_covers_every_shard":                     noTest,
	"sharded.reports_the_shard_count":                             inReview,
	"sharded.a_lost_shard_is_surfaced":                            noTest,
	"stream.offset_for_time_finds_the_first_record_at_or_after":   inReview,
	"stream.read_returns_committed_pages":                         inReview,
	"publish.records_land_on_their_keys_shards":                   inReview,
	"publish_if.lands_at_the_expected_offset":                     inReview,
	"publish_if.refused_with_the_tail":                            inReview,
	"head_trim.lands_at_the_expected_offset":                      inReview,
	"head_trim.refused_with_the_tail":                             inReview,
	"head_trim.negotiated":                                        inReview,
	"head_trim.requires_permission":                               inReview,
	"commit.another_stream_is_refused":                            noTest,
	"commit.exactly_one_event":                                    noTest,
	"commit.negotiated":                                           noTest,
	"explicit_shard.negotiated":                                   noTest,
	"explicit_shard.commit_lands_on_the_named_shard":              noTest,
	"explicit_shard.out_of_range_is_refused":                      noTest,
	"token.lazy":                                                  inReview,
	"token.single_flight":                                         inReview,
	"token.refused_retry_once":                                    inReview,
	"token.keep_valid_on_failure":                                 inReview,
	"token.expiry_refresh":                                        inReview,
	"token.failure_message":                                       inReview,
	"token.timeout_joins":                                         inReview,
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
	for _, m := range regexp.MustCompile(`(?m)^id = "(.+)"$`).FindAllStringSubmatch(string(catalogue), -1) {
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
				if f, ok := call.Fun.(*ast.Ident); !ok || f.Name != "scenario" {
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
