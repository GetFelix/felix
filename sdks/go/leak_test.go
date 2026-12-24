package felix

import (
	"runtime"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// noLeaks fails the test if, once it and its deferred closes are done, the
// library still holds a handle, call, token or event, or more goroutines run
// than before. Call it first, so that its check runs last.
func noLeaks(t *testing.T) {
	t.Helper()
	before := runtime.NumGoroutine()
	t.Cleanup(func() {
		var held native.Counts
		var goroutines, fake int
		// A released call's thread can still be on its way out.
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			held, goroutines, fake = native.Live(), runtime.NumGoroutine(), libraryObjects()
			if held == (native.Counts{}) && goroutines <= before && fake == 0 {
				return
			}
		}
		var stacks strings.Builder
		_ = pprof.Lookup("goroutine").WriteTo(&stacks, 1)
		t.Errorf("leaked: held %+v, library objects %d, goroutines %d -> %d\n%s", held, fake, before, goroutines, stacks.String())
	})
}

func second[T any](_ T, err error) error { return err }

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
