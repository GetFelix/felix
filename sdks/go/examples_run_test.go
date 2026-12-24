//go:build felixfake

package felix_test

import (
	"bytes"
	"io"
	"log"
	"os"
	"testing"
)

func TestExamples(t *testing.T) {
	for _, tc := range []struct {
		name    string
		example func()
		want    string
	}{
		{"package", Example, "shard 0: hello\n"},
		{"PublishIf", ExampleStream_PublishIf, "a true 0\nb false 1\n"},
		{"Producer", ExampleProducer, "written at 0\nwritten at 1\n"},
		{"Positions", ExampleSubscription_Positions, "one\ntwo\n"},
		{"Group", ExampleGroup, "resize 42.png\n"},
		{"PutIfVersion", ExampleCache_PutIfVersion, "20 true\n30 false\n"},
		{"Commit", ExampleStream_Commit, "shipped\n"},
		{"Retry", ExampleError_Retry, "true " + "fatal\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logged bytes.Buffer
			log.SetOutput(&logged)
			defer log.SetOutput(os.Stderr)
			if got := printed(t, tc.example); got != tc.want || logged.Len() > 0 {
				t.Errorf("printed %q, want %q, and logged %q", got, tc.want, logged.String())
			}
		})
	}
}

func printed(t *testing.T, example func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	stdout := os.Stdout
	os.Stdout = w
	func() {
		defer func() { os.Stdout = stdout; w.Close() }()
		example()
	}()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(got)
}
