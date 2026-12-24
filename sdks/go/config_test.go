//go:build felixfake

package felix

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// Each field alone changes the option of its name, and no other.
// Each release has its own library, and a program can end up with another one.
func TestConnectRefusesALibraryOfAnotherRelease(t *testing.T) {
	noLeaks(t)
	defer native.FakeVersion(native.Version)
	native.FakeVersion("0.8.0")
	_, err := Connect(t.Context(), Config{Addrs: []string{"127.0.0.1:1"}, Tenant: "t", Token: "x"})
	if !errors.Is(err, ErrFailed) || !strings.Contains(err.Error(), native.Version) || !strings.Contains(err.Error(), " 0.8.0:") {
		t.Fatal(err)
	}
	if class := classOf(err); class != RetryFatal {
		t.Errorf("got %v", class)
	}
}

func TestEveryFieldOfAConfigReachesItsOption(t *testing.T) {
	noLeaks(t)
	given := func(cfg Config) map[string]string {
		c, err := Connect(t.Context(), cfg)
		if err != nil {
			t.Fatalf("%+v: %v", cfg, err)
		}
		c.Close()
		return native.FakeConnect()
	}
	base := func() Config { return Config{Addrs: []string{"fake"}, Tenant: "t", Token: "k"} }
	unset := given(base())
	left := map[string]string{}
	for option := range unset {
		left[option] = ""
	}
	delete(left, "size")

	renamed := map[string]string{
		"tenant":                "tenant_id",
		"queue_policy":          "client_sub_queue_policy",
		"client_queue_capacity": "client_sub_queue_capacity",
		"broker_queue_capacity": "broker_sub_queue_capacity",
	}
	var each func(of reflect.Type, path []int, prefix string)
	each = func(of reflect.Type, path []int, prefix string) {
		for i := range of.NumField() {
			field := of.Field(i)
			at := append(path[:len(path):len(path)], i)
			option := prefix + snake(field.Name)
			cfg := base()
			value := reflect.ValueOf(&cfg).Elem().FieldByIndex(at)
			var want string
			switch v := value.Addr().Interface().(type) {
			case *TokenProvider: // Has tests of its own.
				continue
			case *Tuning:
				each(field.Type, at, "")
				continue
			case *ReconnectConfig:
				each(field.Type, at, "reconnect_")
				continue
			case *[]string:
				*v, want = []string{"one:1", "two:2"}, "one:1,two:2"
			case *string:
				*v, want = "text", "text"
			case *bool:
				*v, want = true, "true"
			case *time.Duration:
				*v, want = 1500*time.Microsecond, "2"
				option += "_ms"
			case *uint32:
				*v, want = 1<<32-1, "4294967295"
			case *uint64:
				*v, want = 1<<40, "1099511627776"
			case *QueuePolicy:
				*v, want = QueueDropNew, "2"
			case *PublishSharding:
				*v, want = ShardingRoundRobin, "2"
			default:
				t.Fatalf("%s has a type this test does not know", field.Name)
			}
			if name, ok := renamed[option]; ok {
				option = name
			}
			got := given(cfg)
			if got[option] != want {
				t.Errorf("%s: %s is %q, want %q", field.Name, option, got[option], want)
			}
			for other, value := range got {
				if other != option && value != unset[other] {
					t.Errorf("%s: changed %s to %q too", field.Name, other, value)
				}
			}
			delete(left, option)
		}
	}
	each(reflect.TypeFor[Config](), nil, "")
	if len(left) > 0 {
		t.Errorf("no field of Config sets %v", left)
	}
}

// snake turns CAFile into ca_file.
func snake(name string) string {
	var out strings.Builder
	runes := []rune(name)
	for i, r := range runes {
		if i > 0 && unicode.IsUpper(r) &&
			(unicode.IsLower(runes[i-1]) || i+1 < len(runes) && unicode.IsLower(runes[i+1])) {
			out.WriteByte('_')
		}
		out.WriteRune(unicode.ToLower(r))
	}
	return out.String()
}
