//go:build felixfake

package native

// #include "fake.h"
import "C"

// FakeLive is how many objects the fake library has handed out or still uses.
func FakeLive() int { return int(C.felixfake_live()) }
