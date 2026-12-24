//go:build cgo

package native

import (
	"math"
	"testing"
	"time"
)

func TestADeadlineIsRoundedUp(t *testing.T) {
	for d, ms := range map[time.Duration]int64{
		-time.Hour:                   0,
		0:                            0,
		1:                            1,
		time.Millisecond:             1,
		time.Millisecond + 1:         2,
		time.Duration(math.MaxInt64): math.MaxInt64/1_000_000 + 1,
		time.Duration(math.MinInt64): 0,
	} {
		if got := roundedUp(d); got != ms {
			t.Errorf("%d ns is %d ms, want %d", int64(d), got, ms)
		}
	}
}
