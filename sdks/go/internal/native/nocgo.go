//go:build !cgo

package native

// Without cgo the build would fail on names it cannot find. Say why instead.
const _ int = "the Felix client needs cgo: set CGO_ENABLED=1 and install a C compiler"
