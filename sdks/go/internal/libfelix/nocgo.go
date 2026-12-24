//go:build !cgo

package libfelix

// Without cgo the build would stop at names it cannot find. Say why instead.
const _ int = "the Felix client needs cgo: set CGO_ENABLED=1 and install a C compiler for the platform you build for"
