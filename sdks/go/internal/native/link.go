//go:build !felixfake

package native

// The library's directory comes from CGO_LDFLAGS.

// #cgo LDFLAGS: -lfelix
import "C"
