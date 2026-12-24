//go:build felixexternal && !felixfake

package libfelix

// #cgo LDFLAGS: -lfelix
import "C"
