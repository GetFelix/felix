//go:build !cgo

package native

// It says what is missing, and stops the build before this package does.
import _ "github.com/GetFelix/felix/sdks/go/internal/libfelix"
