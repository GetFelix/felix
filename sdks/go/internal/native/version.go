package native

// #include "bridge.h"
import "C"

import (
	"fmt"

	_ "github.com/GetFelix/felix/sdks/go/internal/libfelix"
)

// Version is the release of this module, and of the libfelix that belongs to it.
const Version = "0.9.0-preview.0"

// checkVersion refuses a libfelix of another release, before any other call is
// made to it: that library can read an argument in another way. A build that
// selects one of the felix-go-native modules at another version gets here, and
// so does a felixexternal one that finds an older library.
func checkVersion() *Failure {
	linked := C.GoString(C.felix_version())
	if linked == Version {
		return nil
	}
	return &Failure{Status: C.FELIX_STATUS_ERROR, Message: fmt.Sprintf(
		"github.com/GetFelix/felix/sdks/go is %s and the libfelix it runs with is %s: use the same version of both", Version, linked)}
}
