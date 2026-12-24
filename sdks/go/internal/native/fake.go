//go:build felixfake

package native

// #include "fake.h"
import "C"

import (
	"fmt"
	"reflect"
	"unsafe"
)

func init() { FakeVersion(Version) }

// FakeVersion makes the library report another version.
func FakeVersion(version string) {
	text := C.CString(version)
	defer C.free(unsafe.Pointer(text))
	C.felixfake_set_version(text)
}

// FakeLive is how many objects the fake library has handed out or still uses.
func FakeLive() int { return int(C.felixfake_live()) }

// FakeConnect is what the library was last given to connect with, by the C name
// of the argument or option. The token callbacks are left out.
func FakeConnect() map[string]string {
	last := C.felixfake_last_connect()
	given := map[string]string{}
	options := reflect.ValueOf(last.options)
	for i := range options.NumField() {
		switch f := options.Field(i); f.Kind() {
		case reflect.Pointer, reflect.UnsafePointer:
		default:
			given[options.Type().Field(i).Name] = fmt.Sprint(f)
		}
	}
	for name, text := range map[string]*C.char{
		"addrs": &last.addrs[0], "tenant_id": &last.tenant_id[0], "token": &last.token[0],
		"server_name": &last.server_name[0], "ca_file": &last.ca_file[0],
		"client_cert_file": &last.client_cert_file[0], "client_key_file": &last.client_key_file[0],
	} {
		given[name] = C.GoString(text)
	}
	return given
}
