// Package libfelix links the C library into the program.
//
// Each supported platform has a module in github.com/GetFelix/felix-go-native
// that holds the library, and only the one for the platform of the build is
// downloaded. With the tag felixexternal the program links the libfelix that
// CGO_LDFLAGS points at instead, and with felixfake, for the tests of this
// module, a stand-in.
package libfelix
