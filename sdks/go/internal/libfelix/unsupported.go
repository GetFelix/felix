//go:build cgo && !felixexternal && !felixfake && !((linux || darwin || windows) && (amd64 || arm64))

package libfelix

// The build stops here instead of at the names that the library would define.
const _ int = "there is no prebuilt libfelix for this platform: see https://docs.getfelix.dev/clients/go/#link-your-own-libfelix"
