- C ABI: `felix_version` returns the library's version (#618). The Go client checks
  it when it connects, and refuses a library of another release.
- Go client: `go get` brings `libfelix` for Linux, macOS and Windows, on x64 and
  arm64, from one module per platform in `felix-go-native` (#618). The tag
  `felixexternal` links your own build instead.
- C library archives: they include the licences of the third-party crates and of
  Rust's standard library that are in the libraries (#618).
