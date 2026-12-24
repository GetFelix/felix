- C ABI: `felix_version` returns the library's version (#618). The Go client checks
  it when it connects, and refuses a library of another release.
