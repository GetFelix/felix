- C: the macOS `libfelix` in the release archives and in `Felix.Client` is built for
  macOS 11 on Apple silicon and 10.14 on Intel (#618). The C code in it was built for
  the macOS of the build machine, 15 or 26.
- C: the Linux `libfelix.a` in the release archives comes without debug sections
  and embedded bitcode, and is about 41 MB (#618). It had grown to about 119 MB with the
  build for older glibc (#4134), from 34 MB in v0.8.0.
