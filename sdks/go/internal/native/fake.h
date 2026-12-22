//go:build felixfake

/* A stand-in for libfelix, for testing the cgo boundary without a broker.
   `go test -tags felixfake` links it instead. It keeps the ABI's promises
   (one callback per accepted call, on its own thread) and aborts when a caller
   breaks one: a freed handle used, a handle freed under a call, a double free. */
#ifndef FELIXGO_FAKE_H
#define FELIXGO_FAKE_H
int felixfake_live(void);
#endif
