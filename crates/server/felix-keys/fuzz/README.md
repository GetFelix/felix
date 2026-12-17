# felix-keys fuzzing

libFuzzer targets for the two encodings felix-keys reads from disk.

| Target | Input | Asserts |
| --- | --- | --- |
| `wrapped_key` | a wrapped key | decoding never panics; a decoded key re-encodes to its bytes; no input opens under a key it was not wrapped to |
| `key_file` | a root key file | decoding never panics; a decoded file writes back to its bytes |

A random input almost never passes `key_file`'s CRC, so it mostly explores
the header checks. The unit tests cover damaged files past the CRC.
