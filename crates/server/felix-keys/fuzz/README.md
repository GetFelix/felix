# felix-keys fuzzing

libFuzzer targets for the encodings felix-keys reads from disk or the
metadata store.

| Target | Input | Asserts |
| --- | --- | --- |
| `wrapped_key` | a wrapped key | decoding never panics; a decoded key re-encodes to its bytes; no input opens under a key it was not wrapped to |
| `key_file` | a root key file or a root public key file | decoding never panics; a decoded file writes back to its bytes |
| `tenant_key` | a sealed tenant key | decoding never panics; a decoded key re-encodes to its bytes; nothing opens under a root key it was not sealed to |

A random input almost never passes either file's CRC, so it mostly explores
the header checks. The unit tests cover damaged files past the CRC.
