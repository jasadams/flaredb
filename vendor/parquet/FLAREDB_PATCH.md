# FlareDB pinned Parquet patch

Upstream: Apache arrow-rs parquet 59.3.0, copied from the published crate.
The Apache license and notice remain included.

FLA-147 changes codec decompression in `src/compression.rs`: when a
caller provides a declared output size, codecs must reject excess output
without growing the output vector past that size. Valid inputs retain their
codec behavior; calls without an output size retain upstream behavior.
`src/lib.rs` exposes only the codec module for direct allocation regression
tests, avoiding the broader experimental feature and its optional dependencies.
This bounds output buffers, not every codec-internal workspace or process RSS.

Regression tests cover oversized compressed output, short declarations,
correct sizes, output prefixes, and codecs without declared sizes.

Configured encryption also requires inspection of decrypted metadata and page
headers before their allocating decoders run. Narrow metadata callback methods
expose plaintext structures for preflight while keeping keys and AAD inside
Parquet. Page-index callbacks run during the actual decode, preserving one key
retrieval per index. A typed page context lets the admitted reader reuse the same
configured decryption state for inspection and execution.

Encrypted module readers validate their length prefix and nonce/tag extent before
allocation. Streaming decryption retains the original prefix; signed plaintext
footers validate their minimum extent before slicing the authentication tag.
Crypto callback and codec-internal allocations still require the worker's observed
headroom; these changes do not establish a universal allocator or RSS bound.
