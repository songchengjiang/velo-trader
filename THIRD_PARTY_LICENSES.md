# Third-party licenses

Inventory for Velo 0.1.0. The tables cover normal and build dependencies from
the locked Cargo graph for x86_64-pc-windows-msvc, x86_64-unknown-linux-gnu
and aarch64-apple-darwin. Build tools are included for transparency. The
presence of a package here does not imply it is linked on every platform.
Each row identifies the upstream crate and version. Sources and individual
copyright notices are available from crates.io under the listed package version.

## 1. velo client

The client selects permissive alternatives throughout, including Apache-2.0
for self_cell v1.3.0. No GPL or LGPL option is used. This includes the Tokio,
Clap, Serde, Hyper, Rustls, AWS-LC, WebPKI Roots, OXC and Unicode dependencies.
The legacy slash separator denotes alternatives.

| Package | Version | License |
| --- | --- | --- |
| `adler2` | 2.0.1 | 0BSD OR MIT OR Apache-2.0 |
| `allocator-api2` | 0.2.21 | MIT OR Apache-2.0 |
| `anstream` | 1.0.0 | MIT OR Apache-2.0 |
| `anstyle` | 1.0.14 | MIT OR Apache-2.0 |
| `anstyle-parse` | 1.0.0 | MIT OR Apache-2.0 |
| `anstyle-query` | 1.1.5 | MIT OR Apache-2.0 |
| `anstyle-wincon` | 3.0.11 | MIT OR Apache-2.0 |
| `anyhow` | 1.0.105 | MIT OR Apache-2.0 |
| `arrayvec` | 0.7.9 | MIT OR Apache-2.0 |
| `atomic-waker` | 1.1.2 | Apache-2.0 OR MIT |
| `autocfg` | 1.5.1 | Apache-2.0 OR MIT |
| `aws-lc-rs` | 1.19.0 | ISC AND (Apache-2.0 OR ISC) |
| `aws-lc-sys` | 0.47.0 | ISC AND (Apache-2.0 OR ISC) AND Apache-2.0 AND MIT AND BSD-3-Clause AND (Apache-2.0 OR ISC OR MIT) AND (Apache-2.0 OR ISC OR MIT-0) |
| `base64` | 0.22.1 | MIT OR Apache-2.0 |
| `base64-simd` | 0.8.0 | MIT |
| `bitflags` | 2.13.2 | MIT OR Apache-2.0 |
| `block-buffer` | 0.10.4 | MIT OR Apache-2.0 |
| `bumpalo` | 3.19.0 | MIT OR Apache-2.0 |
| `bytes` | 1.12.2 | MIT |
| `castaway` | 0.2.4 | MIT |
| `cc` | 1.13.0 | MIT OR Apache-2.0 |
| `cfg-if` | 1.0.5 | MIT OR Apache-2.0 |
| `chrono` | 0.4.45 | MIT OR Apache-2.0 |
| `clap` | 4.6.7 | MIT OR Apache-2.0 |
| `clap_builder` | 4.6.7 | MIT OR Apache-2.0 |
| `clap_derive` | 4.6.7 | MIT OR Apache-2.0 |
| `clap_lex` | 1.1.1 | MIT OR Apache-2.0 |
| `cmake` | 0.1.58 | MIT OR Apache-2.0 |
| `cobs` | 0.3.0 | MIT OR Apache-2.0 |
| `colorchoice` | 1.0.4 | MIT OR Apache-2.0 |
| `compact_str` | 0.10.0 | MIT |
| `compact_str` | 0.9.1 | MIT |
| `core-foundation-sys` | 0.8.7 | MIT OR Apache-2.0 |
| `cow-utils` | 0.1.3 | MIT |
| `cpufeatures` | 0.2.17 | MIT OR Apache-2.0 |
| `crc32fast` | 1.5.6 | MIT OR Apache-2.0 |
| `crossbeam-utils` | 0.8.23 | MIT OR Apache-2.0 |
| `crypto-common` | 0.1.7 | MIT OR Apache-2.0 |
| `dashmap` | 6.2.1 | MIT |
| `digest` | 0.10.7 | MIT OR Apache-2.0 |
| `dragonbox_ecma` | 0.0.5 | Apache-2.0 WITH LLVM-exception OR BSL-1.0 |
| `dunce` | 1.0.5 | CC0-1.0 OR MIT-0 OR Apache-2.0 |
| `either` | 1.19.0 | MIT OR Apache-2.0 |
| `equivalent` | 1.0.3 | Apache-2.0 OR MIT |
| `errno` | 0.3.15 | MIT OR Apache-2.0 |
| `escape-simd` | 0.1.1 | MIT AND Apache-2.0 |
| `fastrand` | 2.5.0 | Apache-2.0 OR MIT |
| `find-msvc-tools` | 0.1.17 | MIT OR Apache-2.0 |
| `flate2` | 1.1.11 | MIT OR Apache-2.0 |
| `float-cmp` | 0.10.0 | MIT |
| `foldhash` | 0.2.0 | Zlib |
| `fs_extra` | 1.3.0 | MIT |
| `futures-channel` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-core` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-task` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-util` | 0.3.34 | MIT OR Apache-2.0 |
| `generic-array` | 0.14.7 | MIT |
| `getrandom` | 0.4.3 | MIT OR Apache-2.0 |
| `halfbrown` | 0.4.0 | Apache-2.0/MIT |
| `hashbrown` | 0.14.5 | MIT OR Apache-2.0 |
| `hashbrown` | 0.16.1 | MIT OR Apache-2.0 |
| `hashbrown` | 0.17.2 | MIT OR Apache-2.0 |
| `heck` | 0.5.0 | MIT OR Apache-2.0 |
| `http` | 1.6.0 | MIT OR Apache-2.0 |
| `http-body` | 1.1.0 | MIT |
| `http-body-util` | 0.1.5 | MIT |
| `httparse` | 1.10.1 | MIT OR Apache-2.0 |
| `hyper` | 1.13.0 | MIT |
| `hyper-rustls` | 0.27.10 | Apache-2.0 OR ISC OR MIT |
| `hyper-util` | 0.1.21 | MIT |
| `iana-time-zone` | 0.1.65 | MIT OR Apache-2.0 |
| `indexmap` | 2.14.2 | Apache-2.0 OR MIT |
| `is_terminal_polyfill` | 1.70.2 | MIT OR Apache-2.0 |
| `itertools` | 0.14.0 | MIT OR Apache-2.0 |
| `itoa` | 1.0.19 | MIT OR Apache-2.0 |
| `jobserver` | 0.1.35 | MIT OR Apache-2.0 |
| `json-escape-simd` | 3.1.3 | MIT |
| `json-strip-comments` | 3.1.3 | Apache-2.0 |
| `libc` | 0.2.191 | MIT OR Apache-2.0 |
| `linux-raw-sys` | 0.12.1 | Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT |
| `lock_api` | 0.4.14 | MIT OR Apache-2.0 |
| `memchr` | 2.8.3 | Unlicense OR MIT |
| `miniz_oxide` | 0.9.1 | MIT OR Zlib OR Apache-2.0 |
| `mio` | 1.2.4 | MIT |
| `nodejs-built-in-modules` | 1.0.0 | MIT |
| `nonmax` | 0.5.5 | MIT OR Apache-2.0 |
| `num-bigint` | 0.4.8 | MIT OR Apache-2.0 |
| `num-integer` | 0.1.47 | MIT OR Apache-2.0 |
| `num-traits` | 0.2.19 | MIT OR Apache-2.0 |
| `once_cell` | 1.21.4 | MIT OR Apache-2.0 |
| `once_cell_polyfill` | 1.70.2 | MIT OR Apache-2.0 |
| `outref` | 0.5.2 | MIT |
| `owo-colors` | 4.4.2 | MIT |
| `oxc` | 0.101.0 | MIT |
| `oxc-browserslist` | 2.3.1 | MIT |
| `oxc-miette` | 2.7.1 | Apache-2.0 |
| `oxc-miette-derive` | 2.7.1 | Apache-2.0 |
| `oxc_allocator` | 0.101.0 | MIT |
| `oxc_ast` | 0.101.0 | MIT |
| `oxc_ast_macros` | 0.101.0 | MIT |
| `oxc_ast_visit` | 0.101.0 | MIT |
| `oxc_codegen` | 0.101.0 | MIT |
| `oxc_compat` | 0.101.0 | MIT |
| `oxc_data_structures` | 0.101.0 | MIT |
| `oxc_diagnostics` | 0.101.0 | MIT |
| `oxc_ecmascript` | 0.101.0 | MIT |
| `oxc_estree` | 0.101.0 | MIT |
| `oxc_index` | 4.1.0 | MIT |
| `oxc_parser` | 0.101.0 | MIT |
| `oxc_regular_expression` | 0.101.0 | MIT |
| `oxc_resolver` | 11.25.1 | MIT |
| `oxc_semantic` | 0.101.0 | MIT |
| `oxc_sourcemap` | 6.1.1 | MIT |
| `oxc_span` | 0.101.0 | MIT |
| `oxc_syntax` | 0.101.0 | MIT |
| `oxc_transformer` | 0.101.0 | MIT |
| `oxc_transformer_plugins` | 0.101.0 | MIT |
| `oxc_traverse` | 0.101.0 | MIT |
| `parking_lot_core` | 0.9.12 | MIT OR Apache-2.0 |
| `percent-encoding` | 2.3.2 | MIT OR Apache-2.0 |
| `phf` | 0.13.1 | MIT |
| `phf_generator` | 0.13.1 | MIT |
| `phf_macros` | 0.13.1 | MIT |
| `phf_shared` | 0.13.1 | MIT |
| `pin-project-lite` | 0.2.19 | Apache-2.0 OR MIT |
| `postcard` | 1.2.0 | MIT OR Apache-2.0 |
| `proc-macro2` | 1.0.107 | MIT OR Apache-2.0 |
| `quote` | 1.0.47 | MIT OR Apache-2.0 |
| `ropey` | 1.6.1 | MIT |
| `rust_decimal` | 1.43.0 | MIT |
| `rustc-hash` | 2.1.4 | Apache-2.0 OR MIT |
| `rustix` | 1.1.6 | Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT |
| `rustls` | 0.23.48 | Apache-2.0 OR ISC OR MIT |
| `rustls-pki-types` | 1.16.0 | MIT OR Apache-2.0 |
| `rustls-webpki` | 0.103.17 | ISC |
| `rustversion` | 1.0.23 | MIT OR Apache-2.0 |
| `ryu` | 1.0.23 | Apache-2.0 OR BSL-1.0 |
| `same-file` | 1.0.6 | Unlicense/MIT |
| `scopeguard` | 1.2.0 | MIT OR Apache-2.0 |
| `self_cell` | 1.3.0 | Apache-2.0 OR GPL-2.0-only (Apache-2.0 selected) |
| `seq-macro` | 0.3.6 | MIT OR Apache-2.0 |
| `serde` | 1.0.229 | MIT OR Apache-2.0 |
| `serde_core` | 1.0.229 | MIT OR Apache-2.0 |
| `serde_derive` | 1.0.229 | MIT OR Apache-2.0 |
| `serde_json` | 1.0.154 | MIT OR Apache-2.0 |
| `sha1` | 0.10.7 | MIT OR Apache-2.0 |
| `sha2` | 0.10.9 | MIT OR Apache-2.0 |
| `shlex` | 2.0.1 | MIT OR Apache-2.0 |
| `signal-hook-registry` | 1.4.8 | MIT OR Apache-2.0 |
| `simd-adler32` | 0.3.10 | MIT |
| `simd-json` | 0.19.0 | Apache-2.0 OR MIT |
| `simdutf8` | 0.1.5 | MIT OR Apache-2.0 |
| `siphasher` | 1.0.4 | MIT OR Apache-2.0 |
| `smallvec` | 1.16.6 | MIT OR Apache-2.0 |
| `smawk` | 0.3.3 | MIT |
| `socket2` | 0.6.5 | MIT OR Apache-2.0 |
| `static_assertions` | 1.1.0 | MIT OR Apache-2.0 |
| `str_indices` | 0.4.4 | MIT OR Apache-2.0 |
| `strsim` | 0.11.1 | MIT |
| `subtle` | 2.6.1 | BSD-3-Clause |
| `syn` | 2.0.119 | MIT OR Apache-2.0 |
| `syn` | 3.0.10 | MIT OR Apache-2.0 |
| `tempfile` | 3.27.0 | MIT OR Apache-2.0 |
| `textwrap` | 0.16.2 | MIT |
| `thiserror` | 2.0.21 | MIT OR Apache-2.0 |
| `thiserror-impl` | 2.0.21 | MIT OR Apache-2.0 |
| `tokio` | 1.54.1 | MIT |
| `tokio-macros` | 2.7.2 | MIT |
| `tokio-rustls` | 0.26.6 | MIT OR Apache-2.0 |
| `tower-service` | 0.3.3 | MIT |
| `tracing` | 0.1.44 | MIT |
| `tracing-attributes` | 0.1.31 | MIT |
| `tracing-core` | 0.1.36 | MIT |
| `try-lock` | 0.2.5 | MIT |
| `typenum` | 1.20.1 | MIT OR Apache-2.0 |
| `unicode-id-start` | 1.5.0 | (MIT OR Apache-2.0) AND Unicode-3.0 |
| `unicode-ident` | 1.0.27 | (MIT OR Apache-2.0) AND Unicode-3.0 |
| `unicode-linebreak` | 0.1.5 | Apache-2.0 |
| `unicode-segmentation` | 1.13.3 | MIT OR Apache-2.0 |
| `unicode-width` | 0.2.3 | MIT OR Apache-2.0 |
| `untrusted` | 0.9.0 | ISC |
| `utf8parse` | 0.2.2 | Apache-2.0 OR MIT |
| `value-trait` | 0.12.3 | Apache-2.0/MIT |
| `version_check` | 0.9.5 | MIT/Apache-2.0 |
| `vsimd` | 0.8.0 | MIT |
| `want` | 0.3.2 | MIT |
| `webpki-roots` | 1.0.12 | CDLA-Permissive-2.0 |
| `winapi-util` | 0.1.11 | Unlicense OR MIT |
| `windows` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-collections` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-core` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-future` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-implement` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-interface` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-link` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-link` | 0.2.1 | MIT OR Apache-2.0 |
| `windows-numerics` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-reference` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-result` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-strings` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-sys` | 0.61.2 | MIT OR Apache-2.0 |
| `windows-threading` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-time` | 0.101.0 | MIT OR Apache-2.0 |
| `zeroize` | 1.9.2 | Apache-2.0 OR MIT |
| `zmij` | 1.0.23 | MIT |

## 2. Additional velot engine and runtime components

Shared package versions appear in the first table. The NautilusTrader crates
are copyright Nautech Systems Pty Ltd and licensed under LGPL-3.0-only. See
[the included LGPL and GPL texts](LICENSE-LGPL-3.0). The MIT-licensed Rust
bindings for V8 are distinct from the native V8 engine, copyright the V8
project authors (BSD-3-Clause). Deno Core embeds V8. Apache Arrow and Parquet
provide columnar data support.

cooked-waker v5.0.0 is used unmodified under MPL-2.0. Its corresponding
[source](https://crates.io/crates/cooked-waker/5.0.0) is available under
[Mozilla Public License 2.0](https://www.mozilla.org/MPL/2.0/).
implied-vol v2.1.0 declares its MIT terms in LICENSE, copyright (c) 2025-2026
Hikaru Nakashima.

| Package | Version | License |
| --- | --- | --- |
| `ahash` | 0.8.15 | MIT OR Apache-2.0 |
| `aho-corasick` | 1.1.5 | Unlicense OR MIT |
| `arc-swap` | 1.9.5 | MIT OR Apache-2.0 |
| `arraydeque` | 0.5.1 | MIT/Apache-2.0 |
| `arrow-array` | 60.2.0 | Apache-2.0 AND MIT |
| `arrow-buffer` | 60.2.0 | Apache-2.0 |
| `arrow-cmp` | 60.2.0 | Apache-2.0 |
| `arrow-data` | 60.2.0 | Apache-2.0 |
| `arrow-ipc` | 60.2.0 | Apache-2.0 |
| `arrow-schema` | 60.2.0 | Apache-2.0 |
| `arrow-select` | 60.2.0 | Apache-2.0 |
| `async-trait` | 0.1.92 | MIT OR Apache-2.0 |
| `az` | 1.3.0 | MIT/Apache-2.0 |
| `base64` | 0.23.1 | MIT OR Apache-2.0 |
| `bincode` | 1.3.3 | MIT |
| `bindgen` | 0.72.1 | BSD-3-Clause |
| `bit-set` | 0.8.0 | Apache-2.0 OR MIT |
| `bit-vec` | 0.8.0 | Apache-2.0 OR MIT |
| `bitvec` | 1.1.1 | MIT |
| `blake3` | 1.8.9 | CC0-1.0 OR Apache-2.0 OR Apache-2.0 WITH LLVM-exception |
| `bon` | 3.9.3 | MIT OR Apache-2.0 |
| `bon-macros` | 3.9.3 | MIT OR Apache-2.0 |
| `boxed_error` | 0.2.3 | MIT |
| `bytecount` | 0.6.9 | Apache-2.0/MIT |
| `byteorder` | 1.5.1 | Unlicense OR MIT |
| `calendrical_calculations` | 0.2.4 | Apache-2.0 |
| `capacity_builder` | 0.5.0 | MIT |
| `capacity_builder_macros` | 0.3.0 | MIT |
| `cexpr` | 0.6.0 | Apache-2.0/MIT |
| `chacha20` | 0.10.2 | MIT OR Apache-2.0 |
| `clang-sys` | 1.9.1 | Apache-2.0 |
| `constant_time_eq` | 0.6.2 | CC0-1.0 OR MIT-0 OR Apache-2.0 |
| `cooked-waker` | 5.0.0 | MPL-2.0 |
| `core_maths` | 0.1.1 | MIT |
| `cpufeatures` | 0.3.1 | MIT OR Apache-2.0 |
| `darling` | 0.20.11 | MIT |
| `darling` | 0.23.0 | MIT |
| `darling_core` | 0.20.11 | MIT |
| `darling_core` | 0.23.0 | MIT |
| `darling_macro` | 0.20.11 | MIT |
| `darling_macro` | 0.23.0 | MIT |
| `data-encoding` | 2.11.1 | MIT |
| `debugid` | 0.8.0 | Apache-2.0 |
| `deno_core` | 0.371.0 | MIT |
| `deno_core_icudata` | 0.74.0 | MIT |
| `deno_error` | 0.7.3 | MIT |
| `deno_error_macro` | 0.7.3 | MIT |
| `deno_ops` | 0.247.0 | MIT |
| `deno_path_util` | 0.6.4 | MIT |
| `deno_unsync` | 0.4.4 | MIT |
| `derive_builder` | 0.20.2 | MIT OR Apache-2.0 |
| `derive_builder_core` | 0.20.2 | MIT OR Apache-2.0 |
| `derive_builder_macro` | 0.20.2 | MIT OR Apache-2.0 |
| `diplomat` | 0.14.0 | MIT OR Apache-2.0 |
| `diplomat-runtime` | 0.14.0 | MIT OR Apache-2.0 |
| `diplomat_core` | 0.14.0 | MIT OR Apache-2.0 |
| `displaydoc` | 0.2.7 | MIT OR Apache-2.0 |
| `enum_dispatch` | 0.3.13 | MIT OR Apache-2.0 |
| `flatbuffers` | 25.12.19 | Apache-2.0 |
| `fnv` | 1.0.7 | Apache-2.0 / MIT |
| `form_urlencoded` | 1.2.3 | MIT OR Apache-2.0 |
| `fslock` | 0.2.1 | MIT |
| `funty` | 2.0.0 | MIT |
| `futures` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-executor` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-io` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-macro` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-sink` | 0.3.34 | MIT OR Apache-2.0 |
| `glob` | 0.3.4 | MIT OR Apache-2.0 |
| `gzip-header` | 1.1.0 | MIT/Apache-2.0 |
| `half` | 2.7.1 | MIT OR Apache-2.0 |
| `home` | 0.5.12 | MIT OR Apache-2.0 |
| `icu_calendar` | 2.1.1 | Unicode-3.0 |
| `icu_calendar_data` | 2.1.1 | Unicode-3.0 |
| `icu_collections` | 2.1.1 | Unicode-3.0 |
| `icu_locale` | 2.1.1 | Unicode-3.0 |
| `icu_locale_core` | 2.4.0 | Unicode-3.0 |
| `icu_locale_data` | 2.1.2 | Unicode-3.0 |
| `icu_normalizer` | 2.1.1 | Unicode-3.0 |
| `icu_normalizer_data` | 2.1.1 | Unicode-3.0 |
| `icu_properties` | 2.1.2 | Unicode-3.0 |
| `icu_properties_data` | 2.1.2 | Unicode-3.0 |
| `icu_provider` | 2.4.0 | Unicode-3.0 |
| `ident_case` | 1.0.1 | MIT/Apache-2.0 |
| `idna` | 1.1.0 | MIT OR Apache-2.0 |
| `idna_adapter` | 1.2.1 | Apache-2.0 OR MIT |
| `if_chain` | 1.0.3 | MIT/Apache-2.0 |
| `implied-vol` | 2.1.0 | MIT (LICENSE) |
| `itertools` | 0.13.0 | MIT OR Apache-2.0 |
| `ixdtf` | 0.6.7 | Unicode-3.0 |
| `jiff` | 0.2.46 | Unlicense OR MIT |
| `jiff-core` | 0.1.8 | Unlicense OR MIT |
| `jiff-tzdb` | 0.1.10 | Unlicense OR MIT |
| `lazy_static` | 1.5.1 | MIT OR Apache-2.0 |
| `libloading` | 0.8.9 | ISC |
| `libm` | 0.2.16 | MIT |
| `litemap` | 0.8.3 | Unicode-3.0 |
| `lock_api` | 0.5.0 | MIT OR Apache-2.0 |
| `log` | 0.4.35 | MIT OR Apache-2.0 |
| `minimal-lexical` | 0.2.1 | MIT/Apache-2.0 |
| `miniz_oxide` | 0.8.9 | MIT OR Zlib OR Apache-2.0 |
| `nautilus-analysis` | 0.69.0 | LGPL-3.0-only |
| `nautilus-backtest` | 0.69.0 | LGPL-3.0-only |
| `nautilus-common` | 0.69.0 | LGPL-3.0-only |
| `nautilus-core` | 0.69.0 | LGPL-3.0-only |
| `nautilus-data` | 0.69.0 | LGPL-3.0-only |
| `nautilus-execution` | 0.69.0 | LGPL-3.0-only |
| `nautilus-indicators` | 0.69.0 | LGPL-3.0-only |
| `nautilus-macros` | 0.69.0 | LGPL-3.0-only |
| `nautilus-model` | 0.69.0 | LGPL-3.0-only |
| `nautilus-portfolio` | 0.69.0 | LGPL-3.0-only |
| `nautilus-risk` | 0.69.0 | LGPL-3.0-only |
| `nautilus-system` | 0.69.0 | LGPL-3.0-only |
| `nautilus-trading` | 0.69.0 | LGPL-3.0-only |
| `nom` | 7.1.3 | MIT |
| `ntapi` | 0.4.3 | Apache-2.0 OR MIT |
| `num-bigint` | 0.5.1 | MIT OR Apache-2.0 |
| `num-complex` | 0.4.6 | MIT OR Apache-2.0 |
| `objc2-core-foundation` | 0.3.2 | Zlib OR Apache-2.0 OR MIT |
| `objc2-io-kit` | 0.3.2 | Zlib OR Apache-2.0 OR MIT |
| `papergrid` | 0.18.0 | MIT |
| `parking_lot` | 0.12.5 | MIT OR Apache-2.0 |
| `parking_lot` | 0.13.0 | MIT OR Apache-2.0 |
| `parking_lot_core` | 0.10.0 | MIT OR Apache-2.0 |
| `parquet` | 60.2.0 | Apache-2.0 |
| `paste` | 1.0.15 | MIT OR Apache-2.0 |
| `pin-project` | 1.2.0 | Apache-2.0 OR MIT |
| `pin-project-internal` | 1.2.0 | Apache-2.0 OR MIT |
| `pkg-config` | 0.3.34 | MIT OR Apache-2.0 |
| `potential_utf` | 0.1.6 | Unicode-3.0 |
| `prettyplease` | 0.2.37 | MIT OR Apache-2.0 |
| `radium` | 0.7.0 | MIT |
| `rand` | 0.10.4 | MIT OR Apache-2.0 |
| `rand` | 0.8.8 | MIT OR Apache-2.0 |
| `rand_core` | 0.10.1 | MIT OR Apache-2.0 |
| `rand_core` | 0.6.4 | MIT OR Apache-2.0 |
| `regex` | 1.13.2 | MIT OR Apache-2.0 |
| `regex-automata` | 0.4.19 | MIT OR Apache-2.0 |
| `regex-syntax` | 0.8.12 | MIT OR Apache-2.0 |
| `resb` | 0.1.2 | Unicode-3.0 |
| `rmp` | 0.8.15 | MIT |
| `rmp-serde` | 1.3.1 | MIT |
| `ruint` | 1.21.1 | MIT |
| `ruint-macro` | 1.2.1 | MIT |
| `rust_decimal_macros` | 1.40.0 | MIT |
| `rustc_version` | 0.4.1 | MIT OR Apache-2.0 |
| `semver` | 1.0.28 | MIT OR Apache-2.0 |
| `serde_spanned` | 1.1.3 | MIT OR Apache-2.0 |
| `serde_v8` | 0.280.0 | MIT |
| `shlex` | 1.3.0 | MIT OR Apache-2.0 |
| `slab` | 0.4.12 | MIT |
| `snap` | 1.1.1 | BSD-3-Clause |
| `sourcemap` | 9.3.2 | BSD-3-Clause |
| `stable_deref_trait` | 1.2.1 | MIT OR Apache-2.0 |
| `strck` | 1.0.0 | MIT |
| `stringcase` | 0.4.0 | MIT |
| `strum` | 0.27.2 | MIT |
| `strum` | 0.28.0 | MIT |
| `strum_macros` | 0.27.2 | MIT |
| `strum_macros` | 0.28.0 | MIT |
| `syn-match` | 0.3.1 | MIT |
| `synstructure` | 0.14.0 | MIT |
| `sys_traits` | 0.1.30 | MIT |
| `sys_traits_macros` | 0.1.0 | MIT |
| `sysinfo` | 0.40.5 | MIT |
| `tabled` | 0.22.0 | MIT |
| `tap` | 1.0.1 | MIT |
| `temporal_capi` | 0.1.2 | MIT OR Apache-2.0 |
| `temporal_rs` | 0.1.2 | MIT OR Apache-2.0 |
| `timezone_provider` | 0.1.2 | MIT OR Apache-2.0 |
| `tinystr` | 0.8.5 | Unicode-3.0 |
| `toml` | 1.2.3+spec-1.1.0 | MIT OR Apache-2.0 |
| `toml_datetime` | 1.1.3+spec-1.1.0 | MIT OR Apache-2.0 |
| `toml_parser` | 1.1.7+spec-1.1.0 | MIT OR Apache-2.0 |
| `twox-hash` | 2.1.2 | MIT |
| `url` | 2.5.9 | MIT OR Apache-2.0 |
| `ustr` | 1.1.0 | BSD-2-Clause-Patent |
| `utf8_iter` | 1.1.0 | Apache-2.0 OR MIT |
| `utf_types` | 1.0.0 | Apache-2.0 OR MIT |
| `uuid` | 1.29.3 | Apache-2.0 OR MIT |
| `v8` | 142.2.0 | MIT |
| `value-bag` | 1.14.1 | Apache-2.0 OR MIT |
| `wasm_dep_analyzer` | 0.4.0 | MIT |
| `which` | 6.0.3 | MIT |
| `winapi` | 0.3.9 | MIT/Apache-2.0 |
| `windows` | 0.62.2 | MIT OR Apache-2.0 |
| `windows-collections` | 0.3.2 | MIT OR Apache-2.0 |
| `windows-core` | 0.62.2 | MIT OR Apache-2.0 |
| `windows-future` | 0.3.2 | MIT OR Apache-2.0 |
| `windows-implement` | 0.60.2 | MIT OR Apache-2.0 |
| `windows-interface` | 0.59.3 | MIT OR Apache-2.0 |
| `windows-numerics` | 0.3.1 | MIT OR Apache-2.0 |
| `windows-result` | 0.4.1 | MIT OR Apache-2.0 |
| `windows-strings` | 0.5.1 | MIT OR Apache-2.0 |
| `windows-threading` | 0.2.1 | MIT OR Apache-2.0 |
| `winnow` | 1.0.5 | MIT |
| `winsafe` | 0.0.19 | MIT |
| `writeable` | 0.6.4 | Unicode-3.0 |
| `wyz` | 0.5.1 | MIT |
| `yoke` | 0.8.4 | Unicode-3.0 |
| `yoke-derive` | 0.8.4 | Unicode-3.0 |
| `zerocopy` | 0.8.66 | BSD-2-Clause OR Apache-2.0 OR MIT |
| `zerocopy-derive` | 0.8.66 | BSD-2-Clause OR Apache-2.0 OR MIT |
| `zerofrom` | 0.1.8 | Unicode-3.0 |
| `zerofrom-derive` | 0.1.8 | Unicode-3.0 |
| `zeroize_derive` | 1.5.0 | Apache-2.0 OR MIT |
| `zerotrie` | 0.2.5 | Unicode-3.0 |
| `zerovec` | 0.11.9 | Unicode-3.0 |
| `zerovec-derive` | 0.11.7 | Unicode-3.0 |
| `zoneinfo64` | 0.2.1 | Unicode-3.0 |
| `zstd` | 0.14.4 | BSD-3-Clause |
| `zstd-safe` | 8.3.0 | BSD-3-Clause |
| `zstd-sys` | 2.1.3+zstd.1.5.7 | BSD-3-Clause AND BSD-2-Clause |
