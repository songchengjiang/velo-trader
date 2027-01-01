// SPDX-License-Identifier: LGPL-3.0-or-later
use std::env;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");

    let msvc = env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc");
    let target_features = env::var("CARGO_CFG_TARGET_FEATURE").unwrap_or_default();
    let static_crt = target_features
        .split(',')
        .any(|feature| feature == "crt-static");

    if cfg!(feature = "ts") && msvc && !static_crt {
        // The prebuilt V8 archive requests the static CRT by default.
        println!("cargo:rustc-link-arg=/NODEFAULTLIB:libcmt.lib");
    }
}
