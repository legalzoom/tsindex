fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rerun-if-changed=src/daemon/dock.m");
        cc::Build::new()
            .file("src/daemon/dock.m")
            .flag("-fobjc-arc")
            .compile("tsindex_dock");
        println!("cargo:rustc-link-lib=framework=AppKit");
        println!("cargo:rustc-link-lib=framework=Security");
    }
}
