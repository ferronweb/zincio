fn main() {
    println!("cargo:rustc-check-cfg=cfg(musl_v1_2_3)");
    if check_musl_v1_2_3() {
        println!("cargo:rustc-cfg=musl_v1_2_3");
    }

    // The targets on io-uring 0.7 (see Cargo.toml), which has IORING_ENTER_NO_IOWAIT.
    println!("cargo:rustc-check-cfg=cfg(io_uring_no_iowait)");
    let target_arch = std::env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();
    if std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default() == "linux"
        && ["x86_64", "aarch64", "riscv64", "loongarch64", "powerpc64"]
            .contains(&target_arch.as_str())
    {
        println!("cargo:rustc-cfg=io_uring_no_iowait");
    }

    println!("cargo:rustc-check-cfg=cfg(syscall_pipe2)");
    println!("cargo:rustc-check-cfg=cfg(syscall_accept4)");
    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if [
        "linux",
        "android",
        "freebsd",
        "illumos",
        "solaris",
        "emscripten",
        "hurd",
        "redox",
        "netbsd",
        "cygwin",
    ]
    .contains(&target_os.as_str())
    {
        println!("cargo:rustc-cfg=syscall_pipe2");
    }
    if [
        "freebsd",
        "netbsd",
        "emscripten",
        "fuchsia",
        "solaris",
        "illumos",
        "linux",
    ]
    .contains(&target_os.as_str())
    {
        println!("cargo:rustc-cfg=syscall_accept4");
    }
}

fn check_musl_v1_2_3() -> bool {
    if std::env::var("CARGO_CFG_TARGET_ENV").unwrap_or_default() != "musl" {
        return false; // Not musl
    }

    // Check if a sample C program with statx would compile, if it does,
    // assume musl v1.2.3+ is installed.
    let out_dir = std::path::PathBuf::from(std::env::var("OUT_DIR").unwrap());
    let src_path = out_dir.join("probe_statx.c");
    let exe_path = out_dir.join("probe_statx");

    let code = r#"
        #define _GNU_SOURCE
        #include <fcntl.h>
        #include <sys/stat.h>

        int main(void) {
            struct statx stx;
            return statx(AT_FDCWD, ".", 0, STATX_BASIC_STATS, &stx);
        }
    "#;

    if std::fs::write(&src_path, code).is_err() {
        return false;
    }

    let mut cmd = cc::Build::new().get_compiler().to_command();
    cmd.arg(&src_path).arg("-o").arg(&exe_path);

    // Match static vs dynamic CRT linking configured for Rust (some targets have dynamic)
    let features = std::env::var("CARGO_CFG_TARGET_FEATURE").unwrap_or_default();
    if features.split(',').any(|f| f == "crt-static") {
        cmd.arg("-static");
    }

    cmd.status().is_ok_and(|s| s.success())
}
