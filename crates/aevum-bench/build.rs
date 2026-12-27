use std::{env, process::Command};

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    output.status.success().then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src");
    println!("cargo:rerun-if-changed=Cargo.toml");
    println!("cargo:rerun-if-changed=../../Cargo.toml");
    println!("cargo:rerun-if-changed=../../crates/aevum-core/src");
    println!("cargo:rerun-if-changed=../../crates/aevum-runtime/src");
    println!("cargo:rerun-if-changed=../../crates/aevum-core/Cargo.toml");
    println!("cargo:rerun-if-changed=../../crates/aevum-runtime/Cargo.toml");

    let git = |args: &[&str]| command_output("git", args);
    if let Some(tracked_files) = git(&["ls-files", "-z"]) {
        for path in tracked_files.split('\\0').filter(|path| !path.is_empty()) {
            println!("cargo:rerun-if-changed=../../{path}");
        }
    }
    if let Some(head_path) = git(&["rev-parse", "--git-path", "HEAD"]) {
        println!("cargo:rerun-if-changed={head_path}");
    }
    if let Some(reference) = git(&["symbolic-ref", "-q", "HEAD"]) {
        if let Some(reference_path) = git(&["rev-parse", "--git-path", &reference]) {
            println!("cargo:rerun-if-changed={reference_path}");
        }
    }
    if let Some(packed_refs) = git(&["rev-parse", "--git-path", "packed-refs"]) {
        println!("cargo:rerun-if-changed={packed_refs}");
    }

    let commit = git(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".to_owned());
    let dirty = git(&["status", "--porcelain"])
        .map(|value| (!value.is_empty()).to_string())
        .unwrap_or_else(|| "unknown".to_owned());
    let rustc = env::var("RUSTC")
        .ok()
        .and_then(|program| command_output(&program, &["-Vv"]))
        .unwrap_or_else(|| "unknown".to_owned())
        .replace('\n', " | ");
    let target = env::var("TARGET").unwrap_or_else(|_| "unknown".to_owned());
    let profile = env::var("PROFILE").unwrap_or_else(|_| "unknown".to_owned());
    let flags = env::var("CARGO_ENCODED_RUSTFLAGS")
        .unwrap_or_default()
        .replace('\x1f', " ");

    println!("cargo:rustc-env=AEVUM_BENCH_COMMIT={commit}");
    println!("cargo:rustc-env=AEVUM_BENCH_DIRTY={dirty}");
    println!("cargo:rustc-env=AEVUM_BENCH_RUSTC={rustc}");
    println!("cargo:rustc-env=AEVUM_BENCH_TARGET={target}");
    println!("cargo:rustc-env=AEVUM_BENCH_PROFILE={profile}");
    println!("cargo:rustc-env=AEVUM_BENCH_FLAGS={flags}");
}
