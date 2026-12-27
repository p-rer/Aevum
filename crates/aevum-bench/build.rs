use std::{env, process::Command};

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    output.status.success().then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=../../.git/HEAD");
    println!("cargo:rerun-if-changed=../../.git/index");

    let git = |args: &[&str]| command_output("git", args);
    let commit = git(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".to_owned());
    let dirty = git(&["status", "--porcelain", "--untracked-files=no"])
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
