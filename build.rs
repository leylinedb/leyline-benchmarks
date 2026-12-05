//! Records the git commit and the locked SDK version so every report can say
//! exactly which benchmark build produced it.

use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn locked_version(lock: &str, package: &str) -> Option<String> {
    let needle = format!("name = \"{package}\"");
    let mut lines = lock.lines();
    while let Some(line) = lines.next() {
        if line.trim() == needle {
            let version = lines.next()?.trim();
            return version
                .strip_prefix("version = \"")
                .and_then(|v| v.strip_suffix('"'))
                .map(str::to_string);
        }
    }
    None
}

/// Tell Cargo when to run this script again. Once a script names any path,
/// Cargo reruns it only when a named path changes, so every input of the
/// recorded commit must be named: each tracked file (an edit makes the build
/// `-dirty`), and the git files a commit, checkout or fetch rewrites.
fn watch_inputs() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=Cargo.lock");
    if let Some(tracked) = git(&["ls-files"]) {
        for path in tracked.lines().filter(|l| !l.is_empty()) {
            println!("cargo:rerun-if-changed={path}");
        }
    }
    // `--git-path` resolves these for a worktree too, where `.git` is a file.
    let mut git_files = vec![
        "HEAD".to_string(),
        "index".to_string(),
        "packed-refs".to_string(),
    ];
    // On a branch HEAD only names the ref; a commit rewrites the ref's own file.
    if let Some(branch_ref) = git(&["symbolic-ref", "-q", "HEAD"]) {
        git_files.push(branch_ref);
    }
    for name in git_files {
        if let Some(path) = git(&["rev-parse", "--git-path", &name]) {
            println!("cargo:rerun-if-changed={path}");
        }
    }
}

fn main() {
    watch_inputs();

    let sha = git(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".to_string());
    // Tracked files only: untracked scratch output must not mark a build dirty.
    let dirty = git(&["status", "--porcelain", "--untracked-files=no"])
        .map(|s| !s.is_empty())
        .unwrap_or(false);
    let sha = if dirty { format!("{sha}-dirty") } else { sha };
    println!("cargo:rustc-env=LEYLINE_BENCH_GIT_SHA={sha}");

    let lock = std::fs::read_to_string("Cargo.lock").unwrap_or_default();
    let sdk = locked_version(&lock, "leylinedb").unwrap_or_else(|| "unknown".to_string());
    println!("cargo:rustc-env=LEYLINE_BENCH_SDK_VERSION={sdk}");
}
