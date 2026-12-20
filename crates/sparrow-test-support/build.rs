// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Resolves the baseline native text analyzer bundle at build time and exports its directory
//! as `SPARROW_TEXT_LEXICON_DIR`, so no test process runs the resolver. A refusal from the
//! resolver scripts fails the build with their message.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

fn main() {
    if let Err(message) = run() {
        eprintln!("sparrow-test-support build: {message}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let manifest = PathBuf::from(
        std::env::var_os("CARGO_MANIFEST_DIR").ok_or("CARGO_MANIFEST_DIR is not set by Cargo")?,
    );
    let checkout = manifest.join("../..");
    let canonical_script = checkout.join("tools/canonical-checkout.sh");
    let lexicon_script = checkout.join("tools/purrdf-lexicons.sh");
    for path in [
        canonical_script.as_path(),
        lexicon_script.as_path(),
        checkout.join("Cargo.lock").as_path(),
    ] {
        println!("cargo:rerun-if-changed={}", path.display());
    }

    let root = capture(&canonical_script, [checkout.as_path()])?;
    let root = PathBuf::from(root);
    let lexicons = capture(
        &lexicon_script,
        [root.as_path(), root.join("bin").as_path()],
    )?;
    let artifacts = Path::new(&lexicons).join("artifacts");
    println!(
        "cargo:rustc-env=SPARROW_TEXT_LEXICON_DIR={}",
        artifacts.display()
    );
    Ok(())
}

/// Runs a checkout script with Git's repository-location variables removed and returns its
/// trimmed standard output. A failure carries the script's standard error.
fn capture<'a>(script: &Path, args: impl IntoIterator<Item = &'a Path>) -> Result<String, String> {
    let output = Command::new(script)
        .args(args)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_COMMON_DIR")
        .stdin(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .map_err(|error| format!("cannot run {}: {error}", script.display()))?;
    if !output.status.success() {
        return Err(format!(
            "{} failed: {}",
            script.display(),
            String::from_utf8_lossy(&output.stderr).trim_end()
        ));
    }
    let text = String::from_utf8(output.stdout)
        .map_err(|error| format!("{} printed non-UTF-8 output: {error}", script.display()))?;
    Ok(text.trim_end_matches('\n').to_owned())
}
