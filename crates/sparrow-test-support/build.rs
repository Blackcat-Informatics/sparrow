// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Verifies the bundled PurRDF text lexicons against their BLAKE3 manifest and exports the
//! artifact directory as `SPARROW_TEXT_LEXICON_DIR`. The bundle is read from this crate, so the
//! build needs no sibling repository and no network access. A file whose digest differs from
//! the manifest fails the build and names the file.

use std::path::{Path, PathBuf};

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
    let lexicons = manifest.join("lexicons");
    let sums = lexicons.join("BLAKE3SUMS");
    println!("cargo:rerun-if-changed={}", sums.display());
    let text = std::fs::read_to_string(&sums).map_err(|error| {
        format!(
            "cannot read the lexicon manifest {}: {error}",
            sums.display()
        )
    })?;
    let mut listed = 0usize;
    for line in text.lines() {
        if line.starts_with('#') || line.trim().is_empty() {
            continue;
        }
        let (expected, name) = line
            .split_once("  ")
            .ok_or_else(|| format!("malformed line in the lexicon manifest: {line:?}"))?;
        verify(&lexicons, expected, name)?;
        listed += 1;
    }
    if listed == 0 {
        return Err(format!(
            "the lexicon manifest {} lists no files",
            sums.display()
        ));
    }
    let artifacts = Path::new(&lexicons).join("artifacts");
    println!(
        "cargo:rustc-env=SPARROW_TEXT_LEXICON_DIR={}",
        artifacts.display()
    );
    Ok(())
}

/// Reads one bundled file and compares its BLAKE3 digest with the manifest's. Names outside the
/// bundle directory are refused, so a manifest cannot point the build at another file.
fn verify(lexicons: &Path, expected: &str, name: &str) -> Result<(), String> {
    let relative = Path::new(name);
    let plain = relative
        .components()
        .all(|part| matches!(part, std::path::Component::Normal(_)));
    if !plain {
        return Err(format!(
            "the lexicon manifest names a path outside the bundle: {name}"
        ));
    }
    let path = lexicons.join(relative);
    println!("cargo:rerun-if-changed={}", path.display());
    let bytes = std::fs::read(&path)
        .map_err(|error| format!("cannot read bundled lexicon {name}: {error}"))?;
    let actual = purrdf_hash::hex::encode(purrdf_hash::blake3::hash(&bytes).as_bytes());
    if actual != expected {
        return Err(format!(
            "bundled lexicon {name} does not match its BLAKE3 digest in the manifest"
        ));
    }
    Ok(())
}
