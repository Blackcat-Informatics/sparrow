// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! `sparrow-archive list|verify DIR` and `extract DIR ARTIFACT_ID`: offline, read-only.
//! `list` and `verify` print one JSON line per segment on stdout; `extract` prints one
//! artifact's bytes, and only after they are verified. Diagnostics go to stderr, and any
//! failure exits nonzero.

use std::io::Write;
use std::path::Path;
use std::process::ExitCode;

use purrdf_lex::json::{self, Value};

use sparrow_archive::{ArchiveError, Segment, Summary, extract, list_segments};

const USAGE: &str = "usage: sparrow-archive list|verify DIR [--store store:HEX] [--from RFC3339] [--until RFC3339] | extract DIR ARTIFACT_ID";

/// Which intact segments a `list` or `verify` covers. A segment is selected when its store
/// directory matches `store` and, when a receipt range is given, one of its artifacts was
/// received in `[from, until)` (UTC, milliseconds). Damaged segments are never filtered out.
#[derive(Default)]
struct Selection {
    store: Option<String>,
    from: Option<u64>,
    until: Option<u64>,
}

impl Selection {
    fn selects(&self, path: &Path, segment: &Segment) -> bool {
        if let Some(store) = &self.store
            && store_dir(path) != Some(store.as_str())
        {
            return false;
        }
        if self.from.is_none() && self.until.is_none() {
            return true;
        }
        segment.artifacts().iter().any(|artifact| {
            self.from.is_none_or(|from| artifact.received_at >= from)
                && self.until.is_none_or(|until| artifact.received_at < until)
        })
    }
}

fn store_dir(path: &Path) -> Option<&str> {
    path.parent()
        .and_then(Path::file_name)
        .and_then(|name| name.to_str())
}

/// Parse the options after `DIR`. Each option appears at most once and takes one value.
fn selection(options: &[String]) -> Result<Selection, String> {
    let mut selection = Selection::default();
    let mut rest = options.iter();
    while let Some(flag) = rest.next() {
        let value = rest
            .next()
            .ok_or_else(|| format!("{flag} requires a value"))?;
        match flag.as_str() {
            "--store" => {
                if selection.store.replace(value.clone()).is_some() {
                    return Err("--store given twice".to_owned());
                }
            }
            "--from" | "--until" => {
                let instant = sparrow_core::parse_instant(value)
                    .map_err(|error| format!("{flag} {value}: {error}"))?;
                let slot = if flag == "--from" {
                    &mut selection.from
                } else {
                    &mut selection.until
                };
                if slot.replace(instant).is_some() {
                    return Err(format!("{flag} given twice"));
                }
            }
            other => return Err(format!("unknown option {other}")),
        }
    }
    if let (Some(from), Some(until)) = (selection.from, selection.until)
        && from >= until
    {
        return Err("--from must be before --until".to_owned());
    }
    Ok(selection)
}

/// One output line: `members` as a compact JSON object, quoted by the supplier's writer so
/// a path or an error detail with a quote, a backslash or a control character stays valid.
fn line(members: Vec<(&str, Value)>) -> String {
    json::write_compact(&Value::object(members))
}

/// The record, artifact and blob counts of a decoded segment, as object members.
fn counts(summary: Summary) -> [(&'static str, Value); 3] {
    [
        ("records", summary.records.into()),
        ("artifacts", summary.artifacts.into()),
        ("blobs", summary.blobs.into()),
    ]
}

/// The segment's artifacts, so a person can find an artifact id, or match content by its
/// payload id, and extract it.
fn entries(segment: &Segment) -> Value {
    Value::array(segment.artifacts().iter().map(|artifact| {
        Value::object([
            ("id", Value::from(artifact.id.as_str())),
            ("source", Value::from(artifact.source.as_str())),
            ("received_at", Value::from(artifact.received_at)),
            ("byte_length", Value::from(artifact.byte_length)),
            ("payload_id", Value::from(artifact.payload_id.as_str())),
        ])
    }))
}

fn open(path: &Path) -> Result<(Segment, Summary), ArchiveError> {
    let segment = Segment::open(path)?;
    let summary = segment.summary();
    Ok((segment, summary))
}

fn emit(line: &str) -> Result<(), ExitCode> {
    writeln!(std::io::stdout(), "{line}").map_err(|error| {
        let _ = writeln!(std::io::stderr(), "sparrow-archive: stdout: {error}");
        ExitCode::from(2)
    })
}

/// The store identity a root's `STORE_ID` names, `store:<hex>`, or none when the root has no
/// `STORE_ID`. A `STORE_ID` of any other form refuses the whole root.
fn store_binding(root: &Path) -> Result<Option<String>, String> {
    let path = root.join("STORE_ID");
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("{}: {error}", path.display())),
    };
    let id = text.strip_suffix('\n').unwrap_or(&text);
    match id.strip_prefix("store:") {
        Some(hex) if !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit()) => {
            Ok(Some(id.to_owned()))
        }
        _ => Err(format!("{}: not a store identity: {id:?}", path.display())),
    }
}

/// Why a segment does not belong to the bound store: its directory is not the store's
/// identity. With no `STORE_ID`, the root is unbound and nothing is refused on that ground.
fn binding_refusal(path: &Path, store: Option<&str>) -> Option<String> {
    let store = store?;
    let directory = path.parent()?.file_name()?.to_str().unwrap_or_default();
    (directory != store)
        .then(|| format!("segment is in directory {directory:?} but STORE_ID names {store}"))
}

fn run(command: &str, root: &Path, selection: &Selection) -> Result<ExitCode, ExitCode> {
    let segments = list_segments(root).map_err(|error| {
        let _ = writeln!(std::io::stderr(), "sparrow-archive: {error}");
        ExitCode::FAILURE
    })?;
    let store = if command == "verify" {
        store_binding(root).map_err(|cause| {
            let _ = writeln!(std::io::stderr(), "sparrow-archive: {cause}");
            ExitCode::FAILURE
        })?
    } else {
        None
    };
    let mut corrupt = 0usize;
    let mut duplicates = 0usize;
    let mut unselected = 0usize;
    let mut first_of: std::collections::HashMap<String, std::path::PathBuf> =
        std::collections::HashMap::new();
    for path in &segments {
        let name = Value::from(path.display().to_string().as_str());
        if command == "verify" {
            match open(path) {
                Ok((segment, summary)) => {
                    if let Some(refusal) = binding_refusal(path, store.as_deref()) {
                        corrupt += 1;
                        emit(&line(vec![
                            ("path", name),
                            ("ok", false.into()),
                            ("error", Value::from(refusal.as_str())),
                        ]))?;
                    } else if !selection.selects(path, &segment) {
                        unselected += 1;
                    } else if let Some(original) = first_of.get(segment.digest()) {
                        duplicates += 1;
                        let mut members = vec![
                            ("path", name),
                            ("ok", true.into()),
                            (
                                "duplicate_of",
                                Value::from(original.display().to_string().as_str()),
                            ),
                        ];
                        members.extend(counts(summary));
                        emit(&line(members))?;
                    } else {
                        first_of.insert(segment.digest().to_owned(), path.clone());
                        let mut members = vec![("path", name), ("ok", true.into())];
                        members.extend(counts(summary));
                        emit(&line(members))?;
                    }
                }
                Err(error) => {
                    corrupt += 1;
                    emit(&line(vec![
                        ("path", name),
                        ("ok", false.into()),
                        ("error", Value::from(error.to_string().as_str())),
                    ]))?;
                }
            }
            continue;
        }
        match open(path) {
            Ok((segment, summary)) => {
                if !selection.selects(path, &segment) {
                    unselected += 1;
                    continue;
                }
                let mut members = vec![
                    ("path", name),
                    (
                        "store_dir",
                        Value::from(store_dir(path).unwrap_or_default()),
                    ),
                ];
                members.extend(counts(summary));
                members.push(("entries", entries(&segment)));
                emit(&line(members))?;
            }
            Err(error) => {
                let _ = writeln!(std::io::stderr(), "sparrow-archive: {error}");
                return Ok(ExitCode::FAILURE);
            }
        }
    }
    if command == "verify" {
        let considered = segments.len() - unselected;
        emit(&line(vec![
            ("segments", considered.into()),
            ("ok", (considered - corrupt).into()),
            ("corrupt", corrupt.into()),
            ("duplicates", duplicates.into()),
        ]))?;
    }
    Ok(if corrupt == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

/// Write one artifact's verified bytes to stdout. Nothing reaches stdout before the whole
/// artifact has been read from every segment and checked.
fn take(root: &Path, artifact_id: &str) -> ExitCode {
    let fail = |error: &dyn std::fmt::Display| {
        let _ = writeln!(std::io::stderr(), "sparrow-archive: {error}");
        ExitCode::FAILURE
    };
    let bytes = match list_segments(root).and_then(|paths| extract(&paths, artifact_id)) {
        Ok(bytes) => bytes,
        Err(error) => return fail(&error),
    };
    let mut out = std::io::stdout().lock();
    match out.write_all(&bytes).and_then(|()| out.flush()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let _ = writeln!(std::io::stderr(), "sparrow-archive: stdout: {error}");
            ExitCode::from(2)
        }
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let [command, root, artifact_id] = args.as_slice()
        && command == "extract"
    {
        return take(Path::new(root), artifact_id);
    }
    let [command, root, options @ ..] = args.as_slice() else {
        let _ = writeln!(std::io::stderr(), "{USAGE}");
        return ExitCode::from(2);
    };
    if command != "list" && command != "verify" {
        let _ = writeln!(std::io::stderr(), "{USAGE}");
        return ExitCode::from(2);
    }
    let selection = match selection(options) {
        Ok(selection) => selection,
        Err(error) => {
            let _ = writeln!(std::io::stderr(), "sparrow-archive: {error}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match run(command, Path::new(root), &selection) {
        Ok(code) | Err(code) => code,
    }
}
