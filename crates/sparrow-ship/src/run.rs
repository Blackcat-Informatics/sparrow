// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! One pass over the configured sources: read each due file's complete records past its
//! checkpoint, offer them to intake, and move the checkpoint past each accepted chunk.

use crate::collector::{self, Collector};
use crate::config::{Config, Source};
use crate::cursor::{Checkpoints, Cursor, FileId, HeldLine};
use crate::pattern;
use crate::sink::{Intake, Refusal};
use crate::{Error, split};
use std::fs::{self, File, Metadata};
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

/// What one pass did. Every field counts events that the log line shows, so a loss or
/// a retry is visible rather than silent.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pass {
    /// Chunks intake accepted during this pass.
    pub chunks_sent: u64,
    /// Bytes of records intake accepted during this pass.
    pub bytes_sent: u64,
    /// Chunks intake refused. Each is offered again on a later pass.
    pub chunks_refused: u64,
    /// Files that shrank under their checkpoint and were read again from the start.
    pub truncations: u64,
    /// Records longer than the chunk bound. Each is left in its file and recorded in the
    /// checkpoints, and the pass moves on to the next record. Their file is kept.
    pub lines_held: u64,
    /// Documents larger than the chunk bound, held in place like a record above it.
    pub documents_held: u64,
    /// Held records and documents that now fit the chunk bound and that intake accepted in
    /// this pass. Each leaves the held list when accepted.
    pub held_released: u64,
    /// Finished files deleted because the intake acknowledged every byte of them.
    pub files_deleted: u64,
    /// Sources skipped because their directory does not exist. Each skip logs a warning.
    pub sources_skipped: u64,
    /// Source directories, listed files and set-aside files that could not be read, renamed or
    /// deleted. Each logs a warning with its path, and the next pass tries it again.
    pub read_failures: u64,
    /// The sources with a read failure, each once, in the order the pass met them.
    pub failed_sources: Vec<String>,
    /// The pass stopped at `max_pass_bytes` with work left. The next pass continues from the
    /// checkpoints, with the source whose turn it is.
    pub budget_reached: bool,
}

impl Pass {
    /// Count a failure confined to `source` and go on. A failure of the checkpoints is returned,
    /// because a pass must not send what it cannot record.
    fn confine(&mut self, source: &Source, result: Result<(), Error>) -> Result<(), Error> {
        let error = match result {
            Err(error @ Error::Io { .. }) => error,
            other => return other,
        };
        self.read_failures += 1;
        if !self.failed_sources.contains(&source.name) {
            self.failed_sources.push(source.name.clone());
        }
        tracing::warn!(source = %source.name, %error, "a source could not be read; the pass goes on with the rest");
        Ok(())
    }
}

/// Whether the pass has shipped its byte budget.
fn budget_spent(config: &Config, pass: &Pass) -> bool {
    pass.bytes_sent >= config.max_pass_bytes
}

/// Formats whose records are lines. Any other format is a document and ships whole, once its
/// file is finished.
pub(crate) fn is_line_format(format: &str) -> bool {
    matches!(format, "jsonl" | "log" | "text" | "syslog")
}

/// Run one pass over every source at Unix time `now` (seconds).
///
/// A source whose directory does not exist is skipped with a warning and counted in
/// [`Pass::sources_skipped`]. A directory or a file that cannot be read is counted in
/// [`Pass::read_failures`] and its source named in [`Pass::failed_sources`]. In both cases the
/// other files and the other sources still run.
///
/// The sources run in the order of the configuration. After a pass that stopped at its byte
/// budget, the next one starts with the source that was due and wraps around, so a source that
/// always has more than the budget to ship does not keep the others waiting.
///
/// # Errors
/// The errors of [`Checkpoints::save`], which end the pass. A chunk intake refuses is not an
/// error: it is counted in the returned [`Pass`].
pub fn run_pass(
    config: &Config,
    intake: &dyn Intake,
    checkpoints: &mut Checkpoints,
    now: u64,
) -> Result<Pass, Error> {
    let mut pass = Pass::default();
    let count = config.sources.len();
    let first = checkpoints
        .next_source()
        .and_then(|due| config.sources.iter().position(|source| source.name == due))
        .unwrap_or_default();
    for turn in 0..count {
        let index = (first + turn) % count;
        let source = &config.sources[index];
        ship_source(config, source, intake, checkpoints, now, &mut pass)?;
        if pass.budget_reached {
            // The source that started the pass had the whole budget. One that met what others
            // left of it is due first.
            let due = if turn == 0 {
                (index + 1) % count
            } else {
                index
            };
            checkpoints.start_next_with(Some(&config.sources[due].name))?;
            return Ok(pass);
        }
    }
    checkpoints.start_next_with(None)?;
    Ok(pass)
}

/// Run one source: settle its set-aside files, then ship its due files.
fn ship_source(
    config: &Config,
    source: &Source,
    intake: &dyn Intake,
    checkpoints: &mut Checkpoints,
    now: u64,
    pass: &mut Pass,
) -> Result<(), Error> {
    match fs::metadata(&source.dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            pass.sources_skipped += 1;
            tracing::warn!(source = %source.name, dir = %source.dir.display(), "the source directory does not exist; the source is skipped");
            return Ok(());
        }
        _ => {}
    }
    if source.delete_acknowledged {
        let paths = match list(source) {
            Ok(paths) => paths,
            Err(error) => return pass.confine(source, Err(error)),
        };
        for path in paths {
            let settled = settle_aside(config, source, intake, checkpoints, &path, now, pass);
            pass.confine(source, settled)?;
        }
    }
    let paths = match list(source) {
        Ok(paths) => paths,
        Err(error) => return pass.confine(source, Err(error)),
    };
    for path in paths.iter().filter(|path| admitted(source, path)) {
        if budget_spent(config, pass) {
            pass.budget_reached = true;
            return Ok(());
        }
        let shipped = ship_candidate(config, source, intake, checkpoints, path, now, pass);
        pass.confine(source, shipped)?;
    }
    Ok(())
}

/// Every entry of the directory of `source`, by name.
fn list(source: &Source) -> Result<Vec<PathBuf>, Error> {
    let mut paths = fs::read_dir(&source.dir)
        .and_then(|entries| {
            entries
                .map(|entry| entry.map(|entry| entry.path()))
                .collect::<std::io::Result<Vec<_>>>()
        })
        .map_err(|error| Error::Io {
            path: source.dir.clone(),
            source: error,
        })?;
    paths.sort();
    Ok(paths)
}

/// Whether the name of `path` is visible and admitted by the pattern and exclusions of `source`.
fn admitted(source: &Source, path: &Path) -> bool {
    let name = file_name(path);
    !name.starts_with('.')
        && !source.exclude.contains(&name)
        && pattern::matches(&source.pattern, &name)
}

/// Ship one admitted entry when it is a regular file and finished, and set it aside once the
/// intake has acknowledged all of it. An entry that is gone since the listing is no failure:
/// its producer can delete it while the pass ships others.
fn ship_candidate(
    config: &Config,
    source: &Source,
    intake: &dyn Intake,
    checkpoints: &mut Checkpoints,
    path: &Path,
    now: u64,
    pass: &mut Pass,
) -> Result<(), Error> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let offset = checkpoints
                .cursor(&source.name, &file_name(path))
                .map_or(0, |cursor| cursor.offset);
            tracing::warn!(source = %source.name, file = %file_name(path), offset, "a file was deleted during the pass; its bytes past the last checkpoint of its name were not shipped");
            return Ok(());
        }
        Err(error) => {
            return Err(Error::Io {
                path: path.to_path_buf(),
                source: error,
            });
        }
    };
    if !meta.is_file() || !finished(source, &file_name(path), &meta, now) {
        return Ok(());
    }
    ship_file(config, source, intake, checkpoints, path, &meta, pass)?;
    if source.delete_acknowledged {
        reap(source, path, checkpoints)?;
    }
    Ok(())
}

/// Whether the file of `source` named `name`, with metadata `meta`, is finished at `now`. A
/// set-aside file passes its original name, which its manifest is named after.
fn finished(source: &Source, name: &str, meta: &Metadata, now: u64) -> bool {
    let manifest = source.dir.join(format!("{name}.manifest.json")).is_file();
    let modified = meta
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |age| age.as_secs());
    // Validation requires `settle_seconds` for every finished-file rule; `daily` never reads it.
    collector::finished(
        source.rule,
        source.settle_seconds.unwrap_or_default(),
        modified,
        now,
        manifest,
    )
}

fn ship_file(
    config: &Config,
    source: &Source,
    intake: &dyn Intake,
    checkpoints: &mut Checkpoints,
    path: &Path,
    meta: &Metadata,
    pass: &mut Pass,
) -> Result<(), Error> {
    let name = file_name(path);
    let (file, size) = (FileId::of(meta), meta.len());
    let finished = collector::for_rule(source.rule) == Collector::FinishedFile;
    let (start, truncated) = match checkpoints.cursor(&source.name, &name) {
        Some(cursor) if cursor.file.matches(&file) && cursor.offset <= size => {
            (cursor.offset, false)
        }
        Some(cursor) if cursor.file.matches(&file) => (0, true),
        _ => (0, false),
    };
    if truncated {
        pass.truncations += 1;
    }
    release_held(config, source, intake, checkpoints, path, meta, pass)?;
    if start == size {
        return Ok(());
    }
    if budget_spent(config, pass) {
        pass.budget_reached = true;
        return Ok(());
    }
    if !is_line_format(&source.format) {
        if finished {
            ship_document(config, source, intake, checkpoints, path, &name, pass)?;
        }
        return Ok(());
    }
    // Read one window at a time until the size listed for this pass is shipped, so memory
    // stays bounded by one window whatever the file's size.
    let mut start = start;
    while start < size {
        if budget_spent(config, pass) {
            pass.budget_reached = true;
            return Ok(());
        }
        let window = read_window(path, start, config.max_chunk_bytes)?;
        // Only a window that reaches the listed end may end on an unterminated record; an
        // earlier window ends inside a line that the next window continues.
        let final_piece = finished && start + window.len() as u64 >= size;
        let (chunks, consumed) = split::lines(
            &window,
            config.max_chunk_bytes,
            config.max_chunk_lines,
            final_piece,
        );
        if chunks.is_empty() && window.len() == config.max_chunk_bytes && !final_piece {
            // The window starts on a record boundary and holds no newline, so the record at
            // `start` is longer than the chunk bound. It is held in place, never cut.
            let Some(length) =
                held_record_length(path, start, config.max_chunk_bytes as u64, size, finished)?
            else {
                return Ok(());
            };
            let held = HeldLine {
                file,
                offset: start,
                length,
            };
            hold(source, checkpoints, &name, held, start + length, pass)?;
            start += length;
            continue;
        }
        debug_assert!(consumed <= window.len());
        for range in chunks {
            let (from, to) = (start + range.start as u64, start + range.end as u64);
            let request_id = file.request_id(&source.name, from, to);
            match intake.ingest(&request_id, &source.name, &source.format, &window[range]) {
                Ok(()) => accepted(
                    source,
                    checkpoints,
                    &name,
                    Cursor { file, offset: to },
                    to - from,
                    pass,
                )?,
                Err(refusal) => {
                    refused(source, from, to, &refusal, pass);
                    return Ok(());
                }
            }
        }
        if consumed == 0 {
            break;
        }
        start += consumed as u64;
    }
    Ok(())
}

/// Offer each held record or document that now fits the chunk bound as one request of its exact
/// bytes, under the identity the original would have had. A record leaves the held list only
/// once intake accepts it; a refused one stays held and is offered again on a later pass.
fn release_held(
    config: &Config,
    source: &Source,
    intake: &dyn Intake,
    checkpoints: &mut Checkpoints,
    path: &Path,
    meta: &Metadata,
    pass: &mut Pass,
) -> Result<(), Error> {
    let name = file_name(path);
    let file = FileId::of(meta);
    let held: Vec<HeldLine> = checkpoints.held(&source.name, &name).to_vec();
    for line in held {
        if !line.file.matches(&file) || line.length > config.max_chunk_bytes as u64 {
            continue;
        }
        if budget_spent(config, pass) {
            pass.budget_reached = true;
            return Ok(());
        }
        let bytes = read_window(path, line.offset, line.length as usize)?;
        if bytes.len() as u64 != line.length {
            // The file shrank under the held record; the next pass reads it again.
            continue;
        }
        let (from, to) = (line.offset, line.offset + line.length);
        let request_id = file.request_id(&source.name, from, to);
        match intake.ingest(&request_id, &source.name, &source.format, &bytes) {
            Ok(()) => {
                checkpoints.release(&source.name, &name, &line);
                checkpoints.save()?;
                pass.held_released += 1;
                pass.chunks_sent += 1;
                pass.bytes_sent += line.length;
                tracing::info!(
                    source = %source.name,
                    file = %name,
                    offset = from,
                    length = line.length,
                    "a held record fits the chunk bound now; intake accepted it and it left the held list"
                );
            }
            Err(refusal) => {
                refused(source, from, to, &refusal, pass);
                return Ok(());
            }
        }
    }
    Ok(())
}

/// Offer a finished document whole, from its first byte, through the intake's file path, so
/// its size never sets the shipper's memory. A document that grew after it was shipped is
/// offered again whole under a new request identity, since its tail alone is not a document.
fn ship_document(
    config: &Config,
    source: &Source,
    intake: &dyn Intake,
    checkpoints: &mut Checkpoints,
    path: &Path,
    name: &str,
    pass: &mut Pass,
) -> Result<(), Error> {
    let io_error = |source| Error::Io {
        path: path.to_path_buf(),
        source,
    };
    let meta = fs::metadata(path).map_err(io_error)?;
    let (file, len) = (FileId::of(&meta), meta.len());
    if len > config.max_chunk_bytes as u64 {
        // A document is one request, so one above the chunk bound is never sent. It is held in
        // place, as a record above the bound is, and the pass moves on.
        if checkpoints.held(&source.name, name).is_empty() {
            let held = HeldLine {
                file,
                offset: 0,
                length: len,
            };
            pass.documents_held += 1;
            tracing::warn!(
                source = %source.name,
                file = %name,
                length = len,
                "a document is larger than the chunk bound; it is held in place and its file is kept"
            );
            checkpoints.hold(&source.name, name, held);
            checkpoints.set(&source.name, name, Cursor { file, offset: len });
            checkpoints.save()?;
        }
        return Ok(());
    }
    let mut body = Vec::with_capacity(len as usize);
    File::open(path)
        .and_then(|file| file.take(len).read_to_end(&mut body))
        .map_err(io_error)?;
    if body.len() as u64 != len {
        // The file shrank since it was measured; the next pass reads it again.
        return Ok(());
    }
    let request_id = file.request_id(&source.name, 0, len);
    match intake.ingest(&request_id, &source.name, &source.format, &body) {
        Ok(()) => accepted(
            source,
            checkpoints,
            name,
            Cursor { file, offset: len },
            len,
            pass,
        ),
        Err(refusal) => {
            refused(source, 0, len, &refusal, pass);
            Ok(())
        }
    }
}

/// Count an accepted chunk of `bytes` bytes and save the file's checkpoint at `cursor`.
fn accepted(
    source: &Source,
    checkpoints: &mut Checkpoints,
    name: &str,
    cursor: Cursor,
    bytes: u64,
    pass: &mut Pass,
) -> Result<(), Error> {
    pass.chunks_sent += 1;
    pass.bytes_sent += bytes;
    checkpoints.set(&source.name, name, cursor);
    checkpoints.save()
}

/// Count a refused chunk; it is offered again on a later pass under the same request.
fn refused(source: &Source, from: u64, to: u64, refusal: &Refusal, pass: &mut Pass) {
    pass.chunks_refused += 1;
    tracing::warn!(source = %source.name, from, to, %refusal, "intake refused a chunk; it is offered again");
}

/// Record a record longer than the chunk bound as held in place, and move the checkpoint of its
/// file past it to `cursor`. The file keeps the bytes; no chunk carries them.
fn hold(
    source: &Source,
    checkpoints: &mut Checkpoints,
    name: &str,
    held: HeldLine,
    next: u64,
    pass: &mut Pass,
) -> Result<(), Error> {
    pass.lines_held += 1;
    tracing::warn!(
        source = %source.name,
        file = %name,
        offset = held.offset,
        length = held.length,
        "a record is longer than the intake chunk bound; it is held in place and its file is kept"
    );
    checkpoints.hold(&source.name, name, held);
    checkpoints.set(
        &source.name,
        name,
        Cursor {
            file: held.file,
            offset: next,
        },
    );
    checkpoints.save()
}

/// The length in bytes of the record that starts at `start`, when it is longer than `bound` and
/// its end is known: a newline past `bound` bytes, or the end of a finished file. `None` while a
/// file that is still being written has no end yet. The scan reads in fixed blocks, so the record
/// is never held in memory.
fn held_record_length(
    path: &Path,
    start: u64,
    bound: u64,
    size: u64,
    finished: bool,
) -> Result<Option<u64>, Error> {
    let io_error = |source| Error::Io {
        path: path.to_path_buf(),
        source,
    };
    let mut file = File::open(path).map_err(io_error)?;
    let mut position = start + bound;
    file.seek(SeekFrom::Start(position)).map_err(io_error)?;
    let mut block = vec![0_u8; 64 << 10];
    while position < size {
        let want = block.len().min((size - position) as usize);
        let read = file.read(&mut block[..want]).map_err(io_error)?;
        if read == 0 {
            break;
        }
        if let Some(index) = block[..read].iter().position(|&byte| byte == b'\n') {
            return Ok(Some(position + index as u64 + 1 - start));
        }
        position += read as u64;
    }
    Ok((finished && position >= size).then_some(size - start))
}

/// The name a finished file is set aside under before its deletion. The dot prefix keeps it out
/// of every source listing.
const ASIDE_PREFIX: &str = ".reaping-";

/// Set `path` aside when the intake has acknowledged every byte of it: its checkpoint names this
/// file identity and its offset equals the file's size now. An empty file needs no checkpoint.
/// The file is renamed to a dotted name and its checkpoint moves with it, so a later pass deletes
/// it only if nothing was appended in between ([`settle_aside`]). No file is deleted on the pass
/// that sets it aside. A file that has grown since its chunks were read keeps its unacknowledged
/// bytes, and the next pass ships them. While an earlier set-aside file of the same name remains,
/// the file waits.
fn reap(source: &Source, path: &Path, checkpoints: &mut Checkpoints) -> Result<(), Error> {
    let io_error = |source| Error::Io {
        path: path.to_path_buf(),
        source,
    };
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(io_error(error)),
    };
    let name = file_name(path);
    let file = FileId::of(&meta);
    let cursor = match checkpoints.cursor(&source.name, &name) {
        Some(cursor) if cursor.file.matches(&file) => cursor,
        _ if meta.len() == 0 => Cursor { file, offset: 0 },
        _ => return Ok(()),
    };
    if cursor.offset != meta.len() || !checkpoints.held(&source.name, &name).is_empty() {
        return Ok(());
    }
    let aside = path.with_file_name(format!("{ASIDE_PREFIX}{name}"));
    if fs::symlink_metadata(&aside).is_ok() {
        return Ok(());
    }
    fs::rename(path, &aside).map_err(io_error)?;
    checkpoints.remove(&source.name, &name);
    checkpoints.set(&source.name, &format!("{ASIDE_PREFIX}{name}"), cursor);
    checkpoints.save()
}

/// Settle the entry `aside_path` when [`reap`] set it aside on an earlier pass.
///
/// - One whose identity and size still match its checkpoint is deleted with its checkpoint.
/// - One that grew ships its bytes past the checkpoint through [`ship_file`] once it is finished,
///   and is deleted on a later pass by the same checks.
/// - One with no checkpoint, left by a stop between the rename and the checkpoint's save, gets
///   its name back so it ships and is set aside again. If that name is taken by another file, it
///   is kept and a warning names it.
fn settle_aside(
    config: &Config,
    source: &Source,
    intake: &dyn Intake,
    checkpoints: &mut Checkpoints,
    aside_path: &Path,
    now: u64,
    pass: &mut Pass,
) -> Result<(), Error> {
    let aside = file_name(aside_path);
    let Some(name) = aside.strip_prefix(ASIDE_PREFIX) else {
        return Ok(());
    };
    let io_error = |error| Error::Io {
        path: aside_path.to_path_buf(),
        source: error,
    };
    let meta = fs::symlink_metadata(aside_path).map_err(io_error)?;
    if !meta.is_file() {
        return Ok(());
    }
    let Some(cursor) = checkpoints.cursor(&source.name, &aside) else {
        return restore(source, aside_path, &meta, name);
    };
    if !cursor.file.matches(&FileId::of(&meta)) {
        tracing::warn!(source = %source.name, file = %aside, "a set-aside file changed identity; it is kept");
        return Ok(());
    }
    if meta.len() == cursor.offset && checkpoints.held(&source.name, &aside).is_empty() {
        fs::remove_file(aside_path).map_err(io_error)?;
        checkpoints.remove(&source.name, &aside);
        checkpoints.save()?;
        pass.files_deleted += 1;
    } else if finished(source, name, &meta, now) {
        ship_file(config, source, intake, checkpoints, aside_path, &meta, pass)?;
    }
    Ok(())
}

/// Give a set-aside file with no checkpoint its name back. The hard link never replaces another
/// file of that name; a name that is already this file is a link a stop left behind.
fn restore(source: &Source, aside_path: &Path, meta: &Metadata, name: &str) -> Result<(), Error> {
    let io_error = |error| Error::Io {
        path: aside_path.to_path_buf(),
        source: error,
    };
    let restored = source.dir.join(name);
    match fs::hard_link(aside_path, &restored) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let taken = fs::symlink_metadata(&restored).map_err(io_error)?;
            if taken.dev() != meta.dev() || taken.ino() != meta.ino() {
                tracing::warn!(source = %source.name, file = %name, "a set-aside file has no checkpoint, and its name is taken; it is kept");
                return Ok(());
            }
        }
        Err(error) => return Err(io_error(error)),
    }
    fs::remove_file(aside_path).map_err(io_error)
}

/// Up to `limit` bytes of `path` from `start`.
fn read_window(path: &Path, start: u64, limit: usize) -> Result<Vec<u8>, Error> {
    let io_error = |source| Error::Io {
        path: path.to_path_buf(),
        source,
    };
    let mut file = File::open(path).map_err(io_error)?;
    file.seek(SeekFrom::Start(start)).map_err(io_error)?;
    let mut window = Vec::with_capacity(limit.min(1 << 20));
    file.take(limit as u64)
        .read_to_end(&mut window)
        .map_err(io_error)?;
    Ok(window)
}

fn file_name(path: &Path) -> String {
    path.file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::{Pass, run_pass};
    use crate::config::Config;
    use crate::cursor::{Checkpoints, Cursor, FileId};
    use crate::sink::{Intake, Refusal};
    use std::cell::RefCell;
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    /// Records every chunk offered, and refuses the chunks whose request ends in `refuse`.
    #[derive(Default)]
    struct Recorder {
        offered: RefCell<Vec<(String, Vec<u8>)>>,
        refuse: RefCell<Option<String>>,
    }

    impl Intake for Recorder {
        fn ingest(
            &self,
            request_id: &str,
            _source: &str,
            _format: &str,
            bytes: &[u8],
        ) -> Result<(), Refusal> {
            if self
                .refuse
                .borrow()
                .as_deref()
                .is_some_and(|end| request_id.ends_with(end))
            {
                return Err(Refusal("store refused".into()));
            }
            self.offered
                .borrow_mut()
                .push((request_id.to_owned(), bytes.to_vec()));
            Ok(())
        }
    }

    fn config(dir: &Path, state: &Path, rule: &str, format: &str, settle: u64) -> Config {
        Config::parse(&format!(
            "socket = \"/unused.sock\"\nstate_dir = {state:?}\nmax_chunk_bytes = 1024\nmax_chunk_lines = 100\nmax_pass_bytes = 1073741824\n\
             [[source]]\nname = \"app\"\ndir = {dir:?}\npattern = \"*\"\nrule = \"{rule}\"\n\
             format = \"{format}\"\nsettle_seconds = {settle}\n"
        ))
        .unwrap()
    }

    /// A settled `jsonl` spool source that deletes acknowledged files.
    fn spool_config(source: &Path, state: &Path) -> Config {
        Config::parse(&format!(
            "socket = \"/unused.sock\"\nstate_dir = {state:?}\nmax_chunk_bytes = 1024\nmax_chunk_lines = 100\nmax_pass_bytes = 1073741824\n\
             [[source]]\nname = \"spool\"\ndir = {source:?}\npattern = \"*.jsonl\"\nrule = \"settled\"\n\
             format = \"jsonl\"\nsettle_seconds = 0\ndelete_acknowledged = true\n"
        ))
        .unwrap()
    }

    fn pass(config: &Config, intake: &Recorder, checkpoints: &mut Checkpoints, now: u64) -> Pass {
        run_pass(config, intake, checkpoints, now).unwrap()
    }

    /// INVARIANT: a followed file ships only its complete records, the partial tail waits for its
    /// newline, and a later pass ships exactly the bytes after the last accepted record.
    #[test]
    fn a_followed_file_ships_complete_records_and_resumes_from_its_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        let file = source.join("events.jsonl");
        std::fs::write(&file, b"{\"a\":1}\n{\"b\":2}\n{\"c\"").unwrap();
        let config = config(&source, &state, "daily", "jsonl", 0);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let first = pass(&config, &intake, &mut checkpoints, 100);
        assert_eq!(first.chunks_sent, 1);
        assert_eq!(intake.offered.borrow()[0].1, b"{\"a\":1}\n{\"b\":2}\n");
        assert_eq!(first.bytes_sent, 16);

        let mut appended = std::fs::OpenOptions::new()
            .append(true)
            .open(&file)
            .unwrap();
        appended.write_all(b":3}\n").unwrap();
        drop(appended);
        let reloaded = Checkpoints::load(&state).unwrap();
        let mut checkpoints = reloaded;
        pass(&config, &intake, &mut checkpoints, 101);
        assert_eq!(intake.offered.borrow()[1].1, b"{\"c\":3}\n");
    }

    /// INVARIANT: one pass ships a finished file larger than one window whole, and every chunk
    /// but the last ends on a newline, so no record is cut where a window ends.
    #[test]
    fn a_finished_file_larger_than_one_window_ships_whole_in_one_pass_on_record_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        let mut contents = Vec::new();
        for index in 0..30 {
            contents.extend_from_slice(format!("{{\"n\":{index:091}}}\n").as_bytes());
        }
        contents.extend_from_slice(b"{\"tail\":1}");
        std::fs::write(source.join("spool.jsonl"), &contents).unwrap();
        let config = config(&source, &state, "settled", "jsonl", 0);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let shipped = pass(&config, &intake, &mut checkpoints, 4_000_000_000);
        let offered = intake.offered.borrow();
        assert!(offered.len() > 1);
        let joined: Vec<u8> = offered
            .iter()
            .flat_map(|(_, chunk)| chunk.iter().copied())
            .collect();
        assert_eq!(joined, contents);
        assert!(
            offered[..offered.len() - 1]
                .iter()
                .all(|(_, chunk)| chunk.ends_with(b"\n"))
        );
        assert_eq!(shipped.bytes_sent, contents.len() as u64);
        drop(offered);
        assert_eq!(
            pass(&config, &intake, &mut checkpoints, 4_000_000_000).chunks_sent,
            0
        );
    }

    /// INVARIANT: a pass stops at its byte budget with work left, and the next pass ships the
    /// rest from the checkpoints, so no byte is lost or sent twice.
    #[test]
    fn a_pass_stops_at_its_byte_budget_and_the_next_pass_continues() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        let mut contents = Vec::new();
        for index in 0..30 {
            contents.extend_from_slice(format!("{{\"n\":{index:088}}}\n").as_bytes());
        }
        std::fs::write(source.join("events.jsonl"), &contents).unwrap();
        let budgeted = Config::parse(&format!(
            "socket = \"/unused.sock\"\nstate_dir = {state:?}\nmax_chunk_bytes = 1024\nmax_chunk_lines = 100\nmax_pass_bytes = 1500\n\
             [[source]]\nname = \"app\"\ndir = {source:?}\npattern = \"*\"\nrule = \"daily\"\nformat = \"jsonl\"\nsettle_seconds = 0\n"
        ))
        .unwrap();
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let first = pass(&budgeted, &intake, &mut checkpoints, 100);
        assert!(first.budget_reached);
        let shipped: Vec<u8> = intake
            .offered
            .borrow()
            .iter()
            .flat_map(|(_, chunk)| chunk.iter().copied())
            .collect();
        assert!(!shipped.is_empty() && shipped.len() < contents.len());
        assert_eq!(shipped, contents[..shipped.len()]);

        let unbounded = config(&source, &state, "daily", "jsonl", 0);
        let second = pass(&unbounded, &intake, &mut checkpoints, 100);
        assert!(!second.budget_reached);
        let all: Vec<u8> = intake
            .offered
            .borrow()
            .iter()
            .flat_map(|(_, chunk)| chunk.iter().copied())
            .collect();
        assert_eq!(all, contents);
    }

    /// INVARIANT: a chunk the store refuses leaves the checkpoint where it was, so the same
    /// bytes, under the same request identity, are offered again on the next pass.
    #[test]
    fn a_refused_chunk_is_offered_again_under_the_same_request() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        std::fs::write(source.join("events.jsonl"), b"one\n").unwrap();
        let config = config(&source, &state, "daily", "jsonl", 0);
        let intake = Recorder::default();
        *intake.refuse.borrow_mut() = Some(":0-4".into());
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let refused = pass(&config, &intake, &mut checkpoints, 1);
        assert_eq!((refused.chunks_sent, refused.chunks_refused), (0, 1));
        *intake.refuse.borrow_mut() = None;
        let accepted = pass(&config, &intake, &mut checkpoints, 2);
        assert_eq!(accepted.chunks_sent, 1);
        assert!(intake.offered.borrow()[0].0.ends_with(":0-4"));
    }

    /// INVARIANT: a file replaced under the same name is a new file: it is read from its first
    /// byte, and a shrink of the same file is counted as a truncation and read again.
    #[test]
    fn rotation_restarts_a_new_file_and_a_shrink_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        let file = source.join("events.jsonl");
        std::fs::write(&file, b"old-1\nold-2\n").unwrap();
        let config = config(&source, &state, "daily", "jsonl", 0);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        pass(&config, &intake, &mut checkpoints, 1);

        let replacement = source.join("events.jsonl.new");
        std::fs::write(&replacement, b"new-1\n").unwrap();
        std::fs::rename(&replacement, &file).unwrap();
        let rotated = pass(&config, &intake, &mut checkpoints, 2);
        assert_eq!(rotated.truncations, 0);
        assert_eq!(intake.offered.borrow().last().unwrap().1, b"new-1\n");

        std::fs::OpenOptions::new()
            .write(true)
            .open(&file)
            .unwrap()
            .set_len(3)
            .unwrap();
        let shrunk = pass(&config, &intake, &mut checkpoints, 3);
        assert_eq!(shrunk.truncations, 1);
        assert_eq!(shrunk.chunks_sent, 0, "three bytes hold no complete record");
    }

    /// INVARIANT: a new file that was given the inode of a deleted one ships from its first byte,
    /// under a request identity of its own, and is not counted as a truncation. A checkpoint
    /// without a creation time, as an earlier release wrote it, still holds.
    #[test]
    fn a_reused_inode_is_a_new_file_and_an_earlier_checkpoint_still_holds() {
        for (created_before, expected) in [(Some(1), b"one\ntwo\n".as_slice()), (None, b"two\n")] {
            let dir = tempfile::tempdir().unwrap();
            let state = dir.path().join("state");
            let source = dir.path().join("src");
            std::fs::create_dir(&source).unwrap();
            let file = source.join("events.jsonl");
            std::fs::write(&file, b"one\ntwo\n").unwrap();
            let mut id = FileId::of(&std::fs::metadata(&file).unwrap());
            id.born = created_before
                .map(|earlier| id.born.expect("this file system records creation times") - earlier);
            let earlier_request = id.request_id("app", 0, 8);
            let mut checkpoints = Checkpoints::load(&state).unwrap();
            checkpoints.set(
                "app",
                "events.jsonl",
                Cursor {
                    file: id,
                    offset: 4,
                },
            );
            checkpoints.save().unwrap();
            let mut checkpoints = Checkpoints::load(&state).unwrap();
            let intake = Recorder::default();
            let config = config(&source, &state, "daily", "jsonl", 0);
            let pass = pass(&config, &intake, &mut checkpoints, 1);
            assert_eq!(pass.truncations, 0);
            let offered = intake.offered.borrow();
            assert_eq!(
                offered.first().map(|(_, bytes)| bytes.as_slice()),
                Some(expected),
                "{created_before:?}"
            );
            assert!(
                offered
                    .iter()
                    .all(|(request, _)| *request != earlier_request)
            );
        }
    }

    /// INVARIANT: a settled file is read whole only after it has been quiet for its settle
    /// time, and its unterminated last record is shipped with it.
    /// INVARIANT: a spool file is deleted only after the intake has acknowledged its last byte;
    /// a refused last chunk keeps the file, and the next accepted pass deletes it.
    #[test]
    fn a_spool_file_is_deleted_only_once_the_intake_acknowledged_its_last_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("spool");
        std::fs::create_dir(&source).unwrap();
        let file = source.join("unit-spool-1.jsonl");
        std::fs::write(&file, b"{\"a\":1}\n{\"b\":2}\n").unwrap();
        let config = spool_config(&source, &state);
        let intake = Recorder::default();
        *intake.refuse.borrow_mut() = Some(":0-16".into());
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let refused = pass(&config, &intake, &mut checkpoints, 100);
        assert_eq!(
            refused.chunks_refused, 1,
            "the only chunk, bytes 0 to 16, is refused"
        );
        assert!(file.exists(), "no byte was acknowledged, so the file stays");
        *intake.refuse.borrow_mut() = None;
        let done = pass(&config, &intake, &mut checkpoints, 101);
        assert_eq!(
            done.files_deleted, 0,
            "the acknowledged file is only set aside"
        );
        assert!(!file.exists() && source.join(".reaping-unit-spool-1.jsonl").exists());
        let settled = pass(&config, &intake, &mut checkpoints, 102);
        assert_eq!(settled.files_deleted, 1);
        assert!(!source.join(".reaping-unit-spool-1.jsonl").exists());
    }

    /// INVARIANT: a set-aside file that grew ships its appended bytes from its checkpoint, even
    /// while its name holds a new file, and is deleted on a later pass once it is unchanged.
    #[test]
    fn a_set_aside_file_that_grew_ships_its_tail_before_it_is_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("spool");
        std::fs::create_dir(&source).unwrap();
        let file = source.join("unit-spool-1.jsonl");
        std::fs::write(&file, b"{\"a\":1}\n").unwrap();
        let config = spool_config(&source, &state);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        pass(&config, &intake, &mut checkpoints, 100);
        let aside = source.join(".reaping-unit-spool-1.jsonl");
        assert!(aside.exists(), "the acknowledged file is set aside");
        std::fs::OpenOptions::new()
            .append(true)
            .open(&aside)
            .unwrap()
            .write_all(b"{\"b\":2}\n")
            .unwrap();
        std::fs::write(&file, b"{\"c\":3}\n").unwrap();
        let grown = pass(&config, &intake, &mut checkpoints, 101);
        assert_eq!(grown.files_deleted, 0, "a grown file is not deleted");
        let offered: Vec<Vec<u8>> = intake
            .offered
            .borrow()
            .iter()
            .map(|o| o.1.clone())
            .collect();
        assert!(
            offered.contains(&b"{\"b\":2}\n".to_vec()),
            "the appended record ships"
        );
        assert!(
            offered.contains(&b"{\"c\":3}\n".to_vec()),
            "the new file ships"
        );
        assert!(
            file.exists(),
            "the new file waits while the old one is set aside"
        );
        let settled = pass(&config, &intake, &mut checkpoints, 102);
        assert_eq!(
            settled.files_deleted, 1,
            "the unchanged set-aside file is deleted"
        );
        assert!(
            !file.exists() && aside.exists(),
            "the new file is set aside in its place"
        );
        assert_eq!(
            pass(&config, &intake, &mut checkpoints, 103).files_deleted,
            1
        );
        assert!(!aside.exists());
        assert_eq!(intake.offered.borrow().len(), 3, "no record ships twice");
    }

    /// INVARIANT: a set-aside file without a checkpoint, left by a stop between its rename and
    /// the checkpoint's save, gets its name back, ships, and is deleted by the two passes.
    #[test]
    fn a_set_aside_file_without_a_checkpoint_ships_and_is_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("spool");
        std::fs::create_dir(&source).unwrap();
        let aside = source.join(".reaping-unit-spool-1.jsonl");
        std::fs::write(&aside, b"{\"a\":1}\n").unwrap();
        let config = spool_config(&source, &state);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let first = pass(&config, &intake, &mut checkpoints, 100);
        assert_eq!(first.chunks_sent, 1, "the file ships under its name");
        assert_eq!(
            (first.files_deleted, aside.exists()),
            (0, true),
            "and is set aside again"
        );
        assert_eq!(
            pass(&config, &intake, &mut checkpoints, 101).files_deleted,
            1
        );
        assert!(!aside.exists() && !source.join("unit-spool-1.jsonl").exists());
    }

    /// INVARIANT: an empty file is never deleted on the pass that first sees it: it is set aside,
    /// and deleted on a later pass only if it is still empty.
    #[test]
    fn an_empty_file_is_set_aside_before_it_is_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("spool");
        std::fs::create_dir(&source).unwrap();
        std::fs::write(source.join("unit-spool-1.jsonl"), b"").unwrap();
        let config = spool_config(&source, &state);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        assert_eq!(
            pass(&config, &intake, &mut checkpoints, 100).files_deleted,
            0
        );
        let aside = source.join(".reaping-unit-spool-1.jsonl");
        assert!(aside.exists(), "the empty file is set aside");
        assert_eq!(
            pass(&config, &intake, &mut checkpoints, 101).files_deleted,
            1
        );
        assert!(!aside.exists());
    }

    /// INVARIANT: a source whose directory does not exist is skipped and counted, and the other
    /// sources still ship.
    #[test]
    fn a_missing_source_directory_is_skipped_and_counted() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let missing = dir.path().join("missing");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        std::fs::write(source.join("events.jsonl"), b"one\n").unwrap();
        let config = Config::parse(&format!(
            "socket = \"/unused.sock\"\nstate_dir = {state:?}\nmax_chunk_bytes = 1024\nmax_chunk_lines = 100\nmax_pass_bytes = 1073741824\n\
             [[source]]\nname = \"gone\"\ndir = {missing:?}\npattern = \"*\"\nrule = \"settled\"\n\
             format = \"jsonl\"\nsettle_seconds = 0\ndelete_acknowledged = true\n\
             [[source]]\nname = \"app\"\ndir = {source:?}\npattern = \"*\"\nrule = \"daily\"\n\
             format = \"jsonl\"\nsettle_seconds = 0\n"
        ))
        .unwrap();
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let done = pass(&config, &intake, &mut checkpoints, 1);
        assert_eq!((done.sources_skipped, done.chunks_sent), (1, 1));
    }

    /// Daily `jsonl` sources over `dirs`, named `s0`, `s1` and so on, with a pass budget.
    fn sources_config(state: &Path, budget: u64, dirs: &[&Path]) -> Config {
        let mut text = format!(
            "socket = \"/unused.sock\"\nstate_dir = {state:?}\nmax_chunk_bytes = 1024\nmax_chunk_lines = 1\nmax_pass_bytes = {budget}\n"
        );
        for (index, dir) in dirs.iter().enumerate() {
            text.push_str(&format!(
                "[[source]]\nname = \"s{index}\"\ndir = {dir:?}\npattern = \"*\"\nrule = \"daily\"\nformat = \"jsonl\"\n"
            ));
        }
        Config::parse(&text).unwrap()
    }

    /// INVARIANT: a source that cannot be read, or one file of it, is named and counted, and
    /// every other file and source still ships in the same pass.
    #[test]
    fn an_unreadable_source_is_named_and_the_others_still_ship() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        // A file in place of a directory fails the listing for every user, also for root.
        let unlistable = dir.path().join("unlistable");
        std::fs::write(&unlistable, b"").unwrap();
        let (partly, whole) = (dir.path().join("partly"), dir.path().join("whole"));
        std::fs::create_dir(&partly).unwrap();
        std::fs::create_dir(&whole).unwrap();
        // An ordinary user cannot open a file of mode 000; root can, and fails this test.
        let closed = partly.join("a.jsonl");
        std::fs::write(&closed, b"a\n").unwrap();
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o000)).unwrap();
        std::fs::write(partly.join("b.jsonl"), b"b\n").unwrap();
        std::fs::write(whole.join("c.jsonl"), b"c\n").unwrap();
        let config = sources_config(&state, 1024, &[&unlistable, &partly, &whole]);
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let intake = Recorder::default();
        let done = pass(&config, &intake, &mut checkpoints, 1);
        assert_eq!((done.read_failures, done.chunks_sent), (2, 2));
        assert_eq!(done.failed_sources, ["s0", "s1"]);
    }

    /// Deletes `path` when it is offered its first chunk, as a producer's retention can.
    struct Deleting<'a> {
        path: &'a Path,
    }

    impl Intake for Deleting<'_> {
        fn ingest(&self, _: &str, _: &str, _: &str, _: &[u8]) -> Result<(), Refusal> {
            std::fs::remove_file(self.path).map_err(|error| Refusal(error.to_string()))
        }
    }

    /// INVARIANT: a file its producer deletes while the pass ships another one is no failure.
    #[test]
    fn a_file_deleted_during_the_pass_is_no_failure() {
        let dir = tempfile::tempdir().unwrap();
        let (source, state) = (dir.path().join("src"), dir.path().join("state"));
        std::fs::create_dir(&source).unwrap();
        std::fs::write(source.join("a.jsonl"), b"a\n").unwrap();
        let later = source.join("b.jsonl");
        std::fs::write(&later, b"b\n").unwrap();
        let config = sources_config(&state, 1024, &[&source]);
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let done = run_pass(&config, &Deleting { path: &later }, &mut checkpoints, 1).unwrap();
        assert_eq!((done.chunks_sent, done.read_failures), (1, 0));
    }

    /// INVARIANT: a pass that cannot save its checkpoints ends with the error and offers nothing
    /// more, because it could not record what intake accepted.
    #[test]
    fn a_pass_that_cannot_save_its_checkpoints_stops() {
        let dir = tempfile::tempdir().unwrap();
        let (one, two) = (dir.path().join("one"), dir.path().join("two"));
        std::fs::create_dir(&one).unwrap();
        std::fs::create_dir(&two).unwrap();
        std::fs::write(one.join("a.jsonl"), b"a\n").unwrap();
        std::fs::write(two.join("b.jsonl"), b"b\n").unwrap();
        let state = dir.path().join("state");
        let config = sources_config(&state, 1024, &[&one, &two]);
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        std::fs::write(&state, b"not a directory").unwrap();
        let intake = Recorder::default();
        let error = run_pass(&config, &intake, &mut checkpoints, 1).unwrap_err();
        assert!(matches!(error, crate::Error::State { .. }), "{error}");
        assert_eq!(intake.offered.borrow().len(), 1);
    }

    /// INVARIANT: a source that always has more than the pass budget does not keep the others
    /// waiting: the next pass starts with the source that was due, also after a restart.
    #[test]
    fn a_source_above_the_budget_leaves_the_next_pass_to_the_others() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let (busy, quiet) = (dir.path().join("busy"), dir.path().join("quiet"));
        std::fs::create_dir(&busy).unwrap();
        std::fs::create_dir(&quiet).unwrap();
        std::fs::write(busy.join("a.jsonl"), b"1\n2\n3\n4\n5\n6\n7\n8\n").unwrap();
        std::fs::write(quiet.join("b.jsonl"), b"q\n").unwrap();
        let mut config = sources_config(&state, 2, &[&busy, &quiet]);
        config.max_chunk_bytes = 2;
        let intake = Recorder::default();
        let shipped = |intake: &Recorder| {
            let offered = intake.offered.take();
            offered
                .iter()
                .map(|(_, bytes)| bytes[0])
                .collect::<Vec<_>>()
        };
        let mut passes = Vec::new();
        for _ in 0..3 {
            let mut checkpoints = Checkpoints::load(&state).unwrap();
            assert!(pass(&config, &intake, &mut checkpoints, 1).budget_reached);
            passes.push(shipped(&intake));
        }
        assert_eq!(passes, [b"1".to_vec(), b"q".to_vec(), b"2".to_vec()]);
    }

    #[test]
    fn a_settled_document_waits_for_quiet_then_ships_whole() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        let file = source.join("report.json");
        std::fs::write(&file, b"{\"done\":true}").unwrap();
        let modified = std::fs::metadata(&file)
            .unwrap()
            .modified()
            .unwrap()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let config = config(&source, &state, "settled", "json", 600);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        assert_eq!(
            pass(&config, &intake, &mut checkpoints, modified + 599).chunks_sent,
            0
        );
        let done = pass(&config, &intake, &mut checkpoints, modified + 600);
        assert_eq!(done.chunks_sent, 1);
        assert_eq!(intake.offered.borrow()[0].1, b"{\"done\":true}");
    }

    /// INVARIANT: a sealed file is not read until its manifest exists, however quiet it is.
    #[test]
    fn a_sealed_segment_waits_for_its_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        let file = source.join("seg-1.jsonl");
        std::fs::write(&file, b"{}\n").unwrap();
        let config = config(&source, &state, "sealed", "jsonl", 0);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        assert_eq!(
            pass(&config, &intake, &mut checkpoints, 1_000_000).chunks_sent,
            0
        );
        std::fs::write(source.join("seg-1.jsonl.manifest.json"), b"{}").unwrap();
        assert_eq!(
            pass(&config, &intake, &mut checkpoints, 1_000_000).chunks_sent,
            1
        );
    }
    /// INVARIANT: a record longer than the chunk bound is never sent or cut. It is held in its
    /// file, the pass moves past it, and the records on either side ship whole. A record of
    /// exactly the bound, newline included, still ships.
    #[test]
    fn a_record_longer_than_the_chunk_bound_is_held_in_place_and_the_rest_ships() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        let mut contents = b"a\n".to_vec();
        contents.extend(std::iter::repeat_n(b'x', 3000));
        contents.push(b'\n');
        let mut exact = vec![b'y'; 1023];
        exact.push(b'\n');
        contents.extend_from_slice(&exact);
        contents.extend_from_slice(b"b\n");
        std::fs::write(source.join("spool.jsonl"), &contents).unwrap();
        let config = config(&source, &state, "settled", "jsonl", 0);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let first = pass(&config, &intake, &mut checkpoints, 4_000_000_000);
        assert_eq!(first.lines_held, 1);
        let offered = intake.offered.borrow();
        let joined: Vec<u8> = offered
            .iter()
            .flat_map(|(_, chunk)| chunk.iter().copied())
            .collect();
        let expected: Vec<u8> = [b"a\n".as_slice(), &exact, b"b\n"].concat();
        assert_eq!(
            joined, expected,
            "the held record's bytes are never offered"
        );
        drop(offered);
        let held = checkpoints.held("app", "spool.jsonl");
        assert_eq!(held.len(), 1);
        assert_eq!((held[0].offset, held[0].length), (2, 3001));
        assert_eq!(
            checkpoints.cursor("app", "spool.jsonl").unwrap().offset,
            contents.len() as u64
        );
        let second = pass(&config, &intake, &mut checkpoints, 4_000_000_000);
        assert_eq!((second.chunks_sent, second.lines_held), (0, 0));
    }

    /// INVARIANT: a record held because it was longer than the chunk bound is offered once, whole,
    /// under its original request identity, when the bound rises to fit it. An accepted record
    /// leaves the held list, and a later pass offers nothing again.
    #[test]
    fn a_held_record_ships_once_when_the_chunk_bound_rises_to_fit_it() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        let mut long = vec![b'x'; 3000];
        long.push(b'\n');
        let contents = [b"a\n".as_slice(), &long, b"b\n"].concat();
        std::fs::write(source.join("spool.jsonl"), &contents).unwrap();
        let small = config(&source, &state, "settled", "jsonl", 0);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let first = pass(&small, &intake, &mut checkpoints, 4_000_000_000);
        assert_eq!(first.lines_held, 1);
        assert_eq!(checkpoints.held("app", "spool.jsonl").len(), 1);

        let mut large = config(&source, &state, "settled", "jsonl", 0);
        large.max_chunk_bytes = 4096;
        let second = pass(&large, &intake, &mut checkpoints, 4_000_000_000);
        assert_eq!(second.held_released, 1);
        assert!(checkpoints.held("app", "spool.jsonl").is_empty());
        let offered = intake.offered.borrow();
        let released = offered
            .iter()
            .filter(|(id, chunk)| *chunk == long && id.ends_with(&format!(":2-{}", 2 + long.len())))
            .count();
        assert_eq!(released, 1, "the held record is offered exactly once");
        drop(offered);

        let third = pass(&large, &intake, &mut checkpoints, 4_000_000_000);
        assert_eq!((third.chunks_sent, third.held_released), (0, 0));
    }

    /// INVARIANT: a set-aside or spool file with a held record is never deleted, even when every
    /// other byte of it is acknowledged; the held record is the file's only copy in the source.
    #[test]
    fn a_file_with_a_held_record_is_never_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        let mut contents = b"a\n".to_vec();
        contents.extend(std::iter::repeat_n(b'x', 3000));
        contents.push(b'\n');
        std::fs::write(source.join("spool.jsonl"), &contents).unwrap();
        let config = spool_config(&source, &state);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        for _ in 0..2 {
            let shipped = pass(&config, &intake, &mut checkpoints, 4_000_000_000);
            assert_eq!(shipped.files_deleted, 0);
        }
        assert_eq!(std::fs::read(source.join("spool.jsonl")).unwrap(), contents);
    }

    /// INVARIANT: a record longer than the bound in a file still being written is not held until
    /// the file is finished, because its end is not yet known.
    #[test]
    fn a_growing_record_is_held_only_once_its_file_is_finished() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        std::fs::write(source.join("app.jsonl"), vec![b'x'; 3000]).unwrap();
        let config = config(&source, &state, "settled", "jsonl", 3600);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let written = std::fs::metadata(source.join("app.jsonl"))
            .unwrap()
            .modified()
            .unwrap()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let waiting = pass(&config, &intake, &mut checkpoints, written);
        assert_eq!((waiting.lines_held, waiting.chunks_sent), (0, 0));
        assert!(checkpoints.held("app", "app.jsonl").is_empty());
        let finished = pass(&config, &intake, &mut checkpoints, written + 7200);
        assert_eq!(finished.lines_held, 1);
        let held = checkpoints.held("app", "app.jsonl");
        assert_eq!((held[0].offset, held[0].length), (0, 3000));
    }
    /// INVARIANT: a settled document at or under the chunk bound ships whole as one request; one
    /// above the bound is never sent. It is held in its file and counted once, and later passes
    /// leave it alone.
    #[test]
    fn a_document_above_the_chunk_bound_is_held_and_a_smaller_one_ships_whole() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let source = dir.path().join("src");
        std::fs::create_dir(&source).unwrap();
        let small = b"{\"small\":true}".to_vec();
        std::fs::write(source.join("small.json"), &small).unwrap();
        std::fs::write(source.join("big.json"), vec![b'{'; 2000]).unwrap();
        let config = config(&source, &state, "settled", "json", 0);
        let intake = Recorder::default();
        let mut checkpoints = Checkpoints::load(&state).unwrap();
        let first = pass(&config, &intake, &mut checkpoints, 4_000_000_000);
        assert_eq!((first.chunks_sent, first.documents_held), (1, 1));
        let offered = intake.offered.borrow();
        assert_eq!(offered.len(), 1);
        assert_eq!(
            offered[0].1, small,
            "the document under the bound ships whole"
        );
        drop(offered);
        let held = checkpoints.held("app", "big.json");
        assert_eq!((held.len(), held[0].offset, held[0].length), (1, 0, 2000));
        let second = pass(&config, &intake, &mut checkpoints, 4_000_000_000);
        assert_eq!((second.chunks_sent, second.documents_held), (0, 0));
    }
}
