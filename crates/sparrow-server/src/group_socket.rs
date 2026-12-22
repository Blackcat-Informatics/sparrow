// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The group-accessible Unix sockets, one for producers and one for queries: their startup
//! directory and socket checks, the caller credentials read on accept, and a connection ceiling
//! and counters for each.

use crate::admission::{Ceiling, Slot};
use std::{
    io,
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

/// The directory must be setgid, so the socket inherits its group, and closed to others.
const DIRECTORY_MODE: u32 = 0o2750;
/// Owner and group may connect; nobody else may.
pub const SOCKET_MODE: u32 = 0o660;

/// What the members of a group socket's group may do.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GroupRole {
    /// Produce evidence and nothing else.
    Ingest,
    /// Read, and change nothing.
    Query,
}

impl GroupRole {
    const fn name(self) -> &'static str {
        match self {
            Self::Ingest => "ingest",
            Self::Query => "query",
        }
    }

    const fn ceiling(self) -> &'static str {
        match self {
            Self::Ingest => "ingest socket connection ceiling",
            Self::Query => "query socket connection ceiling",
        }
    }

    /// The shipped tmpfiles entry that creates the directory.
    const fn tmpfiles(self) -> &'static str {
        match self {
            Self::Ingest => "packaging/tmpfiles/sparrow-ingest.conf",
            Self::Query => "deploy/config/tmpfiles-sparrow.conf",
        }
    }
}

/// One configured group socket: its identity, its own connection ceiling and its refusals.
/// Clones share the ceiling and counters, so `status` reports what the accept loop admits.
#[derive(Clone)]
pub struct GroupSocket {
    inner: Arc<Inner>,
}

struct Inner {
    role: GroupRole,
    path: PathBuf,
    gid: u32,
    ceiling: Arc<Ceiling>,
    refused: AtomicU64,
}

impl GroupSocket {
    /// Track a socket at `path` for members of `gid`, admitting at most `max_connections`.
    #[must_use]
    pub fn new(role: GroupRole, path: PathBuf, gid: u32, max_connections: usize) -> Self {
        Self {
            inner: Arc::new(Inner {
                role,
                path,
                gid,
                ceiling: Ceiling::new(role.ceiling(), max_connections),
                refused: AtomicU64::new(0),
            }),
        }
    }

    /// The connection ceiling: take a slot before accepting, so a peer over the ceiling waits
    /// in the kernel backlog and is served when a slot frees, instead of being reset.
    #[must_use]
    pub fn ceiling(&self) -> &Arc<Ceiling> {
        &self.inner.ceiling
    }

    /// Admit one accepted stream with its kernel-reported caller under the slot taken for it.
    /// A stream whose credentials cannot be read is dropped unanswered and counted. Run within
    /// a Tokio `LocalSet`.
    pub fn admit(&self, stream: tokio::net::UnixStream, rpc: crate::Rpc, slot: Slot) -> bool {
        let credential = match stream.peer_cred().and_then(evidence_peer) {
            Ok(credential) => credential,
            Err(error) => {
                self.inner.refused.fetch_add(1, Ordering::Relaxed);
                eprintln!(
                    "sparrowd: refused a connection without peer credentials on the {} socket: {error}",
                    self.inner.role.name()
                );
                return false;
            }
        };
        let access = match self.inner.role {
            GroupRole::Ingest => crate::Access::IngestSocket(credential),
            GroupRole::Query => crate::Access::QuerySocket,
        };
        crate::admit_connection(stream, rpc, slot, access);
        true
    }

    pub(crate) fn encode(&self, mut out: crate::sparrow_capnp::ingest_socket_status::Builder<'_>) {
        let inner = &self.inner;
        out.set_path(inner.path.to_string_lossy().as_ref());
        out.set_gid(inner.gid);
        let ceiling = inner.ceiling.snapshot();
        out.set_max_connections(ceiling.max);
        out.set_active_connections(ceiling.active);
        out.set_lease_expiries(ceiling.lease_expiries);
        crate::admission::encode_wait(out.reborrow().init_ceiling_wait(), ceiling.waits);
        out.set_refused_connections(inner.refused.load(Ordering::Relaxed));
    }
}

/// The caller's uid, gid and pid; a connection without all three is never admitted.
fn evidence_peer(credential: tokio::net::unix::UCred) -> io::Result<sparrow_core::PeerCredential> {
    let pid = credential
        .pid()
        .and_then(|pid| u32::try_from(pid).ok())
        .filter(|pid| *pid != 0)
        .ok_or_else(|| io::Error::other("the kernel reported no process ID for the peer"))?;
    Ok(sparrow_core::PeerCredential {
        uid: credential.uid(),
        gid: credential.gid(),
        pid,
    })
}

fn refuse(role: GroupRole, path: &Path, problem: &str, remedy: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!(
            "{} socket directory {}: {problem}; {remedy}",
            role.name(),
            path.display()
        ),
    )
}

/// Refuse to serve the group socket from `dir` unless it is a real directory, owned by
/// `owner` (the daemon's uid), with group `gid` and mode exactly 2750.
pub fn check_directory(role: GroupRole, dir: &Path, owner: u32, gid: u32) -> io::Result<()> {
    let name = role.name();
    let refuse = |problem: &str, remedy: &str| refuse(role, dir, problem, remedy);
    let metadata = std::fs::symlink_metadata(dir).map_err(|error| {
        refuse(
            &error.to_string(),
            &format!("create it as {} does", role.tmpfiles()),
        )
    })?;
    if metadata.file_type().is_symlink() {
        return Err(refuse(
            "is a symbolic link",
            &format!("point {name}_socket_path into the real directory"),
        ));
    }
    if !metadata.is_dir() {
        return Err(refuse("is not a directory", "create the directory"));
    }
    if metadata.uid() != owner {
        return Err(refuse(
            &format!(
                "is owned by uid {}, not the daemon's uid {owner}",
                metadata.uid()
            ),
            "chown it to the daemon's account",
        ));
    }
    if metadata.gid() != gid {
        return Err(refuse(
            &format!("has group {}, not {name}_socket_gid {gid}", metadata.gid()),
            &format!("chgrp it to the {name} group"),
        ));
    }
    let mode = metadata.mode() & 0o7777;
    if mode != DIRECTORY_MODE {
        return Err(refuse(
            &format!("has mode {mode:04o}, not {DIRECTORY_MODE:04o}"),
            "chmod 2750 it so the socket inherits the group and others are refused",
        ));
    }
    Ok(())
}

/// After binding: the socket must have inherited group `gid` and carry mode 0660.
pub fn check_socket(role: GroupRole, path: &Path, gid: u32) -> io::Result<()> {
    let metadata = std::fs::symlink_metadata(path)?;
    let mode = metadata.mode() & 0o7777;
    if !metadata.file_type().is_socket() || metadata.gid() != gid || mode != SOCKET_MODE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} socket {} has group {} and mode {mode:04o}, not group {gid} and mode {SOCKET_MODE:04o}; check that its directory is setgid and nothing else changes the name",
                role.name(),
                path.display(),
                metadata.gid()
            ),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// INVARIANT: startup refuses an ingest directory that is a symlink, is owned by
    /// another account, has another group, or has any mode other than 2750.
    #[test]
    fn ingest_socket_directory_with_wrong_mode_owner_or_group_fails_startup() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("ingest");
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o2750)).unwrap();
        let metadata = std::fs::metadata(&dir).unwrap();
        let (owner, gid) = (metadata.uid(), metadata.gid());
        check_directory(GroupRole::Ingest, &dir, owner, gid).unwrap();

        let refused = |path: &Path, owner: u32, gid: u32, expected: &str| {
            let error = check_directory(GroupRole::Ingest, path, owner, gid)
                .unwrap_err()
                .to_string();
            assert!(error.contains(expected), "{error}");
        };
        refused(&dir, owner.wrapping_add(1), gid, "not the daemon's uid");
        refused(&dir, owner, gid.wrapping_add(1), "not ingest_socket_gid");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o2770)).unwrap();
        refused(&dir, owner, gid, "has mode 2770");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o750)).unwrap();
        refused(&dir, owner, gid, "has mode 0750");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o2750)).unwrap();
        let link = root.path().join("link");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        refused(&link, owner, gid, "symbolic link");
    }
}
