// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The store identity a segment directory carries: the database store's identifier and its
//! instance role, written once so a later image reads them from the segment store alone.

use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
};

use super::directory::{IDENTITY_NAME, IDENTITY_TEMP};
use crate::Error;

/// The identity a segment directory holds: the database store's id and its role word.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Identity {
    pub(super) store_id: String,
    /// `production`, `scratch`, or `unspecified` for a store with no role row.
    pub(super) role: String,
}

impl Identity {
    fn render(&self) -> String {
        format!("store {}\nrole {}\n", self.store_id, self.role)
    }

    fn parse(text: &str, path: &Path) -> Result<Self, Error> {
        let mut store_id = None;
        let mut role = None;
        for line in text.lines() {
            match line.split_once(' ') {
                Some(("store", value)) => store_id = Some(value.to_owned()),
                Some(("role", value)) => role = Some(value.to_owned()),
                _ => {}
            }
        }
        match (store_id, role) {
            (Some(store_id), Some(role)) => Ok(Self { store_id, role }),
            _ => Err(Error::new(
                "STORAGE_FAILURE",
                format!(
                    "the identity file {} is not a store identity",
                    path.display()
                ),
            )),
        }
    }
}

/// Adopt `identity` for the segment directory `dir`. An absent identity file is written
/// durably (temporary file, sync, rename, directory sync). A present one must name the same
/// store and role; a different one is refused and never overwritten.
///
/// # Errors
/// `STORE_MISMATCH` when the directory holds another identity; `STORAGE_FAILURE` when the
/// file cannot be read, parsed or written.
pub(super) fn adopt(dir: &Path, identity: &Identity) -> Result<(), Error> {
    let path = dir.join(IDENTITY_NAME);
    match fs::read_to_string(&path) {
        Ok(text) => {
            let found = Identity::parse(&text, &path)?;
            if found == *identity {
                return Ok(());
            }
            Err(Error::new(
                "STORE_MISMATCH",
                format!(
                    "the segment directory {} belongs to store {} with role {}, not store {} with role {}",
                    dir.display(),
                    found.store_id,
                    found.role,
                    identity.store_id,
                    identity.role
                ),
            ))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => write(dir, identity),
        Err(error) => Err(Error::new(
            "STORAGE_FAILURE",
            format!(
                "could not read the identity file {}: {error}",
                path.display()
            ),
        )),
    }
}

fn write(dir: &Path, identity: &Identity) -> Result<(), Error> {
    let path = dir.join(IDENTITY_NAME);
    let temporary = dir.join(IDENTITY_TEMP);
    let written = (|| -> io::Result<()> {
        let mut file = File::create(&temporary)?;
        file.write_all(identity.render().as_bytes())?;
        file.sync_all()?;
        fs::rename(&temporary, &path)?;
        File::open(dir)?.sync_all()
    })();
    written.map_err(|error| {
        Error::new(
            "STORAGE_FAILURE",
            format!(
                "could not write the identity file {}: {error}",
                path.display()
            ),
        )
    })
}
