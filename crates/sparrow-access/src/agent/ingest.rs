// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

use super::{Result, invalid, wire};
use purrdf_lex::json::{Object, Value};
use sparrow_client::parts::{FileImport, import_file_or_set};
use std::path::PathBuf;

pub(crate) struct Input {
    request: String,
    source: String,
    format: ImportFormat,
    path: PathBuf,
}

enum ImportFormat {
    Native(wire::Format),
    JournalExport,
}

impl Input {
    pub(super) fn parse(args: &[String]) -> Result<Self> {
        if args.len() != 4 {
            return Err(invalid("usage: ingest REQUEST_ID SOURCE FORMAT FILE"));
        }
        Ok(Self {
            request: args[0].clone(),
            source: args[1].clone(),
            format: if args[2] == "journal-export" {
                ImportFormat::JournalExport
            } else {
                ImportFormat::Native(
                    sparrow_client::parse_format(&args[2]).map_err(|e| invalid(e.to_string()))?,
                )
            },
            path: args[3].clone().into(),
        })
    }

    pub(super) async fn execute(&self, client: &sparrow_client::Client) -> Result<Value> {
        let ImportFormat::Native(format) = self.format else {
            return render_receipt(
                super::journal::import(client, &self.request, &self.source, self.path.clone())
                    .await?,
            );
        };
        match import_file_or_set(client, &self.request, &self.source, format, &self.path).await? {
            FileImport::Single(artifact) => render_receipt(artifact),
            FileImport::Set(manifest, members) => {
                let parts = members.into_iter().map(|(span, artifact)| {
                    Value::from(
                        Object::new()
                            .with("index", span.index)
                            .with("start", span.start)
                            .with("byte_length", span.length)
                            .with("format", sparrow_client::format_label(span.format))
                            .with("artifact_id", artifact),
                    )
                });
                Ok(Object::new()
                    .with("manifest", render_receipt(manifest)?)
                    .with("parts", Value::array(parts))
                    .into())
            }
        }
    }
}

pub(super) fn render(artifact: wire::artifact::Reader<'_>) -> Result<Value> {
    render_receipt(sparrow_client::ArtifactReceipt::decode(artifact)?)
}

fn render_receipt(artifact: sparrow_client::ArtifactReceipt) -> Result<Value> {
    let buffered = artifact
        .buffered_through
        .as_ref()
        .map(super::durability::watermark)
        .unwrap_or(Value::Null);
    let records = artifact
        .record_ids
        .into_iter()
        .map(Value::from)
        .collect::<Vec<_>>();
    // The segment that holds the acceptance on an instance with a segment store. A caller reads the
    // record identities `segment:<sequence>:<ordinal>` from its sequence and ordinal range.
    let segment = match &artifact.segment_receipt {
        Some(receipt) => Object::new()
            .with("sequence", receipt.sequence.to_string())
            .with(
                "received_at",
                sparrow_core::format_instant(receipt.received_at_ms)
                    .map_err(|e| invalid(e.to_string()))?,
            )
            .with("first_ordinal", receipt.first_ordinal.to_string())
            .with("last_ordinal", receipt.last_ordinal.to_string())
            .into(),
        None => Value::Null,
    };
    Ok(Object::new()
        .with("store_id", artifact.store_id)
        .with("artifact_id", artifact.id)
        .with("source", artifact.source)
        .with("format", sparrow_client::format_label(artifact.format))
        .with(
            "received_at",
            sparrow_core::format_instant(artifact.received_at)
                .map_err(|e| invalid(e.to_string()))?,
        )
        .with(
            "expires_at",
            sparrow_core::format_instant(artifact.expires_at)
                .map_err(|e| invalid(e.to_string()))?,
        )
        .with("byte_length", artifact.byte_length.to_string())
        .with("payload_id", artifact.payload_id)
        .with("record_ids", Value::array(records))
        .with("segment_receipt", segment)
        .with("buffered_through", buffered)
        .with(
            "durability",
            match artifact.durability {
                wire::Durability::Buffered => "buffered",
                wire::Durability::Durable => "durable",
            },
        )
        .into())
}

#[cfg(test)]
mod tests {
    use super::{Value, render_receipt, wire};
    use sparrow_client::{ArtifactReceipt, SegmentReceipt};

    fn receipt(segment_receipt: Option<SegmentReceipt>) -> ArtifactReceipt {
        ArtifactReceipt {
            buffered_through: None,
            store_id: "store".into(),
            id: "artifact:1".into(),
            source: "scratch".into(),
            format: wire::Format::Log,
            received_at: 1,
            expires_at: 2,
            byte_length: 3,
            payload_id: "blake3:p".into(),
            record_ids: Vec::new(),
            durability: wire::Durability::Durable,
            segment_receipt,
        }
    }

    /// INVARIANT: a scratch acceptance prints the segment and ordinal range that name its
    /// records; a production acceptance prints none.
    #[test]
    fn a_scratch_acceptance_prints_the_segment_that_names_its_records() {
        let scratch = render_receipt(receipt(Some(SegmentReceipt {
            sequence: 7,
            received_at_ms: 1000,
            first_ordinal: 0,
            last_ordinal: 4,
        })))
        .unwrap();
        let segment = &scratch["segment_receipt"];
        assert_eq!(segment["sequence"].as_str(), Some("7"));
        assert_eq!(
            segment["received_at"].as_str(),
            Some("1970-01-01T00:00:01Z")
        );
        assert_eq!(segment["first_ordinal"].as_str(), Some("0"));
        assert_eq!(segment["last_ordinal"].as_str(), Some("4"));
        assert!(matches!(
            render_receipt(receipt(None)).unwrap()["segment_receipt"],
            Value::Null
        ));
    }
}
