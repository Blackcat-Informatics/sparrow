// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! One payload-id lookup client and renderer shared by CLI and MCP (#323).

use super::{Result, failure, invalid, optional, wire};
use purrdf_lex::json::{Object, Value};

pub(crate) struct Input {
    pub store: String,
    /// The payload digest to look up; empty when a request or an attempt selects the batch.
    pub payload_id: String,
    pub cursor: Option<String>,
    pub page_size: u32,
    /// On a segment store, the request identifier to look up.
    pub request_id: Option<String>,
    /// On a segment store, a producer attempt as `INSTANCE:SEQUENCE`: the instance as 32
    /// lower-case hexadecimal digits and a sequence the attempt carried.
    pub attempt: Option<String>,
    /// On a segment store, the receipt window in Unix milliseconds; `to_ms` 0 is no window.
    pub from_ms: u64,
    pub to_ms: u64,
}

/// An attempt as the wire carries it: the 16-byte producer instance and a sequence.
fn parse_attempt(text: &str) -> Result<([u8; 16], u64)> {
    let bad = || invalid("attempt is INSTANCE:SEQUENCE, the instance 32 lower-case hex digits");
    let (instance, sequence) = text.split_once(':').ok_or_else(bad)?;
    if instance.len() != 32
        || !instance
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(bad());
    }
    let mut bytes = [0_u8; 16];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&instance[index * 2..index * 2 + 2], 16).map_err(|_| bad())?;
    }
    let sequence = sequence.parse().map_err(|_| bad())?;
    Ok((bytes, sequence))
}

impl Input {
    pub(super) fn parse(args: &[String]) -> Result<Self> {
        let [store, rest @ ..] = args else {
            return Err(invalid("payload requires STORE_ID [PAYLOAD_ID]"));
        };
        let (payload_id, flags) = match rest {
            [first, flags @ ..] if !first.starts_with("--") => (first.clone(), flags),
            flags => (String::new(), flags),
        };
        let mut input = Self {
            store: store.clone(),
            payload_id,
            cursor: None,
            page_size: 200,
            request_id: None,
            attempt: None,
            from_ms: 0,
            to_ms: 0,
        };
        let mut flags = flags.iter();
        while let Some(flag) = flags.next() {
            let value = flags
                .next()
                .ok_or_else(|| invalid(format!("missing value for {flag}")))?;
            let number = |name: &str| {
                value
                    .parse::<u64>()
                    .map_err(|_| invalid(format!("{name} must be Unix milliseconds")))
            };
            match flag.as_str() {
                "--cursor" => input.cursor = Some(value.clone()),
                "--page-size" => {
                    input.page_size = value
                        .parse()
                        .map_err(|_| invalid("page-size must be a positive integer"))?;
                }
                "--request-id" => input.request_id = Some(value.clone()),
                "--attempt" => input.attempt = Some(value.clone()),
                "--from-ms" => input.from_ms = number("from-ms")?,
                "--to-ms" => input.to_ms = number("to-ms")?,
                _ => return Err(invalid(format!("unknown payload option: {flag}"))),
            }
        }
        input.attempt_key()?;
        Ok(input)
    }

    fn attempt_key(&self) -> Result<Option<([u8; 16], u64)>> {
        self.attempt.as_deref().map(parse_attempt).transpose()
    }

    pub(super) async fn execute(&self, client: &wire::sparrow::Client) -> Result<Value> {
        sparrow_client::Discovery::fetch(client).await?;
        let mut request = client.payload_lookup_request();
        let mut query = request.get().init_query();
        query.set_store_id(&self.store);
        query.set_schema_version(sparrow_client::SCHEMA_VERSION);
        query.set_payload_id(&self.payload_id);
        optional(query.reborrow().init_cursor(), &self.cursor);
        query.set_page_size(self.page_size);
        optional(query.reborrow().init_request_id(), &self.request_id);
        if let Some((instance, sequence)) = self.attempt_key()? {
            query.set_attempt_instance(&instance);
            query.set_attempt_sequence(sequence);
        }
        query.set_window_from_ms(self.from_ms);
        query.set_window_to_ms(self.to_ms);
        let response = request.send().promise.await?;
        let page = match response.get()?.get_result()?.which()? {
            wire::result::Ok(value) => value?,
            wire::result::Error(error) => return Err(failure(error?)),
        };
        let mut artifacts = Vec::new();
        for id in page.get_artifact_ids()? {
            artifacts.push(Value::from(id?.to_str()?));
        }
        let next = match page.get_next()?.which()? {
            wire::optional_text::Absent(()) => Value::Null,
            wire::optional_text::Value(value) => Value::from(value?.to_str()?),
        };
        let complete = page.get_complete();
        let mut found = Vec::new();
        for item in page.get_segment_matches()? {
            let mut records = Vec::new();
            for record in item.get_records()? {
                records.push(Value::from(String::from_utf8_lossy(record?).as_ref()));
            }
            let instance: String = item
                .get_attempt_instance()?
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            found.push(Value::from(
                Object::new()
                    .with("sequence", item.get_sequence().to_string())
                    .with("received_at_ms", item.get_received_at_ms().to_string())
                    .with("first_ordinal", item.get_first_ordinal().to_string())
                    .with("end_ordinal", item.get_end_ordinal().to_string())
                    .with("request_id", item.get_request_id()?.to_str()?)
                    .with("payload_id", item.get_payload_id()?.to_str()?)
                    .with(
                        "attempt",
                        if instance.is_empty() {
                            Value::Null
                        } else {
                            Value::from(format!(
                                "{instance}:{}-{}",
                                item.get_attempt_first(),
                                item.get_attempt_last()
                            ))
                        },
                    )
                    .with("records_local", item.get_records_local())
                    .with("records", Value::array(records)),
            ));
        }
        let mut result = Object::new()
            .with("store_id", page.get_store_id()?.to_str()?)
            .with("payload_id", page.get_payload_id()?.to_str()?)
            // Exact once the payload-index migration is complete; until then every listed
            // artifact is held and an unlisted one is unknown.
            .with(
                "answer_certainty",
                if complete { "exact" } else { "pending" },
            )
            .with("artifact_ids", Value::array(artifacts))
            .with("next_cursor", next)
            .with("operation", "payload_lookup");
        let sequences = |list: capnp::primitive_list::Reader<'_, u64>| {
            Value::array(
                list.iter()
                    .map(|sequence| Value::from(sequence.to_string())),
            )
        };
        // A database store answers with no segment matches and zero receipts read.
        result = result
            .with("segment_matches", Value::array(found))
            .with("receipts_read", page.get_receipts_read().to_string())
            .with("without_receipts", sequences(page.get_without_receipts()?))
            .with("torn", sequences(page.get_torn()?))
            .with("archive_read", page.get_archive_read())
            .with("matches_omitted", page.get_matches_omitted().to_string());
        Ok(result.into())
    }
}
