// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The server-side filter of the live tail: one record at a time, with the search
//! filter's vocabulary.
//!
//! A record is interpreted as a stored record is. Host and severity come from the
//! diagnostic capture of the record's source: its immutable diagnostic profile over
//! JSON records, and the syslog header for syslog records. A JSON field equality is a
//! [`JsonPredicate`] over the record's native occurrences. A text term is analyzed by
//! the store's analyzer, and a record holds it when it holds every analyzed term; an
//! opaque record holds no text, as stored analysis finds.

use std::collections::HashMap;

use super::{Store, diagnostic, syslog};
use crate::{
    DiagnosticDimension, DiagnosticProfile, DiagnosticValue, Error, JsonPredicate,
    QueryAlternatives, RECORD_QUERY_TEXT_BYTES, TailRecord, format::Format, projection, text,
};

/// Severity spellings Sparrow itself produces, most severe first: the syslog names the
/// journal forwarder writes, then the decimal digit a syslog packet's PRI yields.
const SEVERITIES: [&str; 8] = [
    "emerg", "alert", "crit", "err", "warning", "notice", "info", "debug",
];

/// The least severe level a record may have to pass the filter.
///
/// The ladder is the syslog one, `emerg` (0) down to `debug` (7). A floor is spelled as
/// a name or as its digit. A record's severity is its diagnostic severity, compared by
/// exact spelling on the same ladder: a spelling not on it is unknown, and an unknown
/// severity does not pass a floor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TailSeverity(u8);

impl TailSeverity {
    /// Parse a floor.
    ///
    /// # Errors
    /// Returns `INVALID_ARGUMENT` when the spelling is not one of `emerg`, `alert`,
    /// `crit`, `err`, `warning`, `notice`, `info`, `debug` or the digits `0` to `7`.
    pub fn parse(spelling: &str) -> Result<Self, Error> {
        Self::level(spelling).map(Self).ok_or_else(|| {
            Error::new(
                "INVALID_ARGUMENT",
                "severity floor must be emerg, alert, crit, err, warning, notice, info, debug or 0 to 7",
            )
        })
    }

    fn level(spelling: &str) -> Option<u8> {
        if let [digit @ b'0'..=b'7'] = spelling.as_bytes() {
            return Some(digit - b'0');
        }
        SEVERITIES
            .iter()
            .position(|name| *name == spelling)
            .and_then(|level| u8::try_from(level).ok())
    }

    /// Whether `spelling` is this level or more severe.
    fn admits(self, spelling: &str) -> bool {
        Self::level(spelling).is_some_and(|level| level <= self.0)
    }
}

/// What a follow selects. Every present member must hold for a record to pass; an
/// absent member selects every record.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TailFilter {
    /// The exact logical source.
    pub source: Option<String>,
    /// The diagnostic host: any one of the alternatives, by exact decoded string.
    pub host: Option<QueryAlternatives>,
    /// The diagnostic severity: this level or more severe.
    pub severity_floor: Option<TailSeverity>,
    /// A text term every analyzed token of which the record holds.
    pub text: Option<String>,
    /// JSON field equalities, each with an exact lexical or decoded value. One without a path
    /// holds when any value of the record equals it. Every one must hold on the same record.
    pub fields: Vec<JsonPredicate>,
}

/// A filter bound to a store: its analyzer, and each source's diagnostic profile as the
/// first record of that source found it.
pub struct TailMatcher {
    store: Store,
    filter: TailFilter,
    terms: Vec<String>,
    analyzer: purrdf::text::Analyzer,
    json: purrdf::json::Profile,
    profiles: HashMap<String, Option<DiagnosticProfile>>,
}

impl std::fmt::Debug for TailMatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TailMatcher")
            .field("filter", &self.filter)
            .finish_non_exhaustive()
    }
}

impl Store {
    /// Bind `filter` to this store.
    ///
    /// # Errors
    /// Returns `INVALID_ARGUMENT` when the source is empty or over 512 bytes, when the
    /// text is over 64 KiB or analyzes to no term, or when a field names an invalid path
    /// or has neither a lexical nor a decoded value. Returns the store's error when it
    /// cannot be read.
    pub fn tail_matcher(&self, filter: TailFilter) -> Result<TailMatcher, Error> {
        if filter
            .source
            .as_ref()
            .is_some_and(|source| source.is_empty() || source.len() > 512)
        {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "source must be 1..512 bytes",
            ));
        }
        for field in &filter.fields {
            field.validate()?;
            if field.lexical.is_none() && field.decoded.is_none() {
                return Err(Error::new(
                    "INVALID_ARGUMENT",
                    "a field equality needs a lexical or decoded value",
                ));
            }
        }
        let analyzer = self.lock()?.config.text_analyzer.clone();
        let terms = match &filter.text {
            None => Vec::new(),
            Some(text) if text.len() > RECORD_QUERY_TEXT_BYTES => {
                return Err(Error::input_bound("text term exceeds 64 KiB"));
            }
            Some(text) => {
                let terms = text::query_terms(&analyzer, text)?;
                if terms.is_empty() {
                    return Err(Error::new(
                        "INVALID_ARGUMENT",
                        "the text term analyzes to no token",
                    ));
                }
                terms
            }
        };
        Ok(TailMatcher {
            store: self.clone(),
            filter,
            terms,
            analyzer,
            json: projection::json_profile()?,
            profiles: HashMap::new(),
        })
    }
}

impl TailMatcher {
    /// The one source the filter selects, when it names one.
    pub(super) fn source(&self) -> Option<&str> {
        self.filter.source.as_deref()
    }

    /// Whether `record` passes the filter.
    ///
    /// A record whose source, host, severity, field or text the filter names but the
    /// record cannot show (not JSON, no profile, an ambiguous or missing field) does
    /// not pass.
    ///
    /// # Errors
    /// Returns the store's error when a source's diagnostic profile cannot be read.
    pub fn matches(&mut self, record: &TailRecord) -> Result<bool, Error> {
        let filter = &self.filter;
        // Stored analysis marks an opaque record's text not applicable, so no text term
        // selects one.
        if filter.text.is_some() && record.format == Format::Opaque {
            return Ok(false);
        }
        if filter
            .source
            .as_ref()
            .is_some_and(|source| source != record.source.as_str())
        {
            return Ok(false);
        }
        if !filter
            .fields
            .iter()
            .all(|field| may_hold(field, &record.bytes))
        {
            return Ok(false);
        }
        let diagnostic = filter.host.is_some() || filter.severity_floor.is_some();
        let json = matches!(record.format, Format::Jsonl | Format::Json)
            && (diagnostic || !filter.fields.is_empty() || filter.text.is_some());
        let facts = if json {
            let length = u64::try_from(record.bytes.len()).unwrap_or(u64::MAX);
            Some(projection::json_facts(Some(&record.bytes), length, "tail", &self.json)?.0)
        } else {
            None
        };
        if diagnostic && !self.passes_diagnostics(record, facts.as_ref())? {
            return Ok(false);
        }
        if !self.filter.fields.iter().all(|field| {
            facts
                .as_ref()
                .is_some_and(|facts| holds_field(field, facts))
        }) {
            return Ok(false);
        }
        Ok(self.filter.text.is_none()
            || text::holds_terms(&self.analyzer, &self.terms, &record.bytes, facts.as_ref()))
    }

    fn passes_diagnostics(
        &mut self,
        record: &TailRecord,
        facts: Option<&purrdf_lex::json::Value>,
    ) -> Result<bool, Error> {
        let length = u64::try_from(record.bytes.len()).unwrap_or(u64::MAX);
        let snapshot = if record.format == Format::Syslog {
            syslog::capture(&record.bytes, 0)?.diagnostics()
        } else {
            let source = record.source.as_str();
            if !self.profiles.contains_key(source) {
                let profile = self.store.diagnostic_profile(source)?;
                self.profiles.insert(source.to_owned(), profile);
            }
            let profile = self.profiles.get(source).and_then(Option::as_ref);
            diagnostic::capture(profile, facts, 0, length)?
        };
        let known = |dimension: DiagnosticDimension| match snapshot.fields.get(&dimension) {
            Some(DiagnosticValue::Known { value, .. }) => Some(value.as_str()),
            _ => None,
        };
        if let Some(hosts) = &self.filter.host
            && !known(DiagnosticDimension::Host)
                .is_some_and(|host| hosts.ids().iter().any(|wanted| wanted == host))
        {
            return Ok(false);
        }
        Ok(self.filter.severity_floor.is_none_or(|floor| {
            known(DiagnosticDimension::Severity).is_some_and(|spelling| floor.admits(spelling))
        }))
    }
}

/// Whether the raw bytes of a record leave room for the equality, so that a record without it is
/// not decoded. A lexical value stands in the bytes as it is spelled. A decoded one does too,
/// unless the record spells a character of it as an escape ([`escapes_one_of`]).
fn may_hold(field: &JsonPredicate, bytes: &[u8]) -> bool {
    let holds =
        |value: &str| value.is_empty() || crate::segment::find(bytes, value.as_bytes()).is_some();
    field.lexical.as_deref().is_none_or(holds)
        && field
            .decoded
            .as_deref()
            .is_none_or(|value| holds(value) || escapes_one_of(value, bytes))
}

/// Whether a JSON escape in `bytes` spells a character of `value`. A string with an escape that does
/// not decode has no decoded value, so such an escape counts for none.
fn escapes_one_of(value: &str, bytes: &[u8]) -> bool {
    let mut rest = bytes;
    while let Some(at) = rest.iter().position(|byte| *byte == b'\\') {
        rest = &rest[at..];
        let consumed = match purrdf_lex::json_escape::decode_escape(rest) {
            Ok((spelled, _)) if value.contains(spelled) => return true,
            Ok((_, consumed)) => consumed,
            Err(_) => 2,
        };
        rest = rest.get(consumed..).unwrap_or_default();
    }
    false
}

/// Whether any native occurrence of a complete projection satisfies the equality.
fn holds_field(field: &JsonPredicate, facts: &purrdf_lex::json::Value) -> bool {
    facts.get("state").and_then(purrdf_lex::json::Value::as_str) == Some("complete")
        && facts
            .get("values")
            .and_then(purrdf_lex::json::Value::as_array)
            .is_some_and(|values| {
                values
                    .iter()
                    .any(|fact| field.matches(fact).unwrap_or(false))
            })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Config, Ordinal, SegmentSource};

    fn record(source: &str, format: Format, bytes: &str) -> TailRecord {
        TailRecord {
            ordinal: Ordinal::new(0),
            source: SegmentSource::new(source).expect("a valid source"),
            format,
            received_at_ms: 0,
            bytes: bytes.as_bytes().to_vec(),
        }
    }

    fn matcher(filter: TailFilter) -> (tempfile::TempDir, TailMatcher) {
        let dir = tempfile::tempdir().expect("a temporary store directory");
        let store = Store::open(dir.path(), sparrow_test_support::storage_config!(Config))
            .expect("the store opens");
        store
            .define_diagnostic_profile(
                "app",
                [
                    (DiagnosticDimension::Host, "/host".to_owned()),
                    (DiagnosticDimension::Severity, "/level".to_owned()),
                ]
                .into(),
            )
            .expect("the profile is defined");
        let matcher = store.tail_matcher(filter).expect("the filter is valid");
        (dir, matcher)
    }

    /// INVARIANT: the severity floor admits its own level and every more severe one on
    /// the syslog ladder, by exact spelling, and refuses a less severe or an unknown one.
    #[test]
    fn a_severity_floor_admits_its_level_and_the_more_severe() {
        let floor = TailSeverity::parse("warning").expect("a known floor");
        for admitted in ["emerg", "crit", "err", "warning", "0", "4"] {
            assert!(floor.admits(admitted), "{admitted}");
        }
        for refused in ["notice", "info", "debug", "5", "WARNING", "fatal", ""] {
            assert!(!floor.admits(refused), "{refused}");
        }
        assert_eq!(
            TailSeverity::parse("loud")
                .expect_err("not on the ladder")
                .code,
            "INVALID_ARGUMENT"
        );
    }

    /// INVARIANT: host and severity are read through the source's diagnostic profile, a
    /// record whose value the profile cannot show does not pass, and every present
    /// member of the filter must hold.
    #[test]
    fn host_and_severity_filter_through_the_diagnostic_profile() {
        let (_dir, mut matcher) = matcher(TailFilter {
            host: Some(QueryAlternatives::new(vec!["web-1".into()]).expect("one alternative")),
            severity_floor: Some(TailSeverity::parse("err").expect("a known floor")),
            ..TailFilter::default()
        });
        let json = |text: &str| record("app", Format::Jsonl, text);
        let passes = |matcher: &mut TailMatcher, record: &TailRecord| {
            matcher.matches(record).expect("the record is evaluated")
        };
        assert!(passes(
            &mut matcher,
            &json(r#"{"host":"web-1","level":"crit"}"#)
        ));
        assert!(!passes(
            &mut matcher,
            &json(r#"{"host":"web-2","level":"crit"}"#)
        ));
        assert!(!passes(
            &mut matcher,
            &json(r#"{"host":"web-1","level":"info"}"#)
        ));
        assert!(!passes(&mut matcher, &json(r#"{"host":"web-1"}"#)));
        assert!(!passes(&mut matcher, &json("not json")));
        assert!(!passes(
            &mut matcher,
            &record(
                "unprofiled",
                Format::Jsonl,
                r#"{"host":"web-1","level":"crit"}"#
            )
        ));
        assert!(!passes(
            &mut matcher,
            &record("app", Format::Log, "web-1 crit\n")
        ));
    }

    /// INVARIANT: a JSON field equality compares the path's decoded value exactly, and a
    /// record without that path, or with another value, does not pass.
    #[test]
    fn a_field_equality_compares_the_decoded_value_at_the_path() {
        let (_dir, mut matcher) = matcher(TailFilter {
            fields: vec![JsonPredicate {
                path: Some("/outcome".into()),
                decoded: Some("denied".into()),
                ..JsonPredicate::default()
            }],
            ..TailFilter::default()
        });
        let mut passes = |text: &str| {
            matcher
                .matches(&record("app", Format::Jsonl, text))
                .expect("the record is evaluated")
        };
        assert!(passes(r#"{"outcome":"denied"}"#));
        assert!(passes(r#"{"outcome":"den\u0069ed"}"#));
        assert!(!passes(r#"{"outcome":"allowed"}"#));
        assert!(!passes(r#"{"result":"denied"}"#));
    }

    /// INVARIANT: a record that spells the wanted value with escapes is found, whichever escape it
    /// uses. A record whose escapes spell only other characters is not decoded for it.
    #[test]
    fn a_value_is_found_behind_every_escape_and_other_escapes_cost_no_decoding() {
        let wanted = |value: &str| JsonPredicate {
            decoded: Some(value.into()),
            ..JsonPredicate::default()
        };
        let (_dir, mut matcher) = matcher(TailFilter::default());
        // Each escape that hides the value is the only one of its record that can.
        for (value, record_text) in [
            ("x\"y", r#"{"v":"x\"y"}"#),
            ("x\\y", r#"{"v":"x\\y"}"#),
            ("x/y", r#"{"v":"x\/y"}"#),
            ("x\u{8}y", r#"{"v":"x\by"}"#),
            ("x\u{c}y", r#"{"v":"x\fy"}"#),
            ("x\ny", r#"{"v":"x\ny"}"#),
            ("x\ry", r#"{"v":"x\ry"}"#),
            ("x\ty", r#"{"v":"x\ty"}"#),
            ("a-1", r#"{"v":"a\u002d1"}"#),
            ("K-1", r#"{"v":"\u004B-1"}"#),
            ("a-1", r#"{"t":"say \"x\"\n\\","v":"\u0061-1"}"#),
            ("a-1", r#"{"t":"cut \ud83d","v":"\u0061-1"}"#),
            ("caf\u{e9}", r#"{"v":"caf\u00e9"}"#),
            ("id \u{1f600}", r#"{"v":"id \ud83d\ude00"}"#),
        ] {
            matcher.filter.fields = vec![wanted(value)];
            let mut passes = |text: &str| {
                matcher
                    .matches(&record("app", Format::Jsonl, text))
                    .expect("the record is evaluated")
            };
            assert!(passes(record_text), "{value:?} in {record_text}");
            assert!(!passes(r#"{"v":"\u007a\n\"\/"}"#), "{value:?}");
        }
        for text in [
            r#"{"v":"say \"x\"\r\n\tdone"}"#,
            r#"{"v":"\u001b[32mINFO\u001b[0m"}"#,
            r#"{"v":"C:\\u0061-1"}"#,
            r#"{"v":"\ud83d\ude00"}"#,
            r#"{"v":"\ud83d \q"}"#,
        ] {
            assert!(!may_hold(&wanted("a-1"), text.as_bytes()), "{text}");
        }
    }

    /// INVARIANT: a text term selects a record that holds every analyzed token and never
    /// an opaque record, whose text stored analysis marks not applicable, even when its
    /// bytes hold the term.
    #[test]
    fn a_text_term_selects_text_records_and_never_an_opaque_one() {
        let (_dir, mut matcher) = matcher(TailFilter {
            text: Some("needle".into()),
            ..TailFilter::default()
        });
        let mut passes = |format: Format, text: &str| {
            matcher
                .matches(&record("app", format, text))
                .expect("the record is evaluated")
        };
        assert!(passes(Format::Log, "a needle here\n"));
        assert!(!passes(Format::Log, "hay\n"));
        assert!(!passes(Format::Opaque, "a needle here\n"));
    }

    /// INVARIANT: a filter that cannot select anything coherent is refused when it is
    /// bound, not applied.
    #[test]
    fn an_incomplete_field_equality_is_refused_when_bound() {
        let dir = tempfile::tempdir().expect("a temporary store directory");
        let store = Store::open(dir.path(), sparrow_test_support::storage_config!(Config))
            .expect("the store opens");
        let refused = store
            .tail_matcher(TailFilter {
                fields: vec![JsonPredicate {
                    path: Some("/outcome".into()),
                    ..JsonPredicate::default()
                }],
                ..TailFilter::default()
            })
            .expect_err("a path alone is not an equality");
        assert_eq!(refused.code, "INVALID_ARGUMENT");
    }
}
