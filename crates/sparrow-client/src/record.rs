// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Serde records stored as PurRDF N-Quads, and TOML read into the same typed tree.
//!
//! A record type maps through serde to a [`Value`] tree. The tree is stored as RDF: each
//! node is an IRI numbered in traversal order, so one value always yields one dataset. The
//! TOML reader builds the same tree from `purrdf-toml`'s typed arena, so both sources reach
//! the record types through one deserializer.

use purrdf_core::{RdfDatasetBuilder, TermFactory, TermValue};
use purrdf_rdf::{NativeRdfFormat, parse_dataset, serialize_dataset_to_format};
use purrdf_toml::{Kind, Profile, Scalar, SourceDocument};
use serde::de::{self, DeserializeOwned, IntoDeserializer, Visitor};
use serde::ser::{self, Serialize};
use std::{
    collections::BTreeMap,
    fmt::{self, Display},
};

const VOCAB: &str = "https://w3id.org/sparrow/client#";
const NODE: &str = "urn:sparrow:client:node:";
const FORMAT: &str = "sparrow-client-record/1";
const XSD_INTEGER: &str = "http://www.w3.org/2001/XMLSchema#integer";
const XSD_BOOLEAN: &str = "http://www.w3.org/2001/XMLSchema#boolean";
const TOML_ID: &str = "https://w3id.org/sparrow/client/toml-source";
/// Nesting bound for a stored record. Records are shallow, so the bound refuses only malformed
/// or hostile input before the recursive reader can grow unbounded.
const MAX_DEPTH: usize = 64;

/// A record field value, independent of its source syntax.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value {
    /// Absent optional field; never stored.
    Null,
    Text(String),
    Integer(i128),
    Boolean(bool),
    Sequence(Vec<Value>),
    Mapping(BTreeMap<String, Value>),
}

/// A record that cannot be written, read or converted.
#[derive(Debug)]
pub(crate) struct RecordError(String);

impl Display for RecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RecordError {}

impl ser::Error for RecordError {
    fn custom<T: Display>(message: T) -> Self {
        Self(message.to_string())
    }
}

impl de::Error for RecordError {
    fn custom<T: Display>(message: T) -> Self {
        Self(message.to_string())
    }
}

fn unsupported(what: &str) -> RecordError {
    RecordError(format!("{what} is not a stored record value"))
}

/// Encode a record as N-Quads.
pub(crate) fn encode<T: Serialize + ?Sized>(record: &T) -> Result<Vec<u8>, RecordError> {
    let value = record.serialize(ValueSerializer)?;
    let mut triples = Vec::new();
    let mut next = 0_u64;
    let root = emit(&value, &mut next, &mut triples)?;
    triples.push((
        node_term(root),
        TermValue::iri(format!("{VOCAB}format")),
        TermValue::simple_literal(FORMAT),
    ));
    let mut builder = RdfDatasetBuilder::new();
    for (s, p, o) in triples {
        let s = builder.intern_value(&s).map_err(storage)?;
        let p = builder.intern_value(&p).map_err(storage)?;
        let o = builder.intern_value(&o).map_err(storage)?;
        builder.push_quad(s, p, o, None).map_err(storage)?;
    }
    let dataset = builder.freeze().map_err(diagnostic)?;
    serialize_dataset_to_format(&*dataset, NativeRdfFormat::NQuads, None)
        .map(|outcome| outcome.bytes)
        .map_err(diagnostic)
}

/// Decode a record stored as N-Quads. A document without the record format marker is not an
/// error here; the caller decides whether to try the legacy reader.
pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, RecordError> {
    let dataset =
        parse_dataset(bytes, NativeRdfFormat::NQuads.media_type(), None).map_err(diagnostic)?;
    let mut graph: BTreeMap<String, Vec<(String, TermValue)>> = BTreeMap::new();
    for quad in dataset.quads() {
        let s = dataset.term_value(quad.s);
        let p = dataset.term_value(quad.p);
        let o = dataset.term_value(quad.o);
        let (TermValue::Iri(s), TermValue::Iri(p)) = (s, p) else {
            return Err(RecordError(
                "record statement has a non-IRI subject or predicate".into(),
            ));
        };
        if quad.g.is_some() {
            return Err(RecordError("record statement names a graph".into()));
        }
        let predicate = p
            .strip_prefix(VOCAB)
            .ok_or_else(|| RecordError(format!("record predicate {p} is not in the vocabulary")))?
            .to_owned();
        graph.entry(s).or_default().push((predicate, o));
    }
    let root = node_iri(0);
    let marker = find(&graph, &root, "format")?;
    if marker != [TermValue::simple_literal(FORMAT)] {
        return Err(RecordError(
            "record format marker is absent or unknown".into(),
        ));
    }
    let value = read_node(&graph, &root, 0)?;
    T::deserialize(&value)
}

/// Read a TOML document into a record. Each typed TOML value maps to the same tree that
/// [`encode`] produces, so the record types need no TOML-specific code.
pub(crate) fn from_toml<T: DeserializeOwned>(text: &str) -> Result<T, RecordError> {
    let profile = Profile::standard().map_err(|e| RecordError(e.to_string()))?;
    let document = purrdf_toml::analyze(
        SourceDocument {
            id: TOML_ID,
            bytes: text.as_bytes(),
        },
        &profile,
    )
    .map_err(|e| RecordError(e.to_string()))?;
    let nodes = document.nodes();
    let root = nodes
        .iter()
        .position(|node| node.parent.is_none())
        .ok_or_else(|| RecordError("TOML document has no root table".into()))?;
    let value = toml_value(nodes, root, 0)?;
    T::deserialize(&value)
}

fn toml_value(
    nodes: &[purrdf_toml::Node],
    index: usize,
    depth: usize,
) -> Result<Value, RecordError> {
    if depth > MAX_DEPTH {
        return Err(RecordError("TOML nesting exceeds the record bound".into()));
    }
    let node = &nodes[index];
    let children = || -> Result<Vec<Value>, RecordError> {
        node.children
            .iter()
            .map(|&child| toml_value(nodes, child, depth + 1))
            .collect()
    };
    Ok(match &node.kind {
        Kind::Scalar(scalar) => match scalar {
            Scalar::String(text)
            | Scalar::OffsetDateTime(text)
            | Scalar::LocalDateTime(text)
            | Scalar::LocalDate(text)
            | Scalar::LocalTime(text) => Value::Text(text.clone()),
            Scalar::Integer(number) => Value::Integer(i128::from(*number)),
            Scalar::Boolean(flag) => Value::Boolean(*flag),
            Scalar::Float(_) => return Err(unsupported("a TOML float")),
        },
        Kind::Array | Kind::ArrayOfTables => Value::Sequence(children()?),
        Kind::Table(_) => {
            let mut fields = BTreeMap::new();
            for &child in &node.children {
                let key = nodes[child]
                    .key
                    .as_ref()
                    .ok_or_else(|| RecordError("TOML table member has no key".into()))?;
                fields.insert(key.decoded.clone(), toml_value(nodes, child, depth + 1)?);
            }
            Value::Mapping(fields)
        }
    })
}

fn emit(
    value: &Value,
    next: &mut u64,
    triples: &mut Vec<(TermValue, TermValue, TermValue)>,
) -> Result<u64, RecordError> {
    let id = *next;
    *next += 1;
    let subject = node_term(id);
    match value {
        Value::Null => return Err(RecordError("an absent value has no record node".into())),
        Value::Text(text) => {
            triples.push(kind_triple(&subject, "text"));
            triples.push((
                subject,
                TermValue::iri(format!("{VOCAB}value")),
                TermValue::simple_literal(text.clone()),
            ));
        }
        Value::Integer(number) => {
            triples.push(kind_triple(&subject, "integer"));
            triples.push((
                subject,
                TermValue::iri(format!("{VOCAB}value")),
                TermValue::typed_literal(number.to_string(), XSD_INTEGER),
            ));
        }
        Value::Boolean(flag) => {
            triples.push(kind_triple(&subject, "boolean"));
            triples.push((
                subject,
                TermValue::iri(format!("{VOCAB}value")),
                TermValue::typed_literal(if *flag { "true" } else { "false" }, XSD_BOOLEAN),
            ));
        }
        Value::Sequence(items) => {
            triples.push(kind_triple(&subject, "sequence"));
            for (index, item) in items.iter().enumerate() {
                let child = emit(item, next, triples)?;
                triples.push((
                    subject.clone(),
                    TermValue::iri(format!("{VOCAB}item")),
                    node_term(child),
                ));
                triples.push((
                    node_term(child),
                    TermValue::iri(format!("{VOCAB}index")),
                    TermValue::typed_literal(index.to_string(), XSD_INTEGER),
                ));
            }
        }
        Value::Mapping(fields) => {
            triples.push(kind_triple(&subject, "mapping"));
            for (name, field) in fields {
                let child = emit(field, next, triples)?;
                triples.push((
                    subject.clone(),
                    TermValue::iri(format!("{VOCAB}field/{name}")),
                    node_term(child),
                ));
            }
        }
    }
    Ok(id)
}

fn kind_triple(subject: &TermValue, kind: &str) -> (TermValue, TermValue, TermValue) {
    (
        subject.clone(),
        TermValue::iri(format!("{VOCAB}kind")),
        TermValue::simple_literal(kind),
    )
}

fn read_node(
    graph: &BTreeMap<String, Vec<(String, TermValue)>>,
    node: &str,
    depth: usize,
) -> Result<Value, RecordError> {
    if depth > MAX_DEPTH {
        return Err(RecordError(
            "stored record nesting exceeds the record bound".into(),
        ));
    }
    let kind = single_text(&find(graph, node, "kind")?)?;
    Ok(match kind.as_str() {
        "text" => Value::Text(single_text(&find(graph, node, "value")?)?),
        "integer" => {
            let lexical = single_text(&find(graph, node, "value")?)?;
            Value::Integer(
                lexical
                    .parse()
                    .map_err(|_| RecordError(format!("stored integer {lexical} is not valid")))?,
            )
        }
        "boolean" => match single_text(&find(graph, node, "value")?)?.as_str() {
            "true" => Value::Boolean(true),
            "false" => Value::Boolean(false),
            other => return Err(RecordError(format!("stored boolean {other} is not valid"))),
        },
        "sequence" => {
            let mut items = Vec::new();
            for (predicate, object) in graph.get(node).map(Vec::as_slice).unwrap_or_default() {
                if predicate != "item" {
                    continue;
                }
                let child = node_of(object)?;
                let index = single_text(&find(graph, &child, "index")?)?
                    .parse::<usize>()
                    .map_err(|_| RecordError("stored sequence index is not valid".into()))?;
                items.push((index, read_node(graph, &child, depth + 1)?));
            }
            items.sort_by_key(|(index, _)| *index);
            if items.iter().enumerate().any(|(n, (index, _))| n != *index) {
                return Err(RecordError(
                    "stored sequence indices are not contiguous".into(),
                ));
            }
            Value::Sequence(items.into_iter().map(|(_, value)| value).collect())
        }
        "mapping" => {
            let mut fields = BTreeMap::new();
            for (predicate, object) in graph.get(node).map(Vec::as_slice).unwrap_or_default() {
                if let Some(name) = predicate.strip_prefix("field/") {
                    let child = node_of(object)?;
                    fields.insert(name.to_owned(), read_node(graph, &child, depth + 1)?);
                }
            }
            Value::Mapping(fields)
        }
        other => return Err(RecordError(format!("stored node kind {other} is unknown"))),
    })
}

fn find(
    graph: &BTreeMap<String, Vec<(String, TermValue)>>,
    node: &str,
    predicate: &str,
) -> Result<Vec<TermValue>, RecordError> {
    let objects: Vec<TermValue> = graph
        .get(node)
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .filter(|(p, _)| p == predicate)
        .map(|(_, o)| o.clone())
        .collect();
    if objects.len() != 1 {
        return Err(RecordError(format!(
            "stored node {node} has no single {predicate}"
        )));
    }
    Ok(objects)
}

fn single_text(objects: &[TermValue]) -> Result<String, RecordError> {
    match objects {
        [TermValue::Literal { lexical_form, .. }] => Ok(lexical_form.clone()),
        _ => Err(RecordError("stored value is not a literal".into())),
    }
}

fn node_of(object: &TermValue) -> Result<String, RecordError> {
    match object {
        TermValue::Iri(iri) => Ok(iri.clone()),
        _ => Err(RecordError("stored child is not a node".into())),
    }
}

fn node_iri(id: u64) -> String {
    format!("{NODE}{id}")
}

fn node_term(id: u64) -> TermValue {
    TermValue::iri(node_iri(id))
}

fn storage(error: impl Display) -> RecordError {
    RecordError(format!("record storage: {error}"))
}

fn diagnostic(error: impl Display) -> RecordError {
    RecordError(format!("record RDF: {error}"))
}

/// The tree as a serde deserializer. Every present value is `Some`, because absent optional
/// fields are never stored and serde supplies their `None` for a missing key.
impl<'de> de::Deserializer<'de> for &'de Value {
    type Error = RecordError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, RecordError> {
        match self {
            Value::Null => visitor.visit_none(),
            Value::Text(text) => visitor.visit_str(text),
            Value::Integer(number) => {
                if let Ok(signed) = i64::try_from(*number) {
                    visitor.visit_i64(signed)
                } else if let Ok(unsigned) = u64::try_from(*number) {
                    visitor.visit_u64(unsigned)
                } else {
                    Err(RecordError(format!("integer {number} is outside 64 bits")))
                }
            }
            Value::Boolean(flag) => visitor.visit_bool(*flag),
            Value::Sequence(items) => {
                visitor.visit_seq(de::value::SeqDeserializer::new(items.iter()))
            }
            Value::Mapping(fields) => visitor.visit_map(de::value::MapDeserializer::new(
                fields.iter().map(|(k, v)| (k.as_str(), v)),
            )),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, RecordError> {
        match self {
            Value::Null => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, RecordError> {
        visitor.visit_newtype_struct(self)
    }

    /// A text value names a unit variant, as a TOML string does for a unit enum such as a
    /// delivery mode. Any other value keeps its own shape and fails the enum visitor there.
    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, RecordError> {
        match self {
            Value::Text(text) => visitor.visit_enum(text.as_str().into_deserializer()),
            _ => self.deserialize_any(visitor),
        }
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf
        unit unit_struct seq tuple tuple_struct map struct identifier ignored_any
    }
}

impl<'de> IntoDeserializer<'de, RecordError> for &'de Value {
    type Deserializer = Self;

    fn into_deserializer(self) -> Self {
        self
    }
}

/// Converts a serde record into a [`Value`] tree. Floating values and enums with payloads are
/// refused because no stored record uses them.
struct ValueSerializer;

struct Sequence(Vec<Value>);
struct Structure(BTreeMap<String, Value>);

impl ser::Serializer for ValueSerializer {
    type Ok = Value;
    type Error = RecordError;
    type SerializeSeq = Sequence;
    type SerializeTuple = Sequence;
    type SerializeTupleStruct = Sequence;
    type SerializeTupleVariant = ser::Impossible<Value, RecordError>;
    type SerializeMap = ser::Impossible<Value, RecordError>;
    type SerializeStruct = Structure;
    type SerializeStructVariant = ser::Impossible<Value, RecordError>;

    fn serialize_bool(self, v: bool) -> Result<Value, RecordError> {
        Ok(Value::Boolean(v))
    }
    fn serialize_i8(self, v: i8) -> Result<Value, RecordError> {
        Ok(Value::Integer(i128::from(v)))
    }
    fn serialize_i16(self, v: i16) -> Result<Value, RecordError> {
        Ok(Value::Integer(i128::from(v)))
    }
    fn serialize_i32(self, v: i32) -> Result<Value, RecordError> {
        Ok(Value::Integer(i128::from(v)))
    }
    fn serialize_i64(self, v: i64) -> Result<Value, RecordError> {
        Ok(Value::Integer(i128::from(v)))
    }
    fn serialize_u8(self, v: u8) -> Result<Value, RecordError> {
        Ok(Value::Integer(i128::from(v)))
    }
    fn serialize_u16(self, v: u16) -> Result<Value, RecordError> {
        Ok(Value::Integer(i128::from(v)))
    }
    fn serialize_u32(self, v: u32) -> Result<Value, RecordError> {
        Ok(Value::Integer(i128::from(v)))
    }
    fn serialize_u64(self, v: u64) -> Result<Value, RecordError> {
        Ok(Value::Integer(i128::from(v)))
    }
    fn serialize_f32(self, _: f32) -> Result<Value, RecordError> {
        Err(unsupported("a floating value"))
    }
    fn serialize_f64(self, _: f64) -> Result<Value, RecordError> {
        Err(unsupported("a floating value"))
    }
    fn serialize_char(self, v: char) -> Result<Value, RecordError> {
        Ok(Value::Text(v.to_string()))
    }
    fn serialize_str(self, v: &str) -> Result<Value, RecordError> {
        Ok(Value::Text(v.to_owned()))
    }
    fn serialize_bytes(self, _: &[u8]) -> Result<Value, RecordError> {
        Err(unsupported("a byte string"))
    }
    fn serialize_none(self) -> Result<Value, RecordError> {
        Ok(Value::Null)
    }
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Value, RecordError> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<Value, RecordError> {
        Err(unsupported("a unit value"))
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<Value, RecordError> {
        Err(unsupported("a unit struct"))
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<Value, RecordError> {
        Ok(Value::Text(variant.to_owned()))
    }
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<Value, RecordError> {
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Result<Value, RecordError> {
        Err(unsupported("an enum payload"))
    }
    fn serialize_seq(self, _: Option<usize>) -> Result<Sequence, RecordError> {
        Ok(Sequence(Vec::new()))
    }
    fn serialize_tuple(self, len: usize) -> Result<Sequence, RecordError> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_struct(self, _: &'static str, len: usize) -> Result<Sequence, RecordError> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, RecordError> {
        Err(unsupported("an enum payload"))
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, RecordError> {
        Err(unsupported("a map with computed keys"))
    }
    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Structure, RecordError> {
        Ok(Structure(BTreeMap::new()))
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, RecordError> {
        Err(unsupported("an enum payload"))
    }
}

impl ser::SerializeSeq for Sequence {
    type Ok = Value;
    type Error = RecordError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), RecordError> {
        match value.serialize(ValueSerializer)? {
            Value::Null => Err(unsupported("an absent element")),
            item => {
                self.0.push(item);
                Ok(())
            }
        }
    }

    fn end(self) -> Result<Value, RecordError> {
        Ok(Value::Sequence(self.0))
    }
}

impl ser::SerializeTuple for Sequence {
    type Ok = Value;
    type Error = RecordError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), RecordError> {
        ser::SerializeSeq::serialize_element(self, value)
    }

    fn end(self) -> Result<Value, RecordError> {
        ser::SerializeSeq::end(self)
    }
}

impl ser::SerializeTupleStruct for Sequence {
    type Ok = Value;
    type Error = RecordError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), RecordError> {
        ser::SerializeSeq::serialize_element(self, value)
    }

    fn end(self) -> Result<Value, RecordError> {
        ser::SerializeSeq::end(self)
    }
}

impl ser::SerializeStruct for Structure {
    type Ok = Value;
    type Error = RecordError;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), RecordError> {
        // An absent optional field is omitted, so a later read supplies `None`.
        match value.serialize(ValueSerializer)? {
            Value::Null => {}
            present => {
                self.0.insert(key.to_owned(), present);
            }
        }
        Ok(())
    }

    fn end(self) -> Result<Value, RecordError> {
        Ok(Value::Mapping(self.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Probe {
        name: String,
        flag: bool,
        large: u64,
        signed: i64,
        absent: Option<String>,
        present: Option<u32>,
        items: Vec<Inner>,
    }

    #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Inner {
        index: u32,
        label: String,
    }

    fn probe() -> Probe {
        Probe {
            name: "job".into(),
            flag: true,
            large: u64::MAX,
            signed: -7,
            absent: None,
            present: Some(3),
            items: vec![
                Inner {
                    index: 0,
                    label: "first".into(),
                },
                Inner {
                    index: 1,
                    label: "second".into(),
                },
            ],
        }
    }

    /// INVARIANT: a record round-trips through N-Quads with every field, including an absent
    /// optional field, a full-width unsigned integer and an empty-or-populated sequence.
    #[test]
    fn rdf_round_trip_preserves_every_field() {
        let stored = encode(&probe()).expect("record encodes");
        let read: Probe = decode(&stored).expect("record decodes");
        assert_eq!(read, probe());
    }

    /// INVARIANT: TOML written by the previous format reads into the same record as the RDF
    /// form, so a converted journal keeps its values.
    #[test]
    fn toml_record_reads_to_the_same_value_as_its_rdf_form() {
        // TOML integers are signed 64-bit, so the largest TOML value is `i64::MAX`.
        let text = "name = \"job\"\nflag = true\nlarge = 9223372036854775807\nsigned = -7\npresent = 3\n\n[[items]]\nindex = 0\nlabel = \"first\"\n\n[[items]]\nindex = 1\nlabel = \"second\"\n";
        let from_toml: Probe = from_toml(text).expect("TOML record reads");
        assert_eq!(
            from_toml,
            Probe {
                large: i64::MAX as u64,
                ..probe()
            }
        );
    }

    /// INVARIANT: a record document without the format marker is refused, so a stray N-Quads
    /// file is never read as state.
    #[test]
    fn document_without_the_format_marker_is_refused() {
        let unmarked =
            b"<urn:sparrow:client:node:0> <https://w3id.org/sparrow/client#kind> \"mapping\" .\n";
        assert!(decode::<Probe>(unmarked).is_err());
    }

    /// INVARIANT: a floating value is refused rather than stored lossily, because no record
    /// field is a float.
    #[test]
    fn floating_value_is_refused() {
        #[derive(serde::Serialize)]
        struct Ratio {
            ratio: f64,
        }
        assert!(encode(&Ratio { ratio: 0.5 }).is_err());
    }
}
