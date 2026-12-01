//! Documents as rows and columns (SpelaionDB's ADR-056, point 3).
//!
//! One row per document. The columns are `_id`, then the top-level fields in the order they are
//! first seen in the first batch (at most [`MAX_FIELDS`]), then a last column `…` that is always
//! there. A column's logical type comes from the first batch: every non-null value of one
//! Firestore type that maps exactly (integers to `int`, doubles to `float`, booleans, strings to
//! `text`, timestamps to `timestamptz`), otherwise `json`. A field of a later document that has
//! no column, or whose value does not fit its column, goes into `…` as part of a JSON object of
//! that document's leftover fields (its typed cell is null). Nothing is lost, and no column
//! changes type halfway through a result.
//!
//! `_id` is the document's id; in a collection group's result, where two documents may share an
//! id, it is the document's path below the database.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, RecordBatch, StringBuilder,
    TimestampMicrosecondBuilder,
};
use serde_json::{Map, Value as Json, json};
use spelaion_driver_api::{ColumnMeta, DriverError, LogicalType, Result, ResultSchema};

/// The most field columns a result gets; the rest of each document goes to `…`.
pub const MAX_FIELDS: usize = 256;

/// The name of the last column, where whatever has no column of its own goes.
pub const LEFTOVERS: &str = "…";

/// The name of the first column.
pub const ID: &str = "_id";

/// A document of a result: its id (or path) and its fields, as Firestore's REST API writes them.
pub struct Document {
    pub id: String,
    pub fields: Map<String, Json>,
}

impl Document {
    /// A document of an answer (`{"name": "projects/…/documents/a/b", "fields": {…}}`), whose
    /// name is under `root` (`projects/…/documents`). `path` keeps the path below the database in
    /// `_id`, for a collection group.
    pub fn from_rest(document: &Json, root: &str, path: bool) -> Result<Document> {
        let name = document.get("name").and_then(Json::as_str).ok_or_else(|| {
            DriverError::Other("the server sent a document without a name".into())
        })?;
        let below = name
            .strip_prefix(root)
            .and_then(|rest| rest.strip_prefix('/'))
            .ok_or_else(|| {
                DriverError::Other("the server sent a document of another database".into())
            })?;
        let id = if path {
            below.to_string()
        } else {
            below.rsplit('/').next().unwrap_or(below).to_string()
        };
        let fields = match document.get("fields") {
            Some(Json::Object(fields)) => fields.clone(),
            _ => Map::new(),
        };
        Ok(Document { id, fields })
    }
}

/// What a column holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Int,
    Float,
    Bool,
    Text,
    /// A timestamp, as microseconds since 1970 in UTC.
    Timestamp,
    /// Anything, as plain JSON.
    Json,
}

impl Kind {
    /// The kind a single value would make a column, if all its values were of its type.
    fn of(value: &Json) -> Option<Kind> {
        match type_name(value) {
            "null" => None,
            "integer" => Some(Kind::Int),
            "double" => Some(Kind::Float),
            "boolean" => Some(Kind::Bool),
            "string" => Some(Kind::Text),
            "timestamp" => Some(Kind::Timestamp),
            _ => Some(Kind::Json),
        }
    }

    fn logical(self) -> LogicalType {
        match self {
            Kind::Int => LogicalType::Int,
            Kind::Float => LogicalType::Float,
            Kind::Bool => LogicalType::Bool,
            Kind::Text => LogicalType::Text,
            Kind::Timestamp => LogicalType::TimestampTz,
            Kind::Json => LogicalType::Json,
        }
    }
}

/// A value's type, by the key Firestore's REST API writes it under.
fn type_name(value: &Json) -> &'static str {
    let Some(object) = value.as_object() else {
        return "unknown";
    };
    match object.keys().next().map(String::as_str) {
        Some("nullValue") => "null",
        Some("booleanValue") => "boolean",
        Some("integerValue") => "integer",
        Some("doubleValue") => "double",
        Some("timestampValue") => "timestamp",
        Some("stringValue") => "string",
        Some("bytesValue") => "bytes",
        Some("referenceValue") => "reference",
        Some("geoPointValue") => "geopoint",
        Some("arrayValue") => "array",
        Some("mapValue") => "map",
        _ => "unknown",
    }
}

/// A value as plain JSON, the text a `json` cell and the `…` column hold: numbers as numbers,
/// maps as objects, arrays as lists, a timestamp, a reference and bytes (base64) as strings, a
/// geopoint as `{"latitude", "longitude"}`.
pub fn plain(value: &Json) -> Json {
    let Some(object) = value.as_object() else {
        return Json::Null;
    };
    let Some((key, inner)) = object.iter().next() else {
        return Json::Null;
    };
    match key.as_str() {
        "nullValue" => Json::Null,
        "booleanValue" | "timestampValue" | "stringValue" | "bytesValue" | "referenceValue" => {
            inner.clone()
        }
        "integerValue" => match inner.as_str().and_then(|s| s.parse::<i64>().ok()) {
            Some(n) => json!(n),
            None => inner.clone(),
        },
        // `NaN` and the infinities arrive as strings, and stay so.
        "doubleValue" => inner.clone(),
        "geoPointValue" => json!({
            "latitude": inner.get("latitude").cloned().unwrap_or(json!(0.0)),
            "longitude": inner.get("longitude").cloned().unwrap_or(json!(0.0)),
        }),
        "arrayValue" => Json::Array(
            inner
                .get("values")
                .and_then(Json::as_array)
                .map(|values| values.iter().map(plain).collect())
                .unwrap_or_default(),
        ),
        "mapValue" => Json::Object(
            inner
                .get("fields")
                .and_then(Json::as_object)
                .map(|fields| fields.iter().map(|(k, v)| (k.clone(), plain(v))).collect())
                .unwrap_or_default(),
        ),
        _ => value.clone(),
    }
}

struct Column {
    name: String,
    kind: Kind,
}

/// The columns of a result, decided from its first batch.
pub struct Layout {
    columns: Vec<Column>,
    schema: Arc<ResultSchema>,
}

impl Layout {
    /// The layout `first` (the first batch of a result) gives.
    pub fn from_first(first: &[Document]) -> Layout {
        let mut names: Vec<String> = Vec::new();
        for document in first {
            for name in document.fields.keys() {
                if names.len() >= MAX_FIELDS {
                    break;
                }
                // A field called `_id` or `…` could not be told from those columns: it always
                // goes into `…`, with the other leftovers.
                if name == ID || name == LEFTOVERS || names.iter().any(|n| n == name) {
                    continue;
                }
                names.push(name.clone());
            }
        }
        let mut columns = Vec::with_capacity(names.len());
        let mut metas = Vec::with_capacity(names.len() + 2);
        metas.push(ColumnMeta {
            name: ID.into(),
            logical: LogicalType::Text,
            native_type: "document id".into(),
            native_id: None,
            origin: None,
        });
        for name in names {
            let mut kind: Option<Kind> = None;
            let mut mixed = false;
            let mut native: Option<&'static str> = None;
            for value in first.iter().filter_map(|d| d.fields.get(&name)) {
                if let Some(this) = Kind::of(value) {
                    match kind {
                        None => kind = Some(this),
                        Some(seen) if seen == this => {}
                        Some(_) => mixed = true,
                    }
                    match native {
                        None => native = Some(type_name(value)),
                        Some(seen) if seen == type_name(value) => {}
                        Some(_) => native = Some("mixed"),
                    }
                }
            }
            let kind = if mixed {
                Kind::Json
            } else {
                kind.unwrap_or(Kind::Json)
            };
            let native_type = if mixed {
                "mixed"
            } else {
                native.unwrap_or("null")
            };
            metas.push(ColumnMeta {
                name: name.clone(),
                logical: kind.logical(),
                native_type: native_type.into(),
                native_id: None,
                origin: None,
            });
            columns.push(Column { name, kind });
        }
        metas.push(ColumnMeta {
            name: LEFTOVERS.into(),
            logical: LogicalType::Json,
            native_type: "map".into(),
            native_id: None,
            origin: None,
        });
        Layout {
            columns,
            schema: Arc::new(ResultSchema::new(metas)),
        }
    }

    pub fn schema(&self) -> Arc<ResultSchema> {
        self.schema.clone()
    }

    /// `documents` as one record batch of this layout.
    pub fn batch(&self, documents: &[Document]) -> Result<RecordBatch> {
        let rows = documents.len();
        let mut ids = StringBuilder::with_capacity(rows, rows * 20);
        let mut builders: Vec<Builder> = self
            .columns
            .iter()
            .map(|c| Builder::new(c.kind, rows))
            .collect();
        let mut leftovers = StringBuilder::with_capacity(rows, rows * 16);
        for document in documents {
            ids.append_value(&document.id);
            let mut left = Map::new();
            for (column, builder) in self.columns.iter().zip(builders.iter_mut()) {
                match document.fields.get(&column.name) {
                    None => builder.null(),
                    Some(value) => {
                        if !builder.push(value) {
                            builder.null();
                            left.insert(column.name.clone(), plain(value));
                        }
                    }
                }
            }
            for (name, value) in &document.fields {
                if !self.columns.iter().any(|c| &c.name == name) {
                    left.insert(name.clone(), plain(value));
                }
            }
            if left.is_empty() {
                leftovers.append_null();
            } else {
                leftovers.append_value(Json::Object(left).to_string());
            }
        }
        let mut arrays: Vec<ArrayRef> = vec![Arc::new(ids.finish())];
        arrays.extend(builders.into_iter().map(Builder::finish));
        arrays.push(Arc::new(leftovers.finish()));
        RecordBatch::try_new(self.schema.arrow.clone(), arrays)
            .map_err(|e| DriverError::Other(format!("building a batch of documents: {e}")))
    }
}

enum Builder {
    Int(Int64Builder),
    Float(Float64Builder),
    Bool(BooleanBuilder),
    Text(StringBuilder),
    Timestamp(TimestampMicrosecondBuilder),
    Json(StringBuilder),
}

impl Builder {
    fn new(kind: Kind, rows: usize) -> Builder {
        match kind {
            Kind::Int => Builder::Int(Int64Builder::with_capacity(rows)),
            Kind::Float => Builder::Float(Float64Builder::with_capacity(rows)),
            Kind::Bool => Builder::Bool(BooleanBuilder::with_capacity(rows)),
            Kind::Text => Builder::Text(StringBuilder::with_capacity(rows, rows * 16)),
            Kind::Timestamp => Builder::Timestamp(
                TimestampMicrosecondBuilder::with_capacity(rows).with_timezone("UTC"),
            ),
            Kind::Json => Builder::Json(StringBuilder::with_capacity(rows, rows * 32)),
        }
    }

    fn null(&mut self) {
        match self {
            Builder::Int(b) => b.append_null(),
            Builder::Float(b) => b.append_null(),
            Builder::Bool(b) => b.append_null(),
            Builder::Timestamp(b) => b.append_null(),
            Builder::Text(b) | Builder::Json(b) => b.append_null(),
        }
    }

    /// Appends `value` if it fits this column; `false` (and nothing appended) if it does not.
    fn push(&mut self, value: &Json) -> bool {
        if type_name(value) == "null" {
            self.null();
            return true;
        }
        let object = value.as_object();
        let inner = |key: &str| object.and_then(|o| o.get(key));
        match self {
            Builder::Int(b) => match inner("integerValue")
                .and_then(Json::as_str)
                .and_then(|s| s.parse::<i64>().ok())
            {
                Some(n) => b.append_value(n),
                None => return false,
            },
            Builder::Float(b) => match inner("doubleValue").and_then(double) {
                Some(n) => b.append_value(n),
                None => return false,
            },
            Builder::Bool(b) => match inner("booleanValue").and_then(Json::as_bool) {
                Some(v) => b.append_value(v),
                None => return false,
            },
            Builder::Text(b) => match inner("stringValue").and_then(Json::as_str) {
                Some(v) => b.append_value(v),
                None => return false,
            },
            Builder::Timestamp(b) => match inner("timestampValue")
                .and_then(Json::as_str)
                .and_then(micros)
            {
                Some(v) => b.append_value(v),
                // Not a timestamp Firestore writes: kept whole in `…`.
                None => return false,
            },
            Builder::Json(b) => b.append_value(plain(value).to_string()),
        }
        true
    }

    fn finish(self) -> ArrayRef {
        match self {
            Builder::Int(mut b) => Arc::new(b.finish()),
            Builder::Float(mut b) => Arc::new(b.finish()),
            Builder::Bool(mut b) => Arc::new(b.finish()),
            Builder::Timestamp(mut b) => Arc::new(b.finish()),
            Builder::Text(mut b) | Builder::Json(mut b) => Arc::new(b.finish()),
        }
    }
}

/// A double as the REST API writes it: a number, or `"NaN"`, `"Infinity"`, `"-Infinity"`.
fn double(value: &Json) -> Option<f64> {
    match value {
        Json::Number(n) => n.as_f64(),
        Json::String(s) => match s.as_str() {
            "NaN" => Some(f64::NAN),
            "Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            _ => None,
        },
        _ => None,
    }
}

/// Microseconds since 1970 of an RFC 3339 timestamp in UTC, as Firestore writes them
/// (`2024-05-01T12:00:00.123456Z`); `None` for anything else. Nanoseconds are cut to
/// microseconds.
pub fn micros(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    let number = |range: std::ops::Range<usize>| -> Option<i64> {
        let part = b.get(range)?;
        if !part.iter().all(u8::is_ascii_digit) {
            return None;
        }
        std::str::from_utf8(part).ok()?.parse().ok()
    };
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || b[10] != b'T'
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let (year, month, day) = (number(0..4)?, number(5..7)?, number(8..10)?);
    let (hour, minute, second) = (number(11..13)?, number(14..16)?, number(17..19)?);
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    let mut i = 19;
    let mut fraction = 0i64;
    if b.get(i) == Some(&b'.') {
        i += 1;
        let start = i;
        while b.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        let digits = &text[start..i];
        if digits.is_empty() || digits.len() > 9 {
            return None;
        }
        let micro_digits: String = digits
            .chars()
            .chain(std::iter::repeat('0'))
            .take(6)
            .collect();
        fraction = micro_digits.parse().ok()?;
    }
    if &text[i..] != "Z" {
        return None;
    }
    let days = days_from_civil(year, month, day);
    let seconds = days * 86_400 + hour * 3600 + minute * 60 + second;
    seconds.checked_mul(1_000_000)?.checked_add(fraction)
}

/// Days since 1970-01-01 of a date of the proleptic Gregorian calendar (Howard Hinnant's).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month_index = (month + 9) % 12;
    let day_of_year = (153 * month_index + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, Int64Array, StringArray, TimestampMicrosecondArray};

    use super::*;

    const ROOT: &str = "projects/p/databases/(default)/documents";

    fn document(name: &str, fields: Json) -> Document {
        Document::from_rest(
            &json!({"name": format!("{ROOT}/{name}"), "fields": fields}),
            ROOT,
            false,
        )
        .unwrap()
    }

    #[test]
    fn timestamps_are_read_as_firestore_writes_them() {
        assert_eq!(micros("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            micros("2024-05-01T12:00:00.123456789Z"),
            Some(1_714_564_800_123_456)
        );
        assert_eq!(micros("1969-12-31T23:59:59.5Z"), Some(-500_000));
        assert_eq!(micros("2000-02-29T00:00:00Z"), Some(951_782_400_000_000));
        assert_eq!(micros("2024-05-01T12:00:00+02:00"), None);
        assert_eq!(micros("yesterday"), None);
    }

    #[test]
    fn the_first_batch_decides_the_columns_and_the_rest_goes_to_leftovers() {
        let first = vec![
            document(
                "users/alice",
                json!({"age": {"integerValue": "30"}, "name": {"stringValue": "Alice"},
                       "since": {"timestampValue": "2024-05-01T12:00:00Z"},
                       "tags": {"arrayValue": {"values": [{"stringValue": "a"}]}}}),
            ),
            document(
                "users/bob",
                json!({"age": {"nullValue": null}, "name": {"stringValue": "Bob"}}),
            ),
        ];
        let layout = Layout::from_first(&first);
        let names: Vec<_> = layout
            .schema()
            .arrow
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["_id", "age", "name", "since", "tags", "…"]);
        let batch = layout.batch(&first).unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!((ids.value(0), ids.value(1)), ("alice", "bob"));
        let ages = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ages.value(0), 30);
        assert!(ages.is_null(1));
        let since = batch
            .column(3)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(since.value(0), 1_714_564_800_000_000);
        let tags = batch
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(tags.value(0), r#"["a"]"#);

        // A later document: a string where an integer was, and a field never seen.
        let later = vec![document(
            "users/carol",
            json!({"age": {"stringValue": "old"}, "city": {"geoPointValue": {"latitude": 1.5, "longitude": 2.0}}}),
        )];
        let batch = layout.batch(&later).unwrap();
        assert!(batch.column(1).is_null(0));
        let left = batch
            .column(5)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Json>(left.value(0)).unwrap(),
            json!({"age": "old", "city": {"latitude": 1.5, "longitude": 2.0}})
        );
    }

    #[test]
    fn mixed_types_make_a_json_column() {
        let first = vec![
            document("a/1", json!({"v": {"integerValue": "1"}})),
            document("a/2", json!({"v": {"doubleValue": 2.5}})),
        ];
        let layout = Layout::from_first(&first);
        let field = layout.schema().arrow.field(1).clone();
        assert_eq!(
            field.metadata().get("spelaion.logical").map(String::as_str),
            Some("json")
        );
        let batch = layout.batch(&first).unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!((values.value(0), values.value(1)), ("1", "2.5"));
    }

    #[test]
    fn a_collection_group_keeps_the_path_and_another_database_is_refused() {
        let doc = Document::from_rest(
            &json!({"name": format!("{ROOT}/users/alice/orders/o1")}),
            ROOT,
            true,
        )
        .unwrap();
        assert_eq!(doc.id, "users/alice/orders/o1");
        assert!(
            Document::from_rest(
                &json!({"name": "projects/other/databases/(default)/documents/a/b"}),
                ROOT,
                false
            )
            .is_err()
        );
    }
}
