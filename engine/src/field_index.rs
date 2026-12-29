//! Values of one JSON field across a list, kept per tree leaf: a leaf never changes, so its values
//! are read once, whatever versions share it.

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FieldIndexKind {
    /// JSON numbers as `f64`, for ranges. Integers above 2^53 lose
    /// precision, so two such ids can compare equal: index an id as a string.
    Number,
    /// JSON strings, for equality and counts.
    String,
}

/// A field's values in one chunk of items, each with its position there, in
/// value order and then position order. An item without the field, or with a
/// value of another type there, has no entry.
#[derive(Debug)]
pub(crate) enum FieldValues {
    Numbers(Vec<(f64, u16)>),
    Strings(Vec<(Arc<str>, u16)>),
}

/// One field's values in a state, by chunk.
pub(crate) type ChunkValues = Vec<(u64, Arc<FieldValues>)>;

impl FieldValues {
    pub(crate) fn read(items: &[Vec<u8>], pointer: &str, kind: FieldIndexKind) -> Self {
        fn values<T: DeserializeOwned + PartialOrd>(items: &[Vec<u8>], pointer: &str) -> Vec<(T, u16)> {
            let mut values: Vec<(T, u16)> = items
                .iter()
                .enumerate()
                .filter_map(|(at, item)| {
                    let value = at_pointer(std::str::from_utf8(item).ok()?, pointer)?;
                    Some((serde_json::from_str(value).ok()?, at as u16))
                })
                .collect();
            values.sort_by(|a, b| a.partial_cmp(b).expect("no JSON number is NaN"));
            values
        }
        match kind {
            FieldIndexKind::Number => Self::Numbers(values(items, pointer)),
            FieldIndexKind::String => {
                let mut shared: Vec<(Arc<str>, u16)> = Vec::new();
                for (value, at) in values::<String>(items, pointer) {
                    let value = match shared.last() {
                        Some((last, _)) if **last == *value => Arc::clone(last),
                        _ => Arc::from(value),
                    };
                    shared.push((value, at));
                }
                Self::Strings(shared)
            }
        }
    }
}

/// The JSON text at `pointer` (RFC 6901) in the JSON text `item`, found
/// without decoding the values beside it.
fn at_pointer<'a>(item: &'a str, pointer: &str) -> Option<&'a str> {
    let mut value = item.trim_start();
    for token in pointer.split('/').skip(1) {
        let token = token.replace("~1", "/").replace("~0", "~");
        let inner: &RawValue = if value.starts_with('[') {
            // As serde_json reads an array index: digits, with no leading 0.
            if token.starts_with('+') || (token.starts_with('0') && token.len() > 1) {
                return None;
            }
            let items: Vec<&RawValue> = serde_json::from_str(value).ok()?;
            *items.get(token.parse::<usize>().ok()?)?
        } else {
            let mut fields: HashMap<String, &RawValue> = serde_json::from_str(value).ok()?;
            fields.remove(&token)?
        };
        value = inner.get();
    }
    Some(value)
}

fn ordinal(first: u64, at: u16) -> u32 {
    (first + u64::from(at)) as u32
}

/// The part of `values`, which are in order, that is neither `below` the
/// range asked for nor past its end.
fn between<T>(values: &[(T, u16)], below: impl Fn(&T) -> bool, not_above: impl Fn(&T) -> bool) -> &[(T, u16)] {
    let from = values.partition_point(|(value, _)| below(value));
    let to = values.partition_point(|(value, _)| not_above(value));
    values.get(from..to).unwrap_or_default()
}

/// Ordinals of the numbers in `[gte, lte]`, by value and then ordinal, or in
/// exactly the opposite order if `reverse`.
pub(crate) fn in_range(chunks: &[(u64, Arc<FieldValues>)], gte: Option<f64>, lte: Option<f64>, reverse: bool) -> Vec<u32> {
    let (low, high) = (gte.unwrap_or(f64::NEG_INFINITY), lte.unwrap_or(f64::INFINITY));
    let mut found: Vec<(f64, u32)> = Vec::new();
    for (first, values) in chunks {
        if let FieldValues::Numbers(values) = &**values {
            let hits = between(values, |value| *value < low, |value| *value <= high);
            found.extend(hits.iter().map(|&(value, at)| (value, ordinal(*first, at))));
        }
    }
    found.sort_by(|a, b| a.partial_cmp(b).expect("no JSON number is NaN"));
    if reverse {
        found.reverse();
    }
    found.into_iter().map(|(_, ordinal)| ordinal).collect()
}

/// Ordinals of the strings equal to `wanted`, ascending.
pub(crate) fn equal_to(chunks: &[(u64, Arc<FieldValues>)], wanted: &str) -> Vec<u32> {
    let mut found = Vec::new();
    for (first, values) in chunks {
        if let FieldValues::Strings(values) = &**values {
            let hits = between(values, |value| **value < *wanted, |value| **value <= *wanted);
            found.extend(hits.iter().map(|&(_, at)| ordinal(*first, at)));
        }
    }
    found
}

/// The distinct strings, sorted, each with how many items hold it.
pub(crate) fn value_counts(chunks: &[(u64, Arc<FieldValues>)]) -> Vec<(String, u32)> {
    let mut counts: BTreeMap<&str, u32> = BTreeMap::new();
    for (_, values) in chunks {
        if let FieldValues::Strings(values) = &**values {
            let mut rest = &values[..];
            while let Some((value, _)) = rest.first() {
                let same = rest.partition_point(|(other, _)| other <= value);
                *counts.entry(&**value).or_default() += same as u32;
                rest = &rest[same..];
            }
        }
    }
    counts.into_iter().map(|(value, count)| (value.to_string(), count)).collect()
}

pub(crate) fn page(found: Vec<u32>, offset: Option<usize>, limit: Option<usize>) -> Vec<u32> {
    found.into_iter().skip(offset.unwrap_or(0)).take(limit.unwrap_or(usize::MAX)).collect()
}
