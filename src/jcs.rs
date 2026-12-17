use serde_json::{Map, Number, Value};
use sha2::{Digest, Sha256};
use std::cmp::Ordering;
use std::collections::HashSet;

use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{EventInput, MAX_JSON_DEPTH, MAX_REQUEST_BYTES, Policy, TargetScope};

/// Parses a JSON payload strictly enforcing AW-08 bounds:
/// - valid UTF-8 (enforced by `&str` / `from_utf8`)
/// - max byte length (`MAX_REQUEST_BYTES`, 64 KiB)
/// - max nesting depth (`MAX_JSON_DEPTH`, 16)
/// - zero duplicate object keys anywhere in the tree
/// - valid UTF-16 surrogate pairs (rejects unpaired surrogates)
/// - finite IEEE-754 numbers only (rejects `NaN`, `Infinity`, and float overflow)
pub fn parse_strict_json_bytes(bytes: &[u8]) -> Result<Value> {
    parse_strict_json_bytes_with_limits(bytes, MAX_REQUEST_BYTES, MAX_JSON_DEPTH)
}

pub fn parse_strict_json_bytes_with_limits(
    bytes: &[u8],
    max_bytes: usize,
    max_depth: usize,
) -> Result<Value> {
    if bytes.len() > max_bytes {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Serialized JSON request exceeds {} byte limit (got {} bytes).",
                max_bytes,
                bytes.len()
            ),
        ));
    }
    let text = std::str::from_utf8(bytes).map_err(|e| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Invalid UTF-8 in JSON payload: {}", e),
        )
    })?;
    parse_strict_json_str_with_limits(text, max_bytes, max_depth)
}

pub fn parse_strict_json_str(input: &str) -> Result<Value> {
    parse_strict_json_str_with_limits(input, MAX_REQUEST_BYTES, MAX_JSON_DEPTH)
}

pub fn parse_strict_json_str_with_limits(
    input: &str,
    max_bytes: usize,
    max_depth: usize,
) -> Result<Value> {
    if input.len() > max_bytes {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Serialized JSON request exceeds {} byte limit (got {} bytes).",
                max_bytes,
                input.len()
            ),
        ));
    }
    let mut parser = StrictJsonParser::new(input, max_depth);
    let value = parser.parse_value(0)?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Unexpected trailing characters in JSON at byte offset {}.",
                parser.pos
            ),
        ));
    }
    Ok(value)
}

/// Computes the maximum container nesting depth of a parsed JSON value (`0` for primitives).
pub fn json_nesting_depth(val: &Value) -> usize {
    match val {
        Value::Object(map) => 1 + map.values().map(json_nesting_depth).max().unwrap_or(0),
        Value::Array(items) => 1 + items.iter().map(json_nesting_depth).max().unwrap_or(0),
        _ => 0,
    }
}

struct StrictJsonParser<'a> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
    max_depth: usize,
}

impl<'a> StrictJsonParser<'a> {
    fn new(src: &'a str, max_depth: usize) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
            max_depth,
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn next_byte(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.pos += 1;
        Some(b)
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn parse_value(&mut self, depth: usize) -> Result<Value> {
        self.skip_ws();
        let b = self.peek().ok_or_else(|| {
            ApiError::new(ErrorCode::InvalidPayload, "Unexpected end of JSON input.")
        })?;
        match b {
            b'{' => self.parse_object(depth + 1),
            b'[' => self.parse_array(depth + 1),
            b'"' => Ok(Value::String(self.parse_string()?)),
            b't' => self.parse_literal(b"true", Value::Bool(true)),
            b'f' => self.parse_literal(b"false", Value::Bool(false)),
            b'n' => self.parse_literal(b"null", Value::Null),
            b'-' | b'0'..=b'9' => self.parse_number(),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!("Unexpected byte 0x{:02x} at offset {}.", b, self.pos),
            )),
        }
    }

    fn parse_literal(&mut self, expected: &[u8], val: Value) -> Result<Value> {
        if self.bytes.get(self.pos..self.pos + expected.len()) == Some(expected) {
            self.pos += expected.len();
            Ok(val)
        } else {
            Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!("Invalid JSON token at byte offset {}.", self.pos),
            ))
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<Value> {
        if depth > self.max_depth {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!("JSON nesting depth exceeds maximum of {}.", self.max_depth),
            ));
        }
        self.pos += 1; // consume '{'
        self.skip_ws();
        let mut map = Map::new();
        let mut seen = HashSet::new();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(Value::Object(map));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!("Expected object key string at byte offset {}.", self.pos),
                ));
            }
            let key = self.parse_string()?;
            if !seen.insert(key.clone()) {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!(
                        "Duplicate JSON object key '{}' rejected.",
                        crate::validate::sanitize_for_display(&key)
                    ),
                ));
            }
            self.skip_ws();
            if self.next_byte() != Some(b':') {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!("Expected ':' after object key at byte offset {}.", self.pos),
                ));
            }
            let val = self.parse_value(depth)?;
            map.insert(key, val);
            self.skip_ws();
            match self.next_byte() {
                Some(b',') => continue,
                Some(b'}') => return Ok(Value::Object(map)),
                _ => {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        format!(
                            "Expected ',' or '}}' in object at byte offset {}.",
                            self.pos
                        ),
                    ));
                }
            }
        }
    }

    fn parse_array(&mut self, depth: usize) -> Result<Value> {
        if depth > self.max_depth {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!("JSON nesting depth exceeds maximum of {}.", self.max_depth),
            ));
        }
        self.pos += 1; // consume '['
        self.skip_ws();
        let mut items = Vec::new();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(Value::Array(items));
        }
        loop {
            let val = self.parse_value(depth)?;
            items.push(val);
            self.skip_ws();
            match self.next_byte() {
                Some(b',') => continue,
                Some(b']') => return Ok(Value::Array(items)),
                _ => {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        format!("Expected ',' or ']' in array at byte offset {}.", self.pos),
                    ));
                }
            }
        }
    }

    fn parse_string(&mut self) -> Result<String> {
        if self.next_byte() != Some(b'"') {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                "Expected opening quote for JSON string.",
            ));
        }
        let mut out = String::new();
        let mut chunk_start = self.pos;
        while let Some(b) = self.peek() {
            match b {
                b'"' => {
                    out.push_str(&self.src[chunk_start..self.pos]);
                    self.pos += 1;
                    return Ok(out);
                }
                b'\\' => {
                    out.push_str(&self.src[chunk_start..self.pos]);
                    self.pos += 1;
                    let esc = self.next_byte().ok_or_else(|| {
                        ApiError::new(
                            ErrorCode::InvalidPayload,
                            "Unterminated escape sequence in JSON string.",
                        )
                    })?;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let code1 = self.parse_hex4()?;
                            if (0xD800..=0xDBFF).contains(&code1) {
                                if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                    return Err(ApiError::new(
                                        ErrorCode::InvalidPayload,
                                        "Unpaired high UTF-16 surrogate in JSON string.",
                                    ));
                                }
                                self.pos += 2;
                                let code2 = self.parse_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&code2) {
                                    return Err(ApiError::new(
                                        ErrorCode::InvalidPayload,
                                        "Invalid low UTF-16 surrogate in JSON string.",
                                    ));
                                }
                                let cp = 0x10000
                                    + (((code1 as u32 - 0xD800) << 10) | (code2 as u32 - 0xDC00));
                                let ch = char::from_u32(cp).ok_or_else(|| {
                                    ApiError::new(
                                        ErrorCode::InvalidPayload,
                                        "Invalid Unicode scalar value from surrogate pair.",
                                    )
                                })?;
                                out.push(ch);
                            } else if (0xDC00..=0xDFFF).contains(&code1) {
                                return Err(ApiError::new(
                                    ErrorCode::InvalidPayload,
                                    "Unpaired low UTF-16 surrogate in JSON string.",
                                ));
                            } else {
                                let ch = char::from_u32(code1 as u32).ok_or_else(|| {
                                    ApiError::new(
                                        ErrorCode::InvalidPayload,
                                        "Invalid Unicode escape in JSON string.",
                                    )
                                })?;
                                out.push(ch);
                            }
                        }
                        _ => {
                            return Err(ApiError::new(
                                ErrorCode::InvalidPayload,
                                format!(
                                    "Invalid escape character '\\{}' in JSON string.",
                                    esc as char
                                ),
                            ));
                        }
                    }
                    chunk_start = self.pos;
                }
                0x00..=0x1F => {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        format!("Unescaped control character 0x{:02x} in JSON string.", b),
                    ));
                }
                _ => {
                    self.pos += 1;
                }
            }
        }
        Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Unterminated JSON string.",
        ))
    }

    fn parse_hex4(&mut self) -> Result<u16> {
        let slice = self.bytes.get(self.pos..self.pos + 4).ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidPayload,
                "Truncated \\uXXXX escape in JSON string.",
            )
        })?;
        self.pos += 4;
        let s = std::str::from_utf8(slice).map_err(|_| {
            ApiError::new(
                ErrorCode::InvalidPayload,
                "Invalid UTF-8 in \\uXXXX escape.",
            )
        })?;
        u16::from_str_radix(s, 16).map_err(|_| {
            ApiError::new(
                ErrorCode::InvalidPayload,
                format!("Invalid hex digits '{}' in \\uXXXX escape.", s),
            )
        })
    }

    fn parse_number(&mut self) -> Result<Value> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        "Leading zeros are not permitted in JSON numbers.",
                    ));
                }
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!("Invalid JSON number at byte offset {}.", start),
                ));
            }
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    "Expected digit after decimal point in JSON number.",
                ));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    "Expected digit in JSON number exponent.",
                ));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        let raw = &self.src[start..self.pos];
        if !is_float {
            if let Ok(u) = raw.parse::<u64>() {
                return Ok(Value::Number(Number::from(u)));
            }
            if let Ok(i) = raw.parse::<i64>() {
                return Ok(Value::Number(Number::from(i)));
            }
        }
        let f: f64 = raw.parse().map_err(|_| {
            ApiError::new(
                ErrorCode::InvalidPayload,
                format!("Invalid JSON number '{}'.", raw),
            )
        })?;
        if !f.is_finite() {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!("Non-finite JSON number '{}' rejected.", raw),
            ));
        }
        let num = Number::from_f64(f).ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidPayload,
                format!("Non-finite JSON number '{}' rejected.", raw),
            )
        })?;
        Ok(Value::Number(num))
    }
}

/// RFC 8785 §3.2.3 key comparison by UTF-16 code unit order.
fn cmp_utf16(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// Serializes any JSON value into RFC 8785 (JCS) compact UTF-8 JSON.
pub fn canonicalize_jcs(value: &Value) -> Result<String> {
    let mut out = String::new();
    write_jcs(value, &mut out)?;
    Ok(out)
}

fn write_jcs(value: &Value, out: &mut String) -> Result<()> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(n) => write_jcs_number(n, out)?,
        Value::String(s) => write_jcs_string(s, out),
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_jcs(item, out)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut entries: Vec<(&str, &Value)> =
                map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            entries.sort_by(|(a, _), (b, _)| cmp_utf16(a, b));
            out.push('{');
            for (idx, (k, v)) in entries.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_jcs_string(k, out);
                out.push(':');
                write_jcs(v, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

/// RFC 8785 §3.2.2.3: ECMAScript `Number.prototype.toString()` over IEEE-754 double.
fn write_jcs_number(n: &Number, out: &mut String) -> Result<()> {
    let f = n.as_f64().ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "Number cannot be represented as finite IEEE-754 double for RFC 8785.",
        )
    })?;
    if !f.is_finite() {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Non-finite number rejected during RFC 8785 canonicalization.",
        ));
    }
    if f == 0.0 {
        // Handles both +0.0 and -0.0 per RFC 8785 §3.2.2.3
        out.push('0');
        return Ok(());
    }
    let mut buf = ryu_js::Buffer::new();
    out.push_str(buf.format_finite(f));
    Ok(())
}

/// RFC 8785 §3.2.2.2 minimal UTF-8 string escaping.
fn write_jcs_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{0009}' => out.push_str("\\t"),
            '\u{000A}' => out.push_str("\\n"),
            '\u{000C}' => out.push_str("\\f"),
            '\u{000D}' => out.push_str("\\r"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
    for b in digest {
        hex.push_str(&format!("{:02x}", b));
    }
    hex
}

/// Constructs the immutable semantic publish object per `docs/protocol.md` §4.2,
/// serializes it with RFC 8785 (JCS), and returns `(canonical_json, lowercase_hex_sha256)`.
pub fn canonical_publish_digest(
    event: &EventInput,
    requested_policy: Policy,
    target_scope: &TargetScope,
) -> Result<(String, String)> {
    let mut event_obj = Map::new();
    event_obj.insert("details".into(), Value::Object(event.details.clone()));
    event_obj.insert("kind".into(), Value::String(event.kind.clone()));
    event_obj.insert(
        "occurred_at".into(),
        Value::String(event.occurred_at.clone()),
    );
    event_obj.insert(
        "subject_ref".into(),
        Value::String(event.subject_ref.clone()),
    );
    event_obj.insert("summary".into(), Value::String(event.summary.clone()));

    let mut semantic = Map::new();
    semantic.insert("event".into(), Value::Object(event_obj));
    semantic.insert(
        "requested_policy".into(),
        Value::String(requested_policy.as_str().into()),
    );
    semantic.insert("target_scope".into(), target_scope.to_jcs_value());

    let canonical = canonicalize_jcs(&Value::Object(semantic))?;
    let hash = sha256_hex(canonical.as_bytes());
    Ok((canonical, hash))
}
