//! Kafka's JSON message definitions, read into a model the emitter turns into Rust.
//!
//! The format is described in `crates/lotse-kafka/schema/README.md`; this reads only what the wire format
//! depends on: names, types, `versions`, `nullableVersions`, `flexibleVersions`, `taggedVersions` with `tag`,
//! `default`, `ignorable`, `commonStructs`, and `latestVersionUnstable` for the stable range.

use std::collections::BTreeMap;

use serde_json::Value;

/// A range of versions, empty when `lo > hi`; open-ended ranges end at `i16::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Range {
    pub lo: i16,
    pub hi: i16,
}

impl Range {
    pub const NONE: Range = Range { lo: 0, hi: -1 };

    /// Reads `none`, `N`, `N+` or `A-B`.
    pub fn parse(s: &str) -> Result<Range, String> {
        let num = |t: &str| t.trim().parse::<i16>().map_err(|_| format!("bad version range {s:?}"));
        let s = s.trim();
        if s == "none" {
            Ok(Range::NONE)
        } else if let Some(lo) = s.strip_suffix('+') {
            Ok(Range { lo: num(lo)?, hi: i16::MAX })
        } else if let Some((lo, hi)) = s.split_once('-') {
            Ok(Range { lo: num(lo)?, hi: num(hi)? })
        } else {
            let v = num(s)?;
            Ok(Range { lo: v, hi: v })
        }
    }

    pub fn is_empty(self) -> bool {
        self.lo > self.hi
    }

    pub fn contains(self, v: i16) -> bool {
        self.lo <= v && v <= self.hi
    }

    pub fn intersect(self, o: Range) -> Range {
        Range { lo: self.lo.max(o.lo), hi: self.hi.min(o.hi) }
    }

    pub fn iter(self) -> impl Iterator<Item = i16> {
        self.lo..=self.hi
    }
}

/// A field's type.
#[derive(Debug, Clone, PartialEq)]
pub enum Ty {
    Int8,
    Int16,
    Int32,
    Int64,
    Uint16,
    Float64,
    Bool,
    Uuid,
    Str,
    Bytes,
    Records,
    Struct(String),
    Array(Box<Ty>),
}

impl Ty {
    fn parse(s: &str) -> Result<Ty, String> {
        if let Some(elem) = s.strip_prefix("[]") {
            return Ok(Ty::Array(Box::new(Ty::parse(elem)?)));
        }
        Ok(match s {
            "int8" => Ty::Int8,
            "int16" => Ty::Int16,
            "int32" => Ty::Int32,
            "int64" => Ty::Int64,
            "uint16" => Ty::Uint16,
            "float64" => Ty::Float64,
            "bool" => Ty::Bool,
            "uuid" => Ty::Uuid,
            "string" => Ty::Str,
            "bytes" => Ty::Bytes,
            "records" => Ty::Records,
            s if s.starts_with(|c: char| c.is_ascii_uppercase()) && s.chars().all(|c| c.is_ascii_alphanumeric()) => {
                Ty::Struct(s.to_string())
            }
            s => return Err(format!("unknown type {s:?}")),
        })
    }

    /// The struct this type is or holds, if any.
    pub fn struct_name(&self) -> Option<&str> {
        match self {
            Ty::Struct(n) => Some(n),
            Ty::Array(t) => t.struct_name(),
            _ => None,
        }
    }
}

/// One field of a struct.
#[derive(Debug, Clone)]
pub struct Field {
    pub name: String,
    pub ty: Ty,
    pub versions: Range,
    pub nullable: Range,
    /// The tag and the versions in which the field is tagged.
    pub tag: Option<(u32, Range)>,
    /// The `default` as written, without quotes.
    pub default: Option<String>,
    pub ignorable: bool,
    pub about: String,
}

/// A struct: a message's top level or one nested in it.
#[derive(Debug, Clone)]
pub struct Struct {
    pub name: String,
    pub about: String,
    pub fields: Vec<Field>,
}

/// One request or response.
#[derive(Debug, Clone)]
pub struct Message {
    pub name: String,
    pub api_key: i16,
    pub request: bool,
    /// `validVersions` as written.
    pub valid: Range,
    pub unstable_latest: bool,
    pub listeners: Vec<String>,
    pub flexible: Range,
    pub top: Struct,
    /// The nested structs, in the order they are defined.
    pub nested: Vec<Struct>,
}

/// Removes `//` comments, which Kafka's JSON files have and JSON does not, leaving strings alone.
pub fn strip_comments(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let (mut in_string, mut escaped) = (false, false);
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if in_string {
            out.push(c);
            match (escaped, c) {
                (true, _) => escaped = false,
                (false, '\\') => escaped = true,
                (false, '"') => in_string = false,
                _ => {}
            }
        } else if c == '/' && chars.peek() == Some(&'/') {
            for c in chars.by_ref() {
                if c == '\n' {
                    out.push('\n');
                    break;
                }
            }
        } else {
            if c == '"' {
                in_string = true;
            }
            out.push(c);
        }
    }
    out
}

fn str_of<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key).and_then(Value::as_str).ok_or_else(|| format!("missing {key:?} in {v}"))
}

fn range_of(v: &Value, key: &str) -> Result<Option<Range>, String> {
    v.get(key).map(|r| r.as_str().ok_or_else(|| format!("{key:?} is not a string")).and_then(Range::parse)).transpose()
}

/// Reads one definition file, or `None` for a file that is not a request or a response (headers, data).
pub fn parse_message(text: &str) -> Result<Option<Message>, String> {
    let json: Value = serde_json::from_str(&strip_comments(text)).map_err(|e| e.to_string())?;
    let request = match str_of(&json, "type")? {
        "request" => true,
        "response" => false,
        _ => return Ok(None),
    };
    let name = str_of(&json, "name")?.to_string();
    let api_key = json.get("apiKey").and_then(Value::as_i64).ok_or("missing apiKey")? as i16;
    let valid = range_of(&json, "validVersions")?.ok_or("missing validVersions")?;
    let flexible = range_of(&json, "flexibleVersions")?.unwrap_or(Range::NONE);
    let unstable_latest = json.get("latestVersionUnstable").and_then(Value::as_bool).unwrap_or(false);
    let listeners = json
        .get("listeners")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect())
        .unwrap_or_default();

    let mut common = BTreeMap::new();
    for s in json.get("commonStructs").and_then(Value::as_array).into_iter().flatten() {
        common.insert(str_of(s, "name")?.to_string(), s.clone());
    }
    let mut parser = Parser { common, nested: Vec::new(), defined: BTreeMap::new() };
    // Removed APIs keep a file with `"validVersions": "none"` and no fields.
    let fields = match json.get("fields") {
        Some(list) => parser.fields(list)?,
        None => Vec::new(),
    };
    // A common struct is defined once even when no field references it, as Kafka's generator does.
    let common: Vec<String> = parser.common.keys().cloned().collect();
    for name in common {
        parser.define_common(&name)?;
    }
    let about = format!("Kafka's {name}.");
    Ok(Some(Message {
        top: Struct { name: name.clone(), about, fields },
        name,
        api_key,
        request,
        valid,
        unstable_latest,
        listeners,
        flexible,
        nested: parser.nested,
    }))
}

struct Parser {
    common: BTreeMap<String, Value>,
    nested: Vec<Struct>,
    /// Defined struct names, with whether they came from `commonStructs`.
    defined: BTreeMap<String, bool>,
}

impl Parser {
    fn fields(&mut self, list: &Value) -> Result<Vec<Field>, String> {
        let list = list.as_array().ok_or("fields is not a list")?;
        list.iter().map(|f| self.field(f)).collect()
    }

    fn field(&mut self, f: &Value) -> Result<Field, String> {
        let name = str_of(f, "name")?.to_string();
        let ty = Ty::parse(str_of(f, "type")?)?;
        let versions = range_of(f, "versions")?.ok_or_else(|| format!("{name} has no versions"))?;
        let nullable = range_of(f, "nullableVersions")?.unwrap_or(Range::NONE);
        let tag = match (f.get("tag"), range_of(f, "taggedVersions")?) {
            (Some(t), Some(r)) => Some((t.as_u64().ok_or("tag is not a number")? as u32, r)),
            (None, None) => None,
            _ => return Err(format!("{name} needs both tag and taggedVersions")),
        };
        let default = match f.get("default") {
            None => None,
            Some(Value::String(s)) => Some(s.trim().to_string()),
            Some(v) => Some(v.to_string()),
        };
        let ignorable = f.get("ignorable").and_then(Value::as_bool).unwrap_or(false);
        let about = f.get("about").and_then(Value::as_str).unwrap_or(&name).trim().to_string();
        if let Some(s) = ty.struct_name() {
            let s = s.to_string();
            match f.get("fields") {
                Some(list) => {
                    if self.defined.contains_key(&s) {
                        return Err(format!("struct {s} is defined twice"));
                    }
                    self.defined.insert(s.clone(), false);
                    // Reserve the place before the inner structs, so definitions read top-down.
                    let at = self.nested.len();
                    self.nested.push(Struct { name: s.clone(), about: about.clone(), fields: Vec::new() });
                    let fields = self.fields(list)?;
                    self.nested[at].fields = fields;
                }
                None => self.define_common(&s)?,
            }
        }
        Ok(Field { name, ty, versions, nullable, tag, default, ignorable, about })
    }

    fn define_common(&mut self, name: &str) -> Result<(), String> {
        match self.defined.get(name) {
            Some(true) => return Ok(()),
            Some(false) => return Err(format!("struct {name} is both nested and common")),
            None => {}
        }
        let def = self.common.get(name).cloned().ok_or_else(|| format!("struct {name} is not defined"))?;
        self.defined.insert(name.to_string(), true);
        let about = def.get("about").and_then(Value::as_str).unwrap_or(name).trim().to_string();
        let at = self.nested.len();
        self.nested.push(Struct { name: name.to_string(), about, fields: Vec::new() });
        let fields = self.fields(def.get("fields").ok_or("common struct without fields")?)?;
        self.nested[at].fields = fields;
        Ok(())
    }
}
