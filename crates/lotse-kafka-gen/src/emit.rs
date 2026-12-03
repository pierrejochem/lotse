//! Rust for one message: its structs, their defaults, `Encode` and `Decode`, and samples for the round-trip test.

use std::fmt::Write as _;

use crate::schema::{Field, Message, Range, Struct, Ty};

/// Names the generated code uses unqualified; a Kafka struct of one of these names would shadow it.
const RESERVED: &[&str] =
    &["Bytes", "BytesMut", "Default", "F", "Option", "Result", "Self", "Some", "String", "Vec", "Sample"];

/// A message ready to emit: the model and the versions it covers.
#[derive(Debug)]
pub struct Plan<'a> {
    pub msg: &'a Message,
    /// The stable versions: `validVersions` without the latest when that is marked unstable.
    pub within: Range,
}

/// `ProduceRequest` -> `produce_request`; `TopicID` -> `topic_id`; keywords get `r#`.
pub fn snake(name: &str) -> String {
    let chars: Vec<char> = name.chars().collect();
    let mut out = String::new();
    for (i, &c) in chars.iter().enumerate() {
        if c.is_ascii_uppercase() && i > 0 {
            let prev = chars[i - 1];
            let next_lower = chars.get(i + 1).is_some_and(|n| n.is_ascii_lowercase());
            if prev.is_ascii_lowercase() || prev.is_ascii_digit() || (prev.is_ascii_uppercase() && next_lower) {
                out.push('_');
            }
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

fn ident(name: &str) -> String {
    const KEYWORDS: &[&str] = &[
        "abstract", "as", "async", "await", "become", "box", "break", "const", "continue", "do", "dyn", "else", "enum",
        "extern", "false", "final", "fn", "for", "gen", "if", "impl", "in", "let", "loop", "macro", "match", "mod",
        "move", "mut", "override", "priv", "pub", "ref", "return", "static", "struct", "trait", "true", "try", "type",
        "typeof", "unsafe", "unsized", "use", "virtual", "where", "while", "yield",
    ];
    let s = snake(name);
    if KEYWORDS.contains(&s.as_str()) {
        format!("r#{s}")
    } else if matches!(s.as_str(), "self" | "crate" | "super" | "unknown_tags") {
        format!("{s}_")
    } else {
        s
    }
}

/// When a condition on the version holds, over the versions a message covers.
#[derive(Debug, PartialEq)]
pub enum Cond {
    Always,
    Never,
    When(String),
}

/// The condition that is true exactly for the versions in `within` where `holds` is.
pub fn cond(within: Range, holds: impl Fn(i16) -> bool) -> Cond {
    let yes: Vec<i16> = within.iter().filter(|v| holds(*v)).collect();
    if yes.is_empty() {
        return Cond::Never;
    }
    if yes.len() == within.iter().count() {
        return Cond::Always;
    }
    // Contiguous runs, each as a range.
    let mut runs: Vec<(i16, i16)> = Vec::new();
    for v in yes {
        match runs.last_mut() {
            Some((_, hi)) if *hi + 1 == v => *hi = v,
            _ => runs.push((v, v)),
        }
    }
    if let [(lo, hi)] = runs[..] {
        return Cond::When(match (lo > within.lo, hi < within.hi) {
            (true, true) => format!("({lo}..={hi}).contains(&v)"),
            (true, false) => format!("v >= {lo}"),
            _ => format!("v <= {hi}"),
        });
    }
    let arms: Vec<String> =
        runs.iter().map(|(lo, hi)| if lo == hi { lo.to_string() } else { format!("{lo}..={hi}") }).collect();
    Cond::When(format!("matches!(v, {})", arms.join(" | ")))
}

impl Cond {
    /// `body` guarded by the condition.
    fn guard(&self, body: &str) -> String {
        match self {
            Cond::Always => format!("{body}\n"),
            Cond::Never => String::new(),
            Cond::When(c) => format!("if {c} {{ {body} }}\n"),
        }
    }
}

/// How one field is laid out across the versions a message covers.
struct Layout<'a> {
    f: &'a Field,
    id: String,
    nullable: bool,
    /// Written in place.
    normal: Cond,
    /// Written among the tagged fields.
    tagged: Cond,
    /// In the version at all.
    present: Cond,
    /// Null is allowed: the version lacks the field or allows null (only for nullable types).
    null_ok: Cond,
}

impl<'a> Layout<'a> {
    fn new(f: &'a Field, plan: &Plan) -> Self {
        let within = plan.within;
        let flexible = plan.msg.flexible;
        let tagged_at = |v: i16| f.tag.is_some_and(|(_, r)| r.contains(v)) && flexible.contains(v);
        let present = |v: i16| f.versions.contains(v);
        let nullable = matches!(f.ty, Ty::Records) || within.iter().any(|v| present(v) && f.nullable.contains(v));
        Layout {
            id: ident(&f.name),
            nullable,
            normal: cond(within, |v| present(v) && !tagged_at(v)),
            tagged: cond(within, |v| present(v) && tagged_at(v)),
            present: cond(within, present),
            null_ok: if nullable && !matches!(f.ty, Ty::Records) {
                cond(within, |v| !present(v) || f.nullable.contains(v))
            } else {
                Cond::Always
            },
            f,
        }
    }

    fn rust_type(&self) -> String {
        let base = rust_type(&self.f.ty);
        if self.nullable && !matches!(self.f.ty, Ty::Records) { format!("Option<{base}>") } else { base }
    }

    fn default_expr(&self) -> Result<String, String> {
        let f = self.f;
        let d = f.default.as_deref();
        let null = d == Some("null");
        if null && !self.nullable {
            return Err(format!("{} defaults to null but is not nullable", f.name));
        }
        let int = |min: i128, max: i128| -> Result<String, String> {
            let v = match d {
                None => 0,
                Some(s) => parse_int(s).ok_or_else(|| format!("{}: bad default {s:?}", f.name))?,
            };
            if v < min || v > max {
                return Err(format!("{}: default {v} out of range", f.name));
            }
            Ok(v.to_string())
        };
        let empty_or_null = |empty: &str| -> Result<String, String> {
            match d {
                Some("null") => Ok("None".into()),
                None | Some("") if self.nullable => Ok(format!("Some({empty})")),
                None | Some("") => Ok(empty.to_string()),
                Some(s) => Err(format!("{}: unsupported default {s:?}", f.name)),
            }
        };
        Ok(match &f.ty {
            Ty::Int8 => int(i8::MIN.into(), i8::MAX.into())?,
            Ty::Int16 => int(i16::MIN.into(), i16::MAX.into())?,
            Ty::Int32 => int(i32::MIN.into(), i32::MAX.into())?,
            Ty::Int64 => int(i64::MIN.into(), i64::MAX.into())?,
            Ty::Uint16 => int(0, u16::MAX.into())?,
            Ty::Float64 => {
                let v: f64 = d.map_or(Ok(0.0), str::parse).map_err(|_| format!("{}: bad default", f.name))?;
                format!("{v:?}")
            }
            Ty::Bool => match d {
                None | Some("false") => "false".into(),
                Some("true") => "true".into(),
                Some(s) => return Err(format!("{}: bad default {s:?}", f.name)),
            },
            Ty::Uuid => match d {
                None => "[0; 16]".into(),
                Some(s) => return Err(format!("{}: unsupported uuid default {s:?}", f.name)),
            },
            Ty::Records => match d {
                None | Some("null") => "None".into(),
                Some(s) => return Err(format!("{}: unsupported default {s:?}", f.name)),
            },
            Ty::Str => empty_or_null("String::new()")?,
            Ty::Bytes => empty_or_null("Bytes::new()")?,
            Ty::Array(_) => empty_or_null("Vec::new()")?,
            Ty::Struct(s) => empty_or_null(&format!("{s}::default()"))?,
        })
    }

    /// An expression true when `self.<field>` differs from its default.
    fn differs(&self) -> Result<String, String> {
        let s = format!("self.{}", self.id);
        let d = self.default_expr()?;
        Ok(match d.as_str() {
            "None" => format!("{s}.is_some()"),
            "false" => s,
            "true" => format!("!{s}"),
            "String::new()" | "Bytes::new()" | "Vec::new()" => format!("!{s}.is_empty()"),
            _ => format!("{s} != {d}"),
        })
    }

    /// An expression true when `self.<field>` equals its default.
    fn equals(&self) -> Result<String, String> {
        let s = format!("self.{}", self.id);
        let d = self.default_expr()?;
        Ok(match d.as_str() {
            "None" => format!("{s}.is_none()"),
            "false" => format!("!{s}"),
            "true" => s,
            "String::new()" | "Bytes::new()" | "Vec::new()" => format!("{s}.is_empty()"),
            _ => format!("{s} == {d}"),
        })
    }

    /// A value that differs from the default, for the round-trip test.
    fn sample(&self) -> Result<String, String> {
        let d = self.default_expr()?;
        let base = match &self.f.ty {
            Ty::Int8 | Ty::Int16 | Ty::Int32 | Ty::Int64 | Ty::Uint16 => {
                let v: i128 = d.parse().expect("integer default");
                let max = match self.f.ty {
                    Ty::Int8 => i8::MAX.into(),
                    Ty::Int16 => i16::MAX.into(),
                    Ty::Int32 => i32::MAX.into(),
                    Ty::Int64 => i64::MAX.into(),
                    _ => u16::MAX.into(),
                };
                (if v < max { v + 1 } else { v - 1 }).to_string()
            }
            Ty::Bool => (d != "true").to_string(),
            Ty::Float64 => if d == "1.5" { "2.5" } else { "1.5" }.into(),
            Ty::Records => return Ok("Some(bytes::Bytes::from_static(b\"records\"))".into()),
            ty => sample_of(ty),
        };
        Ok(if self.nullable { format!("Some({base})") } else { base })
    }
}

fn sample_of(ty: &Ty) -> String {
    match ty {
        Ty::Int8 | Ty::Int16 | Ty::Int32 | Ty::Int64 | Ty::Uint16 => "1".into(),
        Ty::Float64 => "1.5".into(),
        Ty::Bool => "true".into(),
        Ty::Uuid => "[1; 16]".into(),
        Ty::Str => "\"x\".to_string()".into(),
        Ty::Bytes => "bytes::Bytes::from_static(b\"x\")".into(),
        Ty::Records => "Some(bytes::Bytes::from_static(b\"records\"))".into(),
        Ty::Struct(_) => "Sample::sample(v)".into(),
        Ty::Array(t) => format!("vec![{}]", sample_of(t)),
    }
}

fn parse_int(s: &str) -> Option<i128> {
    match s.strip_prefix("0x") {
        Some(hex) => i128::from_str_radix(hex, 16).ok(),
        None => s.parse().ok(),
    }
}

fn rust_type(ty: &Ty) -> String {
    match ty {
        Ty::Int8 => "i8".into(),
        Ty::Int16 => "i16".into(),
        Ty::Int32 => "i32".into(),
        Ty::Int64 => "i64".into(),
        Ty::Uint16 => "u16".into(),
        Ty::Float64 => "f64".into(),
        Ty::Bool => "bool".into(),
        Ty::Uuid => "[u8; 16]".into(),
        Ty::Str => "String".into(),
        Ty::Bytes => "Bytes".into(),
        Ty::Records => "Option<Bytes>".into(),
        Ty::Struct(s) => s.clone(),
        Ty::Array(t) => format!("Vec<{}>", rust_type(t)),
    }
}

fn doc(out: &mut String, text: &str) {
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            out.push_str("///\n");
        } else {
            let _ = writeln!(out, "/// {line}");
        }
    }
}

/// The module of one message.
pub fn module(plan: &Plan) -> Result<String, String> {
    let msg = plan.msg;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "//! Kafka's `{}` (API key {}), generated by `lotse-kafka-gen` from Apache Kafka 4.4.0's `{}.json`.\n\
         //! Do not edit: change the generator and run `make kafka-messages`.\n",
        msg.name, msg.api_key, msg.name
    );
    out.push_str("use bytes::Bytes;\n\nuse crate::wire::{self as w, Field as F};\n\n");
    let flex = msg.flexible.lo;
    if msg.flexible.is_empty() {
        out.push_str("/// Whether a version is flexible: none is.\nfn flexible(_v: i16) -> bool {\nfalse\n}\n\n");
    } else {
        let _ = writeln!(out, "/// Whether a version is flexible.\nfn flexible(v: i16) -> bool {{\nv >= {flex}\n}}\n");
    }
    for s in std::iter::once(&msg.top).chain(&msg.nested) {
        if RESERVED.contains(&s.name.as_str()) {
            return Err(format!("{}: struct name {} would shadow a name the generated code uses", msg.name, s.name));
        }
    }
    emit_struct(&mut out, plan, &msg.top, true)?;
    for s in &msg.nested {
        emit_struct(&mut out, plan, s, false)?;
    }
    let names: Vec<&str> = std::iter::once(&msg.top).chain(&msg.nested).map(|s| s.name.as_str()).collect();
    let _ = writeln!(out, "crate::kafka_structs!({});", names.join(", "));
    Ok(out)
}

fn emit_struct(out: &mut String, plan: &Plan, s: &Struct, top: bool) -> Result<(), String> {
    let msg = plan.msg;
    let layouts: Vec<Layout> = s.fields.iter().map(|f| Layout::new(f, plan)).collect();
    let defaults: Vec<String> = layouts.iter().map(Layout::default_expr).collect::<Result<_, _>>()?;
    let derivable = defaults.iter().all(|d| {
        matches!(
            d.as_str(),
            "0" | "false" | "0.0" | "[0; 16]" | "None" | "String::new()" | "Bytes::new()" | "Vec::new()"
        ) || (d.ends_with("::default()") && !d.starts_with("Some("))
    });

    doc(out, &s.about);
    let _ = writeln!(out, "#[derive(Debug, Clone, PartialEq{})]", if derivable { ", Default" } else { "" });
    let _ = writeln!(out, "pub struct {} {{", s.name);
    for l in &layouts {
        doc(out, &l.f.about);
        let _ = writeln!(out, "pub {}: {},", l.id, l.rust_type());
    }
    out.push_str(
        "/// Tagged fields this code does not know, kept as read and written back in flexible versions.\n\
         pub unknown_tags: Vec<(u32, Bytes)>,\n}\n\n",
    );

    if !derivable {
        let _ = writeln!(out, "impl Default for {} {{\nfn default() -> Self {{\nSelf {{", s.name);
        for (l, d) in layouts.iter().zip(&defaults) {
            let _ = writeln!(out, "{}: {d},", l.id);
        }
        out.push_str("unknown_tags: Vec::new(),\n}\n}\n}\n\n");
    }

    if top {
        let _ = writeln!(
            out,
            "impl {name} {{\n\
             /// The API key.\npub const API_KEY: i16 = {key};\n\
             /// The versions Kafka 4.4.0 marks stable, lowest and highest.\npub const VERSIONS: (i16, i16) = ({lo}, {hi});\n\
             /// The first flexible version (`i16::MAX`: none is).\npub const FLEXIBLE_FROM: i16 = {flex};\n}}\n",
            name = s.name,
            key = msg.api_key,
            lo = plan.within.lo,
            hi = plan.within.hi,
            flex = if msg.flexible.is_empty() { i16::MAX } else { msg.flexible.lo },
        );
    }

    // What the generated `Encode` (in `kafka_structs!`) walks: the fields written in place, in order, each
    // with whether the version has it; the known tagged fields that differ from their defaults, in tag order;
    // and the checks of what a version cannot carry.
    let mut tagged: Vec<&Layout> = layouts.iter().filter(|l| l.tagged != Cond::Never).collect();
    tagged.sort_by_key(|l| l.f.tag.expect("tagged").0);
    let normal: Vec<&Layout> = layouts.iter().filter(|l| l.normal != Cond::Never).collect();
    let _ = writeln!(out, "impl {} {{", s.name);
    let v = if normal.iter().all(|l| l.normal == Cond::Always) { "_v" } else { "v" };
    let _ = writeln!(out, "fn fields(&self, {v}: i16) -> [(bool, &dyn F); {}] {{\n[", normal.len());
    for l in &normal {
        let on = match &l.normal {
            Cond::When(c) => c.clone(),
            _ => "true".into(),
        };
        let _ = writeln!(out, "({on}, &self.{}),", l.id);
    }
    out.push_str("]\n}\n");
    if tagged.is_empty() {
        out.push_str("fn tags(&self, _v: i16) -> Vec<(u32, &dyn F)> {\nVec::new()\n}\n");
    } else {
        out.push_str("fn tags(&self, v: i16) -> Vec<(u32, &dyn F)> {\nlet mut t: Vec<(u32, &dyn F)> = Vec::new();\n");
        for l in &tagged {
            let push = format!("t.push(({}, &self.{}));", l.f.tag.expect("tagged").0, l.id);
            let differs = l.differs()?;
            out.push_str(&match &l.tagged {
                Cond::Always => format!("if {differs} {{ {push} }}\n"),
                Cond::When(c) => format!("if {c} && {differs} {{ {push} }}\n"),
                Cond::Never => unreachable!(),
            });
        }
        out.push_str("t\n}\n");
    }
    let mut checks = String::new();
    if top {
        let _ = writeln!(checks, "w::check_encode_version(v, Self::API_KEY, Self::VERSIONS);");
    }
    for l in &layouts {
        let who = format!("{}.{}", s.name, l.f.name);
        if !l.f.ignorable {
            let equals = l.equals()?;
            let _ = match &l.present {
                Cond::Always => Ok(()),
                Cond::Never => writeln!(checks, "w::check_ignorable({equals}, \"{who}\", v);"),
                Cond::When(c) => writeln!(checks, "w::check_ignorable({c} || {equals}, \"{who}\", v);"),
            };
        }
        let _ = match &l.null_ok {
            Cond::Always => Ok(()),
            Cond::Never => writeln!(checks, "w::check_nullable(self.{}.is_some(), \"{who}\", v);", l.id),
            Cond::When(c) => writeln!(checks, "w::check_nullable({c} || self.{}.is_some(), \"{who}\", v);", l.id),
        };
    }
    let v = if checks.is_empty() { "_v" } else { "v" };
    let _ = writeln!(out, "fn check(&self, {v}: i16) {{\n{checks}}}\n}}\n");

    // Decode.
    let _ = writeln!(
        out,
        "impl w::Decode for {} {{\nfn decode(buf: &mut Bytes, v: i16) -> Result<Self, w::WireError> {{",
        s.name
    );
    if top {
        out.push_str("w::check_version(v, Self::API_KEY, Self::VERSIONS)?;\n");
    }
    out.push_str("let flex = flexible(v);\n");
    for (l, d) in layouts.iter().zip(&defaults) {
        let m = if l.tagged == Cond::Never { "" } else { "mut " };
        let _ = match &l.normal {
            Cond::Always => writeln!(out, "let {m}{}: {} = F::get(buf, flex, v)?;", l.id, l.rust_type()),
            Cond::Never => writeln!(out, "let {m}{} = {d};", l.id),
            Cond::When(c) => writeln!(out, "let {m}{} = w::get_or(buf, flex, v, {c}, {d})?;", l.id),
        };
    }
    if tagged.is_empty() {
        out.push_str("let unknown_tags = w::get_tags(buf, flex, |_, _| Ok(false))?;\n");
    } else {
        out.push_str("let unknown_tags = w::get_tags(buf, flex, |tag, b| {\nmatch tag {\n");
        for l in &tagged {
            let tag = l.f.tag.expect("tagged").0;
            let guard = match &l.tagged {
                Cond::When(c) => format!(" if {c}"),
                _ => String::new(),
            };
            let _ = writeln!(out, "{tag}{guard} => {} = F::get(b, true, v)?,", l.id);
        }
        out.push_str("_ => return Ok(false),\n}\nOk(true)\n})?;\n");
    }
    for l in &layouts {
        let what = format!("\"{}.{} is null\"", s.name, l.f.name);
        out.push_str(&match &l.null_ok {
            Cond::Never => format!("w::check_null({}.is_some(), {what})?;\n", l.id),
            Cond::When(c) => format!("w::check_null({c} || {}.is_some(), {what})?;\n", l.id),
            Cond::Always => String::new(),
        });
    }
    let ids: Vec<&str> = layouts.iter().map(|l| l.id.as_str()).collect();
    let fields = if ids.is_empty() { String::new() } else { format!("{}, ", ids.join(", ")) };
    let _ = writeln!(out, "Ok(Self {{ {fields}unknown_tags }})\n}}\n}}\n");
    Ok(())
}

/// The `Sample` implementations of one message's structs, for the round-trip test.
pub fn samples(plan: &Plan) -> Result<String, String> {
    let module = snake(&plan.msg.name);
    let mut out = String::new();
    for s in std::iter::once(&plan.msg.top).chain(&plan.msg.nested) {
        let mut body = String::new();
        for f in &s.fields {
            let l = Layout::new(f, plan);
            let present = cond(plan.within, |v| f.versions.contains(v));
            body.push_str(&present.guard(&format!("x.{} = {};", l.id, l.sample()?)));
        }
        let uses_v = body.contains("v)") || body.contains("v >") || body.contains("v <") || body.contains("(v,");
        let v = if uses_v { "v" } else { "_v" };
        let _ = writeln!(out, "impl Sample for {module}::{} {{\nfn sample({v}: i16) -> Self {{", s.name);
        if body.is_empty() {
            out.push_str("Self::default()\n");
        } else {
            let _ = write!(out, "let mut x = Self::default();\n{body}x\n");
        }
        out.push_str("}\n}\n\n");
    }
    Ok(out)
}
