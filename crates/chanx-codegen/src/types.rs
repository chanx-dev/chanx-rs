//! Schemas to Rust types: messages, payload structs, enums and aliases.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use serde_json::Value;

use crate::document::{Schema, last_segment};
use crate::naming::{field_name, snake, type_name, variant_name};
use crate::{Error, Generator, HEADER, doc_comment, fail};

#[derive(Clone, PartialEq)]
enum Ty {
    String,
    Int,
    Float,
    Bool,
    Any,
    Vec(Box<Ty>),
    Map(Box<Ty>),
    Option(Box<Ty>),
    Boxed(Box<Ty>),
    Named(String),
}

impl Ty {
    fn render(&self) -> String {
        match self {
            Self::String => "String".to_string(),
            Self::Int => "i64".to_string(),
            Self::Float => "f64".to_string(),
            Self::Bool => "bool".to_string(),
            Self::Any => "serde_json::Value".to_string(),
            Self::Vec(item) => format!("Vec<{}>", item.render()),
            Self::Map(value) => format!("std::collections::BTreeMap<String, {}>", value.render()),
            Self::Option(inner) => format!("Option<{}>", inner.render()),
            Self::Boxed(inner) => format!("Box<{}>", inner.render()),
            Self::Named(name) => name.clone(),
        }
    }

    fn scalar(name: &str) -> Self {
        match name {
            "string" => Self::String,
            "integer" => Self::Int,
            "number" => Self::Float,
            "boolean" => Self::Bool,
            _ => Self::Any,
        }
    }

    fn nullable(self) -> Self {
        match self {
            Self::Any | Self::Option(_) => self,
            other => Self::Option(Box::new(other)),
        }
    }

    /// The struct this type holds inline, which is what makes a type recursive.
    fn inline_mut(&mut self) -> Option<&mut Ty> {
        match self {
            Self::Option(inner) => inner.inline_mut(),
            Self::Named(_) => Some(self),
            _ => None,
        }
    }
}

enum Item {
    Message {
        name: String,
        schema_name: String,
        doc: String,
        action: String,
        payload: Option<Ty>,
    },
    Struct {
        name: String,
        doc: String,
        fields: Vec<Field>,
    },
    Enum {
        name: String,
        doc: String,
        variants: Vec<(String, String)>,
    },
    Alias {
        name: String,
        doc: String,
        ty: Ty,
    },
}

struct Field {
    name: String,
    doc: String,
    ty: Ty,
    serde: Vec<String>,
    /// A function serde calls for the field's default: its name and body.
    default: Option<(String, String)>,
}

/// A default as Rust source; `zero` when it is what `Default::default()` gives.
struct DefaultValue {
    expr: String,
    zero: bool,
}

#[derive(Default)]
pub(crate) struct Types {
    items: Vec<Item>,
    /// Inline objects lifted to named types, emitted after the schemas.
    lifted: Vec<(String, Schema)>,
    /// The variants of every string enum, by type name.
    enums: BTreeMap<String, Vec<(String, String)>>,
}

fn string_enum(schema: &Schema) -> bool {
    !schema.values.is_empty() && schema.values.iter().all(Value::is_string)
}

impl Generator<'_> {
    pub(crate) fn emit_messages(&mut self) -> Result<String, Error> {
        let doc = self.doc;
        for (name, schema) in &doc.components.schemas {
            if string_enum(schema) {
                let variants = enum_variants(name, schema)?;
                self.types.enums.insert(type_name(name), variants);
            }
        }
        for (name, schema) in &doc.components.schemas {
            let item = if schema.action().is_some() {
                self.message(name, schema)?
            } else {
                self.named(type_name(name), schema)?
            };
            self.types.items.push(item);
        }
        let mut next = 0;
        while next < self.types.lifted.len() {
            let (name, schema) = self.types.lifted[next].clone();
            let item = self.named(name, &schema)?;
            self.types.items.push(item);
            next += 1;
        }
        box_recursion(&mut self.types.items);

        let mut out = HEADER.to_string();
        for item in &self.types.items {
            out.push('\n');
            render(&mut out, item);
        }
        Ok(out)
    }

    fn message(&mut self, schema_name: &str, schema: &Schema) -> Result<Item, Error> {
        let Some(Value::String(action)) = schema.action() else {
            return fail(format!("{schema_name}: action is not a string"));
        };
        let name = type_name(schema_name);
        let payload = match schema.property("payload") {
            Some(payload) if !payload.is_null() => {
                let ty = self.ty(payload, &name, "payload")?;
                let required = schema.required.iter().any(|key| key == "payload");
                Some(if required {
                    ty
                } else {
                    Ty::Option(Box::new(strip_option(ty)))
                })
            }
            _ => None,
        };
        Ok(Item::Message {
            name,
            schema_name: schema_name.to_string(),
            doc: schema.description.clone().unwrap_or_default(),
            action: action.clone(),
            payload,
        })
    }

    fn named(&mut self, name: String, schema: &Schema) -> Result<Item, Error> {
        let doc = schema.description.clone().unwrap_or_default();
        if let Some(variants) = self.types.enums.get(&name)
            && string_enum(schema)
        {
            return Ok(Item::Enum {
                name,
                doc,
                variants: variants.clone(),
            });
        }
        if !schema.is_object() {
            let ty = self.ty(schema, &name, "")?;
            return Ok(Item::Alias { name, doc, ty });
        }
        let mut fields = Vec::new();
        let mut seen = BTreeSet::new();
        for (key, property) in &schema.properties {
            let field = self.field(&name, key, property, schema.required.contains(key))?;
            if !seen.insert(field.name.clone()) {
                return fail(format!(
                    "{name}: two properties would both be the field {}",
                    field.name
                ));
            }
            fields.push(field);
        }
        Ok(Item::Struct { name, doc, fields })
    }

    fn field(&mut self, owner: &str, key: &str, schema: &Schema, required: bool) -> Result<Field, Error> {
        let name = field_name(key);
        let mut ty = self.ty(schema, owner, key)?;
        let mut serde = Vec::new();
        let mut default = None;
        if name.trim_start_matches("r#") != key {
            serde.push(format!("rename = {key:?}"));
        }
        if !required {
            let value = schema
                .default
                .as_ref()
                .and_then(|value| self.default_value(&ty, value));
            match value {
                Some(DefaultValue { zero: true, .. }) => serde.push("default".to_string()),
                Some(DefaultValue { expr, .. }) => {
                    let function = format!("default_{}_{}", snake(owner), snake(key));
                    self.claim(&function, &format!("the default of {owner}.{key}"))?;
                    serde.push(format!("default = {function:?}"));
                    default = Some((function, expr));
                }
                None => {
                    ty = ty.nullable();
                    let absent = if ty == Ty::Any {
                        "serde_json::Value::is_null"
                    } else {
                        "Option::is_none"
                    };
                    serde.push("default".to_string());
                    serde.push(format!("skip_serializing_if = {absent:?}"));
                }
            }
        }
        Ok(Field {
            name,
            doc: schema.description.clone().unwrap_or_default(),
            ty,
            serde,
            default,
        })
    }

    fn ty(&mut self, schema: &Schema, owner: &str, field: &str) -> Result<Ty, Error> {
        if let Some(reference) = &schema.reference {
            let name = last_segment(reference);
            if !self.doc.components.schemas.contains_key(name) {
                return fail(format!("{owner}.{field}: unknown $ref {reference}"));
            }
            return Ok(Ty::Named(type_name(name)));
        }
        if !schema.any_of.is_empty() || !schema.one_of.is_empty() {
            let mut types = Vec::new();
            let mut nullable = false;
            for member in schema.any_of.iter().chain(&schema.one_of) {
                if member.is_null() {
                    nullable = true;
                    continue;
                }
                let ty = self.ty(member, owner, field)?;
                if !types.contains(&ty) {
                    types.push(ty);
                }
            }
            return Ok(match (types.pop(), types.is_empty()) {
                (Some(only), true) if nullable => only.nullable(),
                (Some(only), true) => only,
                _ => Ty::Any,
            });
        }
        if let [only] = schema.all_of.as_slice() {
            return self.ty(only, owner, field);
        }
        if !schema.values.is_empty() || schema.constant.is_some() {
            return Ok(match schema.types.as_slice() {
                [only] => Ty::scalar(only),
                _ => Ty::Any,
            });
        }
        if schema.types.len() > 1 {
            let named: Vec<&String> = schema.types.iter().filter(|t| *t != "null").collect();
            let [only] = named.as_slice() else {
                return Ok(Ty::Any);
            };
            let single = Schema {
                types: vec![only.to_string()],
                ..schema.clone()
            };
            let ty = self.ty(&single, owner, field)?;
            return Ok(if named.len() < schema.types.len() {
                ty.nullable()
            } else {
                ty
            });
        }
        Ok(match schema.types.first().map(String::as_str) {
            None | Some("object") if !schema.properties.is_empty() => self.lift(schema, owner, field),
            None => Ty::Any,
            Some("array") => Ty::Vec(Box::new(match &schema.items {
                Some(items) => self.ty(items, owner, field)?,
                None => Ty::Any,
            })),
            Some("object") => Ty::Map(Box::new(match &schema.additional_properties {
                Some(values) => self.ty(values, owner, field)?,
                None => Ty::Any,
            })),
            Some(scalar) => Ty::scalar(scalar),
        })
    }

    /// Names an inline object after its owner and field.
    fn lift(&mut self, schema: &Schema, owner: &str, field: &str) -> Ty {
        let base = format!("{owner}{}", type_name(field));
        let mut name = base.clone();
        let mut n = 2;
        while self.names.contains_key(&name) {
            name = format!("{base}{n}");
            n += 1;
        }
        self.names
            .insert(name.clone(), format!("an inline object of {owner}"));
        self.types.lifted.push((name.clone(), schema.clone()));
        Ty::Named(name)
    }

    fn default_value(&self, ty: &Ty, value: &Value) -> Option<DefaultValue> {
        let (expr, zero) = match (ty, value) {
            (_, Value::Null) => return None,
            (Ty::String, Value::String(s)) => (format!("{s:?}.to_string()"), s.is_empty()),
            (Ty::Int, Value::Number(n)) => {
                let n = n.as_i64()?;
                (n.to_string(), n == 0)
            }
            (Ty::Float, Value::Number(n)) => {
                let n = n.as_f64()?;
                (format!("{n:?}"), n == 0.0)
            }
            (Ty::Bool, Value::Bool(b)) => (b.to_string(), !b),
            (Ty::Vec(item), Value::Array(values)) => {
                let items: Option<Vec<String>> = values
                    .iter()
                    .map(|v| self.default_value(item, v).map(|d| d.expr))
                    .collect();
                (format!("vec![{}]", items?.join(", ")), values.is_empty())
            }
            (Ty::Map(_), Value::Object(map)) if map.is_empty() => (String::new(), true),
            (Ty::Option(inner), value) => {
                (format!("Some({})", self.default_value(inner, value)?.expr), false)
            }
            (Ty::Named(name), Value::String(s)) => {
                let (variant, _) = self.types.enums.get(name)?.iter().find(|(_, value)| value == s)?;
                (format!("{name}::{variant}"), false)
            }
            _ => return None,
        };
        Some(DefaultValue { expr, zero })
    }
}

fn strip_option(ty: Ty) -> Ty {
    match ty {
        Ty::Option(inner) => *inner,
        other => other,
    }
}

fn enum_variants(name: &str, schema: &Schema) -> Result<Vec<(String, String)>, Error> {
    let mut variants: Vec<(String, String)> = Vec::new();
    for value in schema.values.iter().filter_map(Value::as_str) {
        let variant = variant_name(value);
        if let Some((_, other)) = variants.iter().find(|(taken, _)| *taken == variant) {
            return fail(format!(
                "{name}: the values {other:?} and {value:?} would both be the variant {variant}"
            ));
        }
        variants.push((variant, value.to_string()));
    }
    Ok(variants)
}

/// Boxes the fields that would make a struct contain itself.
fn box_recursion(items: &mut [Item]) {
    let mut holds: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for item in items.iter_mut() {
        if let Item::Struct { name, fields, .. } = item {
            let inline = fields.iter_mut().filter_map(|field| match field.ty.inline_mut() {
                Some(Ty::Named(held)) => Some(held.clone()),
                _ => None,
            });
            holds.insert(name.clone(), inline.collect());
        }
    }
    let reaches = |from: &str, to: &str| {
        let mut seen = BTreeSet::new();
        let mut stack = vec![from.to_string()];
        while let Some(name) = stack.pop() {
            if name == to {
                return true;
            }
            if seen.insert(name.clone()) {
                stack.extend(holds.get(&name).into_iter().flatten().cloned());
            }
        }
        false
    };
    for item in items.iter_mut() {
        let Item::Struct { name, fields, .. } = item else {
            continue;
        };
        for field in fields {
            if let Some(held) = field.ty.inline_mut()
                && let Ty::Named(target) = held
                && holds.contains_key(target.as_str())
                && reaches(target, name)
            {
                *held = Ty::Boxed(Box::new(held.clone()));
            }
        }
    }
}

fn render(out: &mut String, item: &Item) {
    match item {
        Item::Message {
            name,
            schema_name,
            doc,
            action,
            payload,
        } => {
            doc_comment(out, doc, "");
            out.push_str("#[derive(Debug, Clone, PartialEq, chanx::Message)]\n");
            let rename = if name == schema_name {
                String::new()
            } else {
                format!(", name = {schema_name:?}")
            };
            let _ = writeln!(out, "#[message(action = {action:?}{rename})]");
            match payload {
                Some(ty) => {
                    let _ = writeln!(out, "pub struct {name} {{\n    pub payload: {},\n}}", ty.render());
                }
                None => {
                    let _ = writeln!(out, "pub struct {name};");
                }
            }
        }
        Item::Struct { name, doc, fields } => {
            doc_comment(out, doc, "");
            out.push_str("#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]\n");
            let _ = writeln!(out, "pub struct {name} {{");
            for field in fields {
                doc_comment(out, &field.doc, "    ");
                if !field.serde.is_empty() {
                    let _ = writeln!(out, "    #[serde({})]", field.serde.join(", "));
                }
                let _ = writeln!(out, "    pub {}: {},", field.name, field.ty.render());
            }
            out.push_str("}\n");
            for field in fields {
                if let Some((function, expr)) = &field.default {
                    let _ = writeln!(
                        out,
                        "\nfn {function}() -> {} {{\n    {expr}\n}}",
                        field.ty.render()
                    );
                }
            }
        }
        Item::Enum { name, doc, variants } => {
            doc_comment(out, doc, "");
            out.push_str(
                "#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]\n",
            );
            let _ = writeln!(out, "pub enum {name} {{");
            for (variant, value) in variants {
                if variant != value {
                    let _ = writeln!(out, "    #[serde(rename = {value:?})]");
                }
                let _ = writeln!(out, "    {variant},");
            }
            out.push_str("}\n");
        }
        Item::Alias { name, doc, ty } => {
            doc_comment(out, doc, "");
            let _ = writeln!(out, "pub type {name} = {};", ty.render());
        }
    }
}
