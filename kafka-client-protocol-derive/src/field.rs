// src/field.rs
use crate::version_range::VersionRange;
use syn::{Field, GenericArgument, Ident, PathArguments, Type};

/// Wire-format classification of the inner type of an `Option<T>` field.
///
/// Kafka's nullable wire formats differ by field type: nullable string/bytes/array
/// each have their own length-prefix convention; nullable structs in flexible
/// versions use a presence marker; and the `Message` impl for `Option<T>` is
/// only a self-describing nullable message body wrapper. When derive generates
/// encode/decode/size, it must pick the same wire format from this
/// classification so the three stay strictly symmetric.
#[derive(Debug, Clone)]
pub enum OptionInner {
    /// `Option<Vec<T>>`, where the element type is `T`.
    Vec(Type),
    /// `Option<String>`.
    String,
    /// `Option<Bytes>`.
    Bytes,
    /// `Option<T>` marked with `encoded_as_bytes` (e.g. `Option<RecordBatch>`).
    EncodedAsBytes(Type),
    /// `Option<Struct>`: flexible versions use a single-byte marker for Kafka
    /// compact nullable structs (negative = null, non-negative = present; Kafka
    /// writes -1 / 1).
    Struct(Type),
    /// Other types (scalars, Uuid, etc.): use the `Option<T>` "nullable message
    /// body" envelope.
    Scalar(Type),
}

/// Field information
#[derive(Debug, Clone)]
pub struct FieldInfo {
    /// Field name
    pub name: Ident,
    /// Rust type
    pub ty: Type,
    /// Version range
    pub versions: VersionRange,
    /// Nullable version range
    pub nullable_versions: Option<VersionRange>,
    /// Tag number of a tagged field
    pub tag: Option<u32>,
    /// Version range in which the field is tagged
    pub tagged_versions: Option<VersionRange>,
    /// Whether the field is ignorable. Parsed for Kafka JSON schema
    /// compatibility; not consumed by the current generator.
    #[allow(dead_code)]
    pub ignorable: bool,
    /// Custom default value
    pub default: Option<String>,
    /// Whether the field is used as a map key. Parsed for Kafka JSON schema
    /// compatibility; not consumed by the current generator.
    #[allow(dead_code)]
    pub map_key: bool,
    /// Field description. Parsed for Kafka JSON schema compatibility; not
    /// consumed by the current generator.
    #[allow(dead_code)]
    pub about: Option<String>,
    /// The field is bytes on the wire but maps to a struct (e.g.
    /// records: Option<RecordBatch>)
    pub encoded_as_bytes: bool,
}

impl FieldInfo {
    /// Parse from a syn::Field
    pub fn from_field(field: &Field) -> syn::Result<Self> {
        let name = field.ident.clone().expect(
            "named field must have an ident: derive(KafkaMessage) only supports structs with named fields",
        );
        let ty = field.ty.clone();

        let mut state = FieldParseState::default();

        for attr in &field.attrs {
            if attr.path().is_ident("kafka") {
                parse_kafka_attr(attr, &mut state)?;
            }
        }

        // Validate and canonicalise the default expression against the field
        // type before generating any code. A malformed value is a compile
        // error instead of silently becoming the type's zero value.
        let default = match state.default_expr {
            Some(expr) => Some(parse_default_expr(&expr, &ty)?),
            None => None,
        };

        Ok(Self {
            name,
            ty,
            versions: state.versions,
            nullable_versions: state.nullable_versions,
            tag: state.tag,
            tagged_versions: state.tagged_versions,
            ignorable: state.ignorable,
            default,
            map_key: state.map_key,
            about: state.about,
            encoded_as_bytes: state.encoded_as_bytes,
        })
    }

    /// Check whether the type is Option<T>
    pub fn is_option(&self) -> bool {
        Self::is_option_type(&self.ty)
    }

    /// Check whether the type is Vec<T>
    pub fn is_vec(&self) -> bool {
        Self::is_vec_type(&self.ty)
    }

    /// Check whether the type is String
    pub fn is_string(&self) -> bool {
        Self::wire_type_name(&self.ty) == "String"
    }

    /// Check whether the type is Bytes
    pub fn is_bytes(&self) -> bool {
        Self::wire_type_name(&self.ty) == "Bytes"
    }

    /// Check whether the type is bool
    pub fn is_bool(&self) -> bool {
        Self::wire_type_name(&self.ty) == "bool"
    }

    /// Check whether the type is an integer type
    pub fn is_integer(&self) -> bool {
        let s = Self::wire_type_name(&self.ty);
        matches!(
            s.as_str(),
            "i8" | "i16" | "i32" | "i64" | "u8" | "u16" | "u32" | "u64"
        )
    }

    /// Check whether the type is a float type
    pub fn is_float(&self) -> bool {
        Self::wire_type_name(&self.ty) == "f64"
    }

    /// Check whether the type is a UUID
    pub fn is_uuid(&self) -> bool {
        Self::wire_type_name(&self.ty) == "Uuid"
    }

    // ============ Static helper methods ============

    /// Last path segment of a `Type::Path` (`Option<T>`, `std::option::Option<T>`
    /// and `core::option::Option<T>` all yield the `Option` segment).
    fn last_segment(ty: &Type) -> Option<&syn::PathSegment> {
        match ty {
            Type::Path(type_path) => type_path.path.segments.last(),
            _ => None,
        }
    }

    /// Wire-level type name, independent of how the type was imported/qualified.
    ///
    /// `bytes::Bytes` -> `Bytes`, `std::string::String` -> `String`,
    /// `std::primitive::i32` -> `i32`, `Vec<T>`/`Option<T>` -> `Vec`/`Option`.
    /// Non-path types fall back to their compact token string.
    pub(crate) fn wire_type_name(ty: &Type) -> String {
        if let Some(segment) = Self::last_segment(ty) {
            return segment.ident.to_string();
        }
        quote::ToTokens::to_token_stream(ty)
            .to_string()
            .replace(' ', "")
    }

    /// Check whether the type is Option<T>
    pub fn is_option_type(ty: &Type) -> bool {
        Self::last_segment(ty).is_some_and(|segment| segment.ident == "Option")
    }

    /// Check whether the type is Vec<T>
    pub fn is_vec_type(ty: &Type) -> bool {
        Self::last_segment(ty).is_some_and(|segment| segment.ident == "Vec")
    }

    /// Extract the inner type from Option<T>
    pub fn extract_option_inner(ty: &Type) -> Option<Type> {
        if let Some(segment) = Self::last_segment(ty)
            && segment.ident == "Option"
            && let PathArguments::AngleBracketed(args) = &segment.arguments
            && let Some(GenericArgument::Type(inner)) = args.args.first()
        {
            return Some(inner.clone());
        }
        None
    }

    /// Classify an `Option<T>` field by wire format; returns `None` for
    /// non-`Option` fields.
    pub fn option_inner(&self) -> Option<OptionInner> {
        let inner = Self::extract_option_inner(&self.ty)?;
        if self.encoded_as_bytes {
            return Some(OptionInner::EncodedAsBytes(inner));
        }
        if let Some(item) = Self::extract_vec_inner(&inner) {
            return Some(OptionInner::Vec(item));
        }
        match Self::wire_type_name(&inner).as_str() {
            "String" => Some(OptionInner::String),
            "Bytes" => Some(OptionInner::Bytes),
            // Kafka forbids nullable scalars/uuid; keep the self-describing
            // `Option<T>` envelope for these Rust-only cases.
            "bool" | "i8" | "u8" | "i16" | "u16" | "i32" | "u32" | "i64" | "u64" | "f64"
            | "Uuid" => Some(OptionInner::Scalar(inner)),
            _ => Some(OptionInner::Struct(inner)),
        }
    }

    /// Extract the inner type from Vec<T>
    pub fn extract_vec_inner(ty: &Type) -> Option<Type> {
        if let Some(segment) = Self::last_segment(ty)
            && segment.ident == "Vec"
            && let PathArguments::AngleBracketed(args) = &segment.arguments
            && let Some(GenericArgument::Type(inner)) = args.args.first()
        {
            return Some(inner.clone());
        }
        None
    }
}

/// Field parse state
struct FieldParseState {
    versions: VersionRange,
    nullable_versions: Option<VersionRange>,
    tag: Option<u32>,
    tagged_versions: Option<VersionRange>,
    ignorable: bool,
    /// Raw `default = ...` expression; validated against the field type in
    /// [`FieldInfo::from_field`].
    default_expr: Option<syn::Expr>,
    map_key: bool,
    about: Option<String>,
    encoded_as_bytes: bool,
}

impl Default for FieldParseState {
    fn default() -> Self {
        Self {
            versions: VersionRange::All,
            nullable_versions: None,
            tag: None,
            tagged_versions: None,
            ignorable: false,
            default_expr: None,
            map_key: false,
            about: None,
            encoded_as_bytes: false,
        }
    }
}

/// Parse kafka attributes
fn parse_kafka_attr(attr: &syn::Attribute, state: &mut FieldParseState) -> syn::Result<()> {
    attr.parse_nested_meta(|meta| {
        if meta.path.is_ident("versions") {
            let value: syn::LitStr = meta.value()?.parse()?;
            state.versions = parse_version_attr(&value)?;
        } else if meta.path.is_ident("nullable_versions") {
            let value: syn::LitStr = meta.value()?.parse()?;
            state.nullable_versions = Some(parse_version_attr(&value)?);
        } else if meta.path.is_ident("tag") {
            let value: syn::LitInt = meta.value()?.parse()?;
            state.tag = Some(value.base10_parse()?);
        } else if meta.path.is_ident("tagged_versions") {
            let value: syn::LitStr = meta.value()?.parse()?;
            state.tagged_versions = Some(parse_version_attr(&value)?);
        } else if meta.path.is_ident("ignorable") {
            state.ignorable = true;
        } else if meta.path.is_ident("default") {
            // The generator historically emitted unquoted literals
            // (`default = -1`, `default = None`); the raw expression is
            // validated against the field type in `FieldInfo::from_field`.
            let value: syn::Expr = meta.value()?.parse()?;
            state.default_expr = Some(value);
        } else if meta.path.is_ident("map_key") {
            state.map_key = true;
        } else if meta.path.is_ident("about") {
            let value: syn::LitStr = meta.value()?.parse()?;
            state.about = Some(value.value());
        } else if meta.path.is_ident("encoded_as_bytes") {
            state.encoded_as_bytes = true;
        } else {
            return Err(meta.error("unknown kafka field attribute"));
        }
        Ok(())
    })
}

/// Parse a `#[kafka(versions = "...")]`-style literal into a version range,
/// reporting malformed ranges at the literal's span.
fn parse_version_attr(value: &syn::LitStr) -> syn::Result<VersionRange> {
    VersionRange::try_parse(&value.value())
        .map_err(|err| syn::Error::new_spanned(value, format!("invalid version range: {err}")))
}

/// Canonical, type-checked form of a `#[kafka(default = ...)]` expression.
enum ParsedDefault {
    /// `None` / `null` / `"null"` / `"None"` (only valid for `Option` fields).
    Null(&'static str),
    Bool(bool),
    Int {
        value: i128,
        /// Set when the value came from a primitive associated constant such
        /// as `i64::MAX`; the constant's type must match the field type.
        const_ty: Option<&'static str>,
    },
    Float {
        value: f64,
        const_ty: Option<&'static str>,
    },
    Str(String),
    /// `String::new()` (only valid for `String` fields).
    StringNew,
}

/// A primitive associated constant such as `i64::MAX` or `f64::MIN`.
enum ConstNumber {
    Int { ty: &'static str, value: i128 },
    Float { ty: &'static str, value: f64 },
}

/// Parse, type-check and canonicalise a default expression against `ty`.
///
/// The returned string is consumed by `default::generate_default_value` /
/// `default::default_token`:
/// - null defaults stay `"None"` / `"null"` (the two historical markers);
/// - integers are canonical decimal strings (hex literals are normalised by
///   `syn::LitInt::base10_digits`, negated literals and `MIN`/`MAX` constants
///   are folded);
/// - floats are canonical `f64` debug strings;
/// - booleans are `"true"` / `"false"`;
/// - strings keep their content (`String::new()` canonicalises to `""`);
/// - empty `Vec` / `Bytes` defaults canonicalise to `""`.
fn parse_default_expr(expr: &syn::Expr, ty: &Type) -> syn::Result<String> {
    let is_option = FieldInfo::is_option_type(ty);
    let inner_ty = if is_option {
        FieldInfo::extract_option_inner(ty).ok_or_else(|| {
            syn::Error::new_spanned(ty, "Option field must have an inner type for its default")
        })?
    } else {
        ty.clone()
    };
    let kind = FieldInfo::wire_type_name(&inner_ty);
    let parsed = parse_default_value(expr, is_option)?;
    canonicalize_default(expr, parsed, &kind, is_option)
}

/// Parse the expression shape without looking at the target type.
fn parse_default_value(expr: &syn::Expr, is_option: bool) -> syn::Result<ParsedDefault> {
    use syn::Expr;
    match expr {
        Expr::Lit(lit) => match &lit.lit {
            syn::Lit::Str(s) => {
                let value = s.value();
                // `default = "null"` / `default = "None"` are the historical
                // null markers for Option fields.
                if is_option && (value == "null" || value == "None") {
                    return Ok(ParsedDefault::Null(if value == "null" {
                        "null"
                    } else {
                        "None"
                    }));
                }
                Ok(ParsedDefault::Str(value))
            }
            syn::Lit::Int(i) => {
                let value = i.base10_digits().parse::<i128>().map_err(|_| {
                    syn::Error::new_spanned(
                        expr,
                        format!("integer default `{i}` does not fit in a 128-bit integer"),
                    )
                })?;
                Ok(ParsedDefault::Int {
                    value,
                    const_ty: None,
                })
            }
            syn::Lit::Float(f) => {
                let value = f.base10_digits().parse::<f64>().map_err(|_| {
                    syn::Error::new_spanned(expr, format!("invalid floating-point default `{f}`"))
                })?;
                Ok(ParsedDefault::Float {
                    value,
                    const_ty: None,
                })
            }
            syn::Lit::Bool(b) => Ok(ParsedDefault::Bool(b.value)),
            _ => Err(syn::Error::new_spanned(
                expr,
                "unsupported literal in #[kafka(default = ...)]; expected an integer, float, \
                 bool or string literal",
            )),
        },
        Expr::Path(path) if path.qself.is_none() && path.path.segments.len() == 1 => {
            let ident = &path.path.segments[0].ident;
            if ident == "None" || ident == "null" {
                return Ok(ParsedDefault::Null(if ident == "None" {
                    "None"
                } else {
                    "null"
                }));
            }
            Err(syn::Error::new_spanned(
                expr,
                format!(
                    "unsupported default path `{ident}`; expected `None` or a primitive \
                     `MIN`/`MAX` constant such as `i64::MAX`"
                ),
            ))
        }
        Expr::Path(path) => match parse_associated_const(&path.path) {
            Some(ConstNumber::Int { ty, value }) => Ok(ParsedDefault::Int {
                value,
                const_ty: Some(ty),
            }),
            Some(ConstNumber::Float { ty, value }) => Ok(ParsedDefault::Float {
                value,
                const_ty: Some(ty),
            }),
            None => Err(syn::Error::new_spanned(
                expr,
                format!(
                    "unsupported default expression `{}`; expected a literal, `None`, \
                     `String::new()`, or a primitive `MIN`/`MAX` constant such as `i64::MAX`",
                    quote::ToTokens::to_token_stream(expr)
                ),
            )),
        },
        Expr::Call(call) => {
            let func = quote::ToTokens::to_token_stream(&call.func)
                .to_string()
                .replace(' ', "");
            if call.args.is_empty() && func == "String::new" {
                return Ok(ParsedDefault::StringNew);
            }
            if func == "Some" || func.ends_with("::Some") {
                return Err(syn::Error::new_spanned(
                    expr,
                    "`Some(...)` is not supported in #[kafka(default = ...)]; write the inner \
                     value directly (Option fields wrap it in `Some`) or `None`",
                ));
            }
            Err(syn::Error::new_spanned(
                expr,
                format!(
                    "unsupported default expression `{}`; expected a literal, `None`, \
                     `String::new()`, or a primitive `MIN`/`MAX` constant such as `i64::MAX`",
                    quote::ToTokens::to_token_stream(expr)
                ),
            ))
        }
        Expr::Unary(unary) if matches!(unary.op, syn::UnOp::Neg(_)) => {
            match parse_default_value(&unary.expr, is_option)? {
                ParsedDefault::Int { value, const_ty } => {
                    let value = value.checked_neg().ok_or_else(|| {
                        syn::Error::new_spanned(expr, "default value overflows when negated")
                    })?;
                    Ok(ParsedDefault::Int { value, const_ty })
                }
                ParsedDefault::Float { value, const_ty } => Ok(ParsedDefault::Float {
                    value: -value,
                    const_ty,
                }),
                _ => Err(syn::Error::new_spanned(
                    expr,
                    "`-` can only be applied to a numeric default",
                )),
            }
        }
        Expr::Group(group) => parse_default_value(&group.expr, is_option),
        Expr::Paren(paren) => parse_default_value(&paren.expr, is_option),
        other => Err(syn::Error::new_spanned(
            other,
            format!(
                "unsupported default expression `{}`; expected a literal, `None`, \
                 `String::new()`, or a primitive `MIN`/`MAX` constant such as `i64::MAX`",
                quote::ToTokens::to_token_stream(other)
            ),
        )),
    }
}

/// Evaluate a primitive associated constant path (`i64::MAX`, `f64::MIN`, ...).
fn parse_associated_const(path: &syn::Path) -> Option<ConstNumber> {
    if path.segments.len() != 2 {
        return None;
    }
    let ty = path.segments[0].ident.to_string();
    let name = path.segments[1].ident.to_string();

    macro_rules! int_const {
        ($($t:ty),+ $(,)?) => {
            match (ty.as_str(), name.as_str()) {
                $(
                    (stringify!($t), "MIN") => {
                        return Some(ConstNumber::Int {
                            ty: stringify!($t),
                            value: <$t>::MIN as i128,
                        })
                    }
                    (stringify!($t), "MAX") => {
                        return Some(ConstNumber::Int {
                            ty: stringify!($t),
                            value: <$t>::MAX as i128,
                        })
                    }
                )+
                _ => {}
            }
        };
    }
    int_const!(i8, i16, i32, i64, u8, u16, u32, u64);

    match (ty.as_str(), name.as_str()) {
        ("f32", "MIN") => Some(ConstNumber::Float {
            ty: "f32",
            value: f32::MIN as f64,
        }),
        ("f32", "MAX") => Some(ConstNumber::Float {
            ty: "f32",
            value: f32::MAX as f64,
        }),
        ("f64", "MIN") => Some(ConstNumber::Float {
            ty: "f64",
            value: f64::MIN,
        }),
        ("f64", "MAX") => Some(ConstNumber::Float {
            ty: "f64",
            value: f64::MAX,
        }),
        _ => None,
    }
}

/// Check a parsed default against the target wire type and return the
/// canonical string consumed by code generation.
fn canonicalize_default(
    expr: &syn::Expr,
    parsed: ParsedDefault,
    kind: &str,
    is_option: bool,
) -> syn::Result<String> {
    match parsed {
        ParsedDefault::Null(marker) => {
            if is_option {
                Ok(marker.to_string())
            } else {
                Err(syn::Error::new_spanned(
                    expr,
                    format!(
                        "a null default (`{marker}`) is only valid for Option fields; \
                         the field type is `{kind}`"
                    ),
                ))
            }
        }
        ParsedDefault::StringNew => {
            if kind == "String" {
                Ok(String::new())
            } else {
                Err(type_mismatch(expr, kind, "`String::new()`"))
            }
        }
        ParsedDefault::Str(value) => canonicalize_string_default(expr, &value, kind),
        ParsedDefault::Bool(value) => {
            if kind == "bool" {
                Ok(if value { "true" } else { "false" }.to_string())
            } else {
                Err(type_mismatch(expr, kind, "boolean"))
            }
        }
        ParsedDefault::Int { value, const_ty } => {
            if let Some(const_ty) = const_ty {
                if kind != const_ty {
                    return Err(syn::Error::new_spanned(
                        expr,
                        format!(
                            "default constant type `{const_ty}` does not match field type \
                             `{kind}`"
                        ),
                    ));
                }
                check_int_range(expr, value, kind)?;
                return Ok(value.to_string());
            }
            if kind == "f64" {
                let value = value as f64;
                if !value.is_finite() {
                    return Err(syn::Error::new_spanned(
                        expr,
                        "default value is not a finite f64",
                    ));
                }
                return Ok(format!("{value:?}"));
            }
            check_int_range(expr, value, kind)?;
            Ok(value.to_string())
        }
        ParsedDefault::Float { value, const_ty } => {
            if kind != "f64" {
                return Err(type_mismatch(expr, kind, "floating-point number"));
            }
            if let Some(const_ty) = const_ty
                && !matches!(const_ty, "f32" | "f64")
            {
                return Err(syn::Error::new_spanned(
                    expr,
                    format!(
                        "default constant type `{const_ty}` does not match field type `{kind}`"
                    ),
                ));
            }
            if !value.is_finite() {
                return Err(syn::Error::new_spanned(
                    expr,
                    "default value is not a finite f64",
                ));
            }
            Ok(format!("{value:?}"))
        }
    }
}

/// Canonicalise a string-literal default (`default = "..."` or
/// `default = String::new()` already folded to `""`) for `kind`.
///
/// Target types interpret string content strictly: strings only for `String`,
/// decimal numbers for integer fields, finite decimal/float text for `f64`,
/// `"true"`/`"false"` for `bool`, and the empty string for `Bytes` / `Vec`.
fn canonicalize_string_default(expr: &syn::Expr, value: &str, kind: &str) -> syn::Result<String> {
    match kind {
        "String" => Ok(value.to_string()),
        "Bytes" => {
            if value.is_empty() {
                Ok(String::new())
            } else {
                Err(syn::Error::new_spanned(
                    expr,
                    format!(
                        "non-empty default {value:?} is not supported for Bytes fields; \
                         only the empty bytes default is accepted"
                    ),
                ))
            }
        }
        "bool" => match value {
            "true" | "false" => Ok(value.to_string()),
            _ => Err(syn::Error::new_spanned(
                expr,
                format!("invalid default {value:?} for bool field: expected `true` or `false`"),
            )),
        },
        k if is_integer_kind(k) => {
            let number = parse_decimal_int(expr, value, k)?;
            check_int_range(expr, number, k)?;
            Ok(number.to_string())
        }
        "f64" => {
            if value.is_empty() || value.trim() != value {
                return Err(syn::Error::new_spanned(
                    expr,
                    format!("invalid floating-point default {value:?} for f64 field"),
                ));
            }
            let number = value.parse::<f64>().map_err(|_| {
                syn::Error::new_spanned(
                    expr,
                    format!("invalid floating-point default {value:?} for f64 field"),
                )
            })?;
            if !number.is_finite() {
                return Err(syn::Error::new_spanned(
                    expr,
                    format!("default {value:?} for f64 field is not finite"),
                ));
            }
            Ok(format!("{number:?}"))
        }
        "Vec" => {
            if value.is_empty() {
                Ok(String::new())
            } else {
                Err(syn::Error::new_spanned(
                    expr,
                    format!(
                        "non-empty default {value:?} is not supported for Vec fields; \
                         only the empty default is accepted"
                    ),
                ))
            }
        }
        _ => Err(type_mismatch(expr, kind, "string")),
    }
}

fn is_integer_kind(kind: &str) -> bool {
    matches!(
        kind,
        "i8" | "i16" | "i32" | "i64" | "u8" | "u16" | "u32" | "u64"
    )
}

fn parse_decimal_int(expr: &syn::Expr, value: &str, kind: &str) -> syn::Result<i128> {
    let digits = value.strip_prefix('-').unwrap_or(value);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(syn::Error::new_spanned(
            expr,
            format!("invalid numeric default {value:?} for `{kind}` field"),
        ));
    }
    value.parse::<i128>().map_err(|_| {
        syn::Error::new_spanned(
            expr,
            format!("invalid numeric default {value:?} for `{kind}` field: out of range"),
        )
    })
}

fn check_int_range(expr: &syn::Expr, value: i128, kind: &str) -> syn::Result<()> {
    let (min, max) = match kind {
        "i8" => (i8::MIN as i128, i8::MAX as i128),
        "i16" => (i16::MIN as i128, i16::MAX as i128),
        "i32" => (i32::MIN as i128, i32::MAX as i128),
        "i64" => (i64::MIN as i128, i64::MAX as i128),
        "u8" => (u8::MIN as i128, u8::MAX as i128),
        "u16" => (u16::MIN as i128, u16::MAX as i128),
        "u32" => (u32::MIN as i128, u32::MAX as i128),
        "u64" => (u64::MIN as i128, u64::MAX as i128),
        _ => return Err(type_mismatch(expr, kind, "integer")),
    };
    if value < min || value > max {
        return Err(syn::Error::new_spanned(
            expr,
            format!(
                "default value {value} is out of range for field type `{kind}` \
                 ({min}..={max})"
            ),
        ));
    }
    Ok(())
}

fn type_mismatch(expr: &syn::Expr, kind: &str, found: &str) -> syn::Error {
    syn::Error::new_spanned(
        expr,
        format!(
            "default value type mismatch: {found} default is not valid for field type `{kind}`"
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn first_field(item: syn::ItemStruct) -> syn::Field {
        match item.fields {
            syn::Fields::Named(fields) => fields.named.into_iter().next().expect("named field"),
            _ => panic!("expected named fields"),
        }
    }

    #[test]
    fn parses_known_field_attributes() {
        let item: syn::ItemStruct = syn::parse_quote! {
            struct Probe {
                #[kafka(versions = "0+", nullable_versions = "0+", default = "null")]
                maybe: Option<String>,
            }
        };
        let info = FieldInfo::from_field(&first_field(item)).expect("valid field attributes");
        assert_eq!(info.name.to_string(), "maybe");
        assert!(info.is_option());
        assert_eq!(info.versions, VersionRange::All);
        assert_eq!(info.nullable_versions, Some(VersionRange::All));
        assert_eq!(info.default.as_deref(), Some("null"));
        assert!(matches!(info.option_inner(), Some(OptionInner::String)));
    }

    #[test]
    fn malformed_field_attribute_is_an_error_not_silently_ignored() {
        let item: syn::ItemStruct = syn::parse_quote! {
            struct Probe {
                #[kafka(versions = 1)]
                count: i32,
            }
        };
        assert!(
            FieldInfo::from_field(&first_field(item)).is_err(),
            "a non-string `versions` attribute must fail to parse"
        );

        let item: syn::ItemStruct = syn::parse_quote! {
            struct Probe {
                #[kafka(tag = "zero")]
                tagged: i32,
            }
        };
        assert!(
            FieldInfo::from_field(&first_field(item)).is_err(),
            "a non-integer `tag` attribute must fail to parse"
        );

        let item: syn::ItemStruct = syn::parse_quote! {
            struct Probe {
                #[kafka(versons = "0+")]
                count: i32,
            }
        };
        assert!(
            FieldInfo::from_field(&first_field(item)).is_err(),
            "an unknown field attribute must fail to parse instead of being ignored"
        );
    }

    /// Parse a single field with `attr` (the contents of `#[kafka(...)]`) and
    /// Rust type `ty`.
    fn field_with_attr(attr: &str, ty: &str) -> syn::Result<FieldInfo> {
        let item: syn::ItemStruct =
            syn::parse_str(&format!("struct Probe {{ #[kafka({attr})] value: {ty} }}"))
                .expect("test struct must parse");
        FieldInfo::from_field(&first_field(item))
    }

    fn default_of(attr: &str, ty: &str) -> Option<String> {
        field_with_attr(attr, ty)
            .unwrap_or_else(|e| panic!("{attr} on {ty} must be accepted: {e}"))
            .default
    }

    #[test]
    fn supported_defaults_are_canonicalised_by_field_type() {
        // Integers: decimal, hex (normalised by LitInt), negatives, i32::MIN.
        assert_eq!(default_of("default = -1", "i32").as_deref(), Some("-1"));
        assert_eq!(
            default_of("default = 0x7fffffff", "i32").as_deref(),
            Some("2147483647")
        );
        assert_eq!(
            default_of("default = 9223372036854775807", "i64").as_deref(),
            Some("9223372036854775807")
        );
        assert_eq!(
            default_of("default = -2147483648", "i32").as_deref(),
            Some("-2147483648")
        );
        assert_eq!(default_of("default = -2", "i64").as_deref(), Some("-2"));
        assert_eq!(default_of("default = 0", "u16").as_deref(), Some("0"));
        assert_eq!(
            default_of("default = 60000", "i32").as_deref(),
            Some("60000")
        );

        // Primitive associated constants: MIN/MAX of every supported type.
        assert_eq!(
            default_of("default = i64::MAX", "i64").as_deref(),
            Some("9223372036854775807")
        );
        assert_eq!(
            default_of("default = i64::MIN", "i64").as_deref(),
            Some("-9223372036854775808")
        );
        assert_eq!(
            default_of("default = i32::MIN", "i32").as_deref(),
            Some("-2147483648")
        );
        assert_eq!(
            default_of("default = i32::MAX", "i32").as_deref(),
            Some("2147483647")
        );
        assert_eq!(
            default_of("default = i8::MIN", "i8").as_deref(),
            Some("-128")
        );
        assert_eq!(
            default_of("default = u8::MAX", "u8").as_deref(),
            Some("255")
        );
        assert_eq!(
            default_of("default = u16::MAX", "u16").as_deref(),
            Some("65535")
        );
        assert_eq!(
            default_of("default = u32::MAX", "u32").as_deref(),
            Some("4294967295")
        );
        assert_eq!(
            default_of("default = u64::MAX", "u64").as_deref(),
            Some("18446744073709551615")
        );

        // Floats: literal, negative, integer literal widened to f64, MIN/MAX.
        assert_eq!(default_of("default = 1.5", "f64").as_deref(), Some("1.5"));
        assert_eq!(
            default_of("default = -0.25", "f64").as_deref(),
            Some("-0.25")
        );
        assert_eq!(default_of("default = 0", "f64").as_deref(), Some("0.0"));
        assert_eq!(
            default_of("default = f64::MAX", "f64"),
            Some(format!("{:?}", f64::MAX))
        );
        assert_eq!(
            default_of("default = f64::MIN", "f64"),
            Some(format!("{:?}", f64::MIN))
        );

        // Booleans: literal and quoted string value.
        assert_eq!(
            default_of("default = true", "bool").as_deref(),
            Some("true")
        );
        assert_eq!(
            default_of("default = false", "bool").as_deref(),
            Some("false")
        );
        assert_eq!(
            default_of("default = \"true\"", "bool").as_deref(),
            Some("true")
        );

        // Strings: empty, literal, String::new().
        assert_eq!(default_of("default = \"\"", "String").as_deref(), Some(""));
        assert_eq!(
            default_of("default = String::new()", "String").as_deref(),
            Some("")
        );
        assert_eq!(
            default_of("default = \"abc\"", "String").as_deref(),
            Some("abc")
        );

        // Option fields: null markers and Some-wrapped values.
        assert_eq!(
            default_of("default = None", "Option<String>").as_deref(),
            Some("None")
        );
        assert_eq!(
            default_of("default = \"null\"", "Option<String>").as_deref(),
            Some("null")
        );
        assert_eq!(
            default_of("default = None", "Option<Vec<i32>>").as_deref(),
            Some("None")
        );
        assert_eq!(
            default_of("default = -1", "Option<i32>").as_deref(),
            Some("-1")
        );
        assert_eq!(
            default_of("default = \"\"", "Option<String>").as_deref(),
            Some("")
        );

        // Empty Bytes/Vec defaults.
        assert_eq!(default_of("default = \"\"", "Bytes").as_deref(), Some(""));
        assert_eq!(
            default_of("default = \"\"", "Vec<i32>").as_deref(),
            Some("")
        );
    }

    #[test]
    fn invalid_defaults_are_compile_errors_not_silent_fallbacks() {
        for (attr, ty) in [
            // Non-numeric / malformed numeric strings on numeric fields.
            (r#"default = "abc""#, "i32"),
            (r#"default = "12x""#, "i32"),
            (r#"default = "0x10""#, "i32"),
            (r#"default = "1.5""#, "i32"),
            // Out-of-range integers.
            ("default = 2147483648", "i32"),
            ("default = -2147483649", "i32"),
            ("default = 9223372036854775808", "i64"),
            ("default = -1", "u32"),
            ("default = -1", "u8"),
            ("default = 256", "u8"),
            ("default = 65536", "u16"),
            ("default = 4294967296", "u32"),
            ("default = 18446744073709551616", "u64"),
            // Wrong literal kind for the field type.
            ("default = 1", "bool"),
            (r#"default = "yes""#, "bool"),
            ("default = 1.5", "i32"),
            ("default = 0.0", "i32"),
            ("default = 5", "String"),
            ("default = 0", "String"),
            ("default = true", "String"),
            ("default = 1", "Vec<i32>"),
            (r#"default = "abc""#, "Bytes"),
            (r#"default = "abc""#, "Endpoint"),
            // Unsupported expressions.
            ("default = Some(1)", "Option<i32>"),
            ("default = Some(1)", "i32"),
            ("default = Vec::new()", "Vec<i32>"),
            ("default = Bytes::new()", "Bytes"),
            ("default = foo::BAR", "i32"),
            ("default = -true", "bool"),
            // Non-finite float values.
            ("default = 1e400", "f64"),
            (r#"default = "1e400""#, "f64"),
            (r#"default = "NaN""#, "f64"),
            // Associated constants with a mismatched type.
            ("default = i64::MAX", "i32"),
            ("default = u64::MAX", "i64"),
            ("default = i32::MAX", "i64"),
            ("default = i64::MAX", "f64"),
            ("default = f64::MAX", "i64"),
            // A null marker is only valid for Option fields.
            ("default = None", "i32"),
            ("default = None", "String"),
            ("default = null", "i32"),
            (r#"default = "null""#, "i32"),
        ] {
            let result = field_with_attr(attr, ty);
            assert!(
                result.is_err(),
                "{attr} on {ty} must be rejected instead of silently falling back: {result:?}"
            );
        }
    }

    #[test]
    fn version_ranges_in_field_attributes_are_strictly_validated() {
        for (attr, ty) in [
            (r#"versions = "2-9x""#, "i32"),
            (r#"versions = "9-2""#, "i32"),
            (r#"versions = "1-2-3""#, "i32"),
            (r#"versions = "-1""#, "i32"),
            (r#"versions = "1-""#, "i32"),
            (r#"versions = "abc""#, "i32"),
            (r#"versions = "+""#, "i32"),
            (r#"nullable_versions = "2-9x""#, "Option<String>"),
            (r#"nullable_versions = "9-2""#, "Option<String>"),
            (r#"tagged_versions = "9-2""#, "i32"),
        ] {
            let result = field_with_attr(attr, ty);
            assert!(
                result.is_err(),
                "{attr} on {ty} must be rejected (no silent fallback to all versions): {result:?}"
            );
        }

        for (attr, ty, expected) in [
            (r#"versions = """#, "i32", VersionRange::All),
            (r#"versions = "none""#, "i32", VersionRange::All),
            (r#"versions = "all""#, "i32", VersionRange::All),
            (r#"versions = "0+""#, "i32", VersionRange::All),
            (r#"versions = "4+""#, "i32", VersionRange::From(4)),
            (r#"versions = "0-12""#, "i32", VersionRange::Range(0, 12)),
            (r#"versions = "5""#, "i32", VersionRange::Exact(5)),
            (
                r#"nullable_versions = "0+""#,
                "Option<String>",
                VersionRange::All,
            ),
        ] {
            let info = field_with_attr(attr, ty)
                .unwrap_or_else(|e| panic!("{attr} on {ty} must be accepted: {e}"));
            let actual = if attr.starts_with("nullable_versions") {
                info.nullable_versions.expect("nullable_versions parsed")
            } else {
                info.versions
            };
            assert_eq!(actual, expected, "{attr} on {ty}");
        }
    }
}
