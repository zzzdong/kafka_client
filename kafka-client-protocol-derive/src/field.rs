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

        Ok(Self {
            name,
            ty,
            versions: state.versions,
            nullable_versions: state.nullable_versions,
            tag: state.tag,
            tagged_versions: state.tagged_versions,
            ignorable: state.ignorable,
            default: state.default,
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
    default: Option<String>,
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
            default: None,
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
            state.versions = VersionRange::parse(&value.value());
        } else if meta.path.is_ident("nullable_versions") {
            let value: syn::LitStr = meta.value()?.parse()?;
            state.nullable_versions = Some(VersionRange::parse(&value.value()));
        } else if meta.path.is_ident("tag") {
            let value: syn::LitInt = meta.value()?.parse()?;
            state.tag = Some(value.base10_parse()?);
        } else if meta.path.is_ident("tagged_versions") {
            let value: syn::LitStr = meta.value()?.parse()?;
            state.tagged_versions = Some(VersionRange::parse(&value.value()));
        } else if meta.path.is_ident("ignorable") {
            state.ignorable = true;
        } else if meta.path.is_ident("default") {
            // The generator historically emitted unquoted literals
            // (`default = -1`, `default = None`), so accept any expression and
            // normalise it instead of requiring a string literal.
            let value: syn::Expr = meta.value()?.parse()?;
            state.default = Some(normalize_default_expr(&value));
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

fn normalize_default_expr(expr: &syn::Expr) -> String {
    use syn::Expr;
    match expr {
        Expr::Lit(lit) => match &lit.lit {
            syn::Lit::Str(s) => s.value(),
            syn::Lit::Int(i) => i.base10_digits().to_string(),
            syn::Lit::Bool(b) => b.value.to_string(),
            syn::Lit::Float(f) => f.base10_digits().to_string(),
            other => quote::ToTokens::to_token_stream(other).to_string(),
        },
        Expr::Path(path) => path
            .path
            .get_ident()
            .map(|ident| ident.to_string())
            .unwrap_or_else(|| "null".to_string()),
        Expr::Unary(unary) if matches!(unary.op, syn::UnOp::Neg(_)) => {
            format!("-{}", normalize_default_expr(&unary.expr))
        }
        Expr::Call(call) => {
            // `String::new()` (generated for `default = ""`).
            let tokens = quote::ToTokens::to_token_stream(&call.func).to_string();
            if tokens.replace(' ', "") == "String::new" {
                String::new()
            } else {
                quote::ToTokens::to_token_stream(expr).to_string()
            }
        }
        other => quote::ToTokens::to_token_stream(other).to_string(),
    }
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
}
