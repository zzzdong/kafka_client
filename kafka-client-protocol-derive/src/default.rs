// src/default.rs
//! Field protocol default expressions.
//!
//! A Kafka field's "default" is not always the same as the Rust-derived
//! `Default`: for example `finalized_features_epoch` defaults to -1,
//! `ReplicaState` defaults to (-1, -1), and `high_watermark` defaults to
//! `i64::MAX`. Old-version defaults in decode, `Message::protocol_default()`,
//! and the "is this tagged field omitted?" decision must all use the same
//! protocol-default expression so encode/size/decode stay consistent.

use crate::field::FieldInfo;
use proc_macro2::TokenStream;
use quote::quote;

/// Generate the protocol default expression for a field.
///
/// - An explicit `#[kafka(default = ...)]` takes precedence (`-1`, `true`,
///   strings, etc.);
/// - nested struct fields use `<Ty as Message>::protocol_default()` recursively;
/// - everything else gets a zero/empty value for its type (`Vec::new()`,
///   `String::new()`, `None`, etc.).
pub fn generate_default_value(field: &FieldInfo) -> TokenStream {
    if let Some(default) = &field.default {
        let inner_ty = FieldInfo::extract_option_inner(&field.ty);
        let kind = inner_ty
            .as_ref()
            .map(FieldInfo::wire_type_name)
            .unwrap_or_else(|| FieldInfo::wire_type_name(&field.ty));

        if default == "null" || default == "None" {
            return if field.is_option() {
                quote! { None }
            } else {
                default_token("", &kind)
            };
        }

        let value = default_token(default, &kind);
        return if field.is_option() {
            quote! { Some(#value) }
        } else {
            value
        };
    }

    // Generate the default value based on the type
    if field.is_option() {
        quote! { None }
    } else if field.is_string() {
        quote! { String::new() }
    } else if field.is_bytes() {
        quote! { ::kafka_client_protocol_core::bytes::Bytes::new() }
    } else if field.is_vec() {
        quote! { Vec::new() }
    } else if field.is_bool() {
        quote! { false }
    } else if field.is_integer() {
        quote! { 0 }
    } else if field.is_float() {
        quote! { 0.0 }
    } else {
        // Nested structs (and Uuid) use their own protocol default, so that e.g.
        // `ReplicaState` defaults to (-1, -1) rather than (0, 0).
        let ty = &field.ty;
        quote! { <#ty as ::kafka_client_protocol_core::Message>::protocol_default() }
    }
}

/// Turn a validated, canonical default string into a token expression for
/// `kind` (`i32`, `String`, `Bytes`, `Vec<...>`, ...).
///
/// [`crate::field::FieldInfo::from_field`] type-checks and canonicalises every
/// `#[kafka(default = ...)]` expression before code generation, so an
/// unparseable or type-mismatched value never reaches this function. The
/// fallback arms emit a `compile_error!` instead of silently falling back to
/// `Default::default()` (which would turn a bad default into `0` / `false`).
fn default_token(default: &str, kind: &str) -> TokenStream {
    if default.is_empty() {
        return match kind {
            "String" => quote! { String::new() },
            "Bytes" => quote! { ::kafka_client_protocol_core::bytes::Bytes::new() },
            "Option" => quote! { None },
            k if k == "Vec" || k.starts_with("Vec<") => quote! { Vec::new() },
            other => default_compile_error(&format!(
                "empty default is not valid for field type `{other}`"
            )),
        };
    }
    if default == "true" || default == "false" {
        let value = default == "true";
        return quote! { #value };
    }
    if let Ok(value) = default.parse::<i128>() {
        let literal = proc_macro2::Literal::i128_unsuffixed(value);
        return quote! { #literal };
    }
    if let Ok(value) = default.parse::<f64>() {
        let literal = proc_macro2::Literal::f64_unsuffixed(value);
        return quote! { #literal };
    }
    match kind {
        "String" => quote! { #default.to_string() },
        other => default_compile_error(&format!(
            "default {default:?} cannot be represented for field type `{other}`"
        )),
    }
}

/// Emit a compile error from inside generated code. Only reachable if a
/// default bypassed the type-checking in `FieldInfo::from_field`.
fn default_compile_error(message: &str) -> TokenStream {
    quote! { compile_error!(#message) }
}

/// Whether a tagged field must be written in flexible encoding: the tag is
/// omitted when the value equals the protocol default.
///
/// This matches the omission condition in Kafka's generated code: protocol
/// defaults such as `-1`, `i64::MAX`, `false`, an empty array, an all-zero
/// `Uuid`, an all-default nested struct, or `None` are not written; all other
/// values are.
pub fn tagged_presence_expr(field: &FieldInfo) -> TokenStream {
    let name = &field.name;
    let explicit_default = field.default.as_deref();

    // The protocol default of an Option field is null: only Some writes the tag.
    if field.is_option() && explicit_default.is_none_or(|d| d == "null" || d == "None") {
        return quote! { self.#name.is_some() };
    }

    // bool is generated separately to avoid triggering the bool_comparison lint
    // on `x != false`.
    if field.is_bool() {
        return match explicit_default {
            None | Some("false") => quote! { self.#name },
            Some("true") => quote! { !self.#name },
            _ => {
                let default = generate_default_value(field);
                quote! { self.#name != #default }
            }
        };
    }

    // Collections/strings without an explicit non-empty default: present iff
    // non-empty (equivalent to comparing against the empty value, avoiding
    // allocating a temporary String/Vec for the comparison).
    if matches!(explicit_default, None | Some(""))
        && (field.is_vec() || field.is_string() || field.is_bytes())
    {
        return quote! { !self.#name.is_empty() };
    }

    let default = generate_default_value(field);
    quote! { self.#name != #default }
}
