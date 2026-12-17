// src/default.rs
//! 字段协议默认值表达式。
//!
//! Kafka 字段的“默认值”与 Rust 派生 `Default` 并不总是相同：例如
//! `finalized_features_epoch` 协议默认 -1、`ReplicaState` 协议默认
//! (-1, -1)、`high_watermark` 协议默认 `i64::MAX`。decode 的旧版本缺省、
//! `Message::protocol_default()` 以及 tagged 字段“是否省略”的判断都必须使用
//! 同一个协议默认值表达式，保证 encode/size/decode 语义一致。

use crate::field::FieldInfo;
use proc_macro2::TokenStream;
use quote::quote;

/// 生成字段的协议默认值表达式。
///
/// - 显式 `#[kafka(default = ...)]` 优先（`-1`、`true`、字符串等）；
/// - 嵌套 struct 字段使用 `<Ty as Message>::protocol_default()` 递归计算；
/// - 其余按类型给出零值/空值（`Vec::new()`、`String::new()`、`None` 等）。
pub fn generate_default_value(field: &FieldInfo) -> TokenStream {
    if let Some(default) = &field.default {
        let inner_ty = FieldInfo::extract_option_inner(&field.ty);
        let kind = inner_ty
            .as_ref()
            .map(|ty| {
                quote::ToTokens::to_token_stream(ty)
                    .to_string()
                    .replace(' ', "")
            })
            .unwrap_or_else(|| field.type_str());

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

    // 根据类型生成默认值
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

/// Turn a normalised default string into a token expression for `kind`
/// (`i32`, `String`, `Bytes`, `Vec<...>`, ...).
fn default_token(default: &str, kind: &str) -> TokenStream {
    if default.is_empty() {
        return match kind {
            "String" => quote! { String::new() },
            "Bytes" => quote! { ::kafka_client_protocol_core::bytes::Bytes::new() },
            k if k.starts_with("Vec<") => quote! { Vec::new() },
            _ => quote! { Default::default() },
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
        "Bytes" => quote! { ::kafka_client_protocol_core::bytes::Bytes::new() },
        _ => quote! { Default::default() },
    }
}

/// tagged 字段在 flexible 编码中是否需要写出：值等于协议默认值时省略 tag。
///
/// 与 Kafka 生成代码的省略条件一致：`-1` / `i64::MAX` / `false` / 空数组 /
/// 全零 `Uuid` / 全默认嵌套 struct / `None` 等协议默认值不写 tag；其余值写。
pub fn tagged_presence_expr(field: &FieldInfo) -> TokenStream {
    let name = &field.name;
    let explicit_default = field.default.as_deref();

    // Option 字段的协议默认值是 null：只有 Some 才写出 tag。
    if field.is_option() && explicit_default.is_none_or(|d| d == "null" || d == "None") {
        return quote! { self.#name.is_some() };
    }

    // bool 单独生成，避免 `x != false` 触发 bool_comparison lint。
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

    // 无显式非空默认值的集合/字符串：非空即存在（等价于与空值比较，避免
    // 为比较临时分配 String/Vec）。
    if matches!(explicit_default, None | Some(""))
        && (field.is_vec() || field.is_string() || field.is_bytes())
    {
        return quote! { !self.#name.is_empty() };
    }

    let default = generate_default_value(field);
    quote! { self.#name != #default }
}
