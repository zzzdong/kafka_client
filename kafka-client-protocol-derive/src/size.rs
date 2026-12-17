// src/size.rs
use crate::default::tagged_presence_expr;
use crate::field::{FieldInfo, OptionInner};
use crate::version_range::VersionRange;
use proc_macro2::TokenStream;
use quote::quote;

/// 生成 size 和 flexible_size 方法
pub fn generate_size(fields: &[FieldInfo], flexible_version: Option<i16>) -> TokenStream {
    let size_method = generate_size_single(fields, flexible_version, false);
    let flexible_size_method = generate_size_single(fields, flexible_version, true);

    quote! {
        #size_method
        #flexible_size_method
    }
}

/// 生成单个计算大小方法（size 或 flexible_size）
fn generate_size_single(
    fields: &[FieldInfo],
    _flexible_version: Option<i16>,
    flexible: bool,
) -> TokenStream {
    let method_name = if flexible {
        syn::Ident::new("flexible_size", proc_macro2::Span::call_site())
    } else {
        syn::Ident::new("size", proc_macro2::Span::call_site())
    };

    let size_fields: Vec<TokenStream> = fields
        .iter()
        .map(|field| generate_size_field(field, flexible))
        .collect();

    // 灵活版本：空的 tagged fields 占 1 byte (varint 0)
    let tagged_overhead = if flexible {
        quote! { total += 1; }
    } else {
        TokenStream::new()
    };

    quote! {
        fn #method_name(&self, version: i16) -> usize {
            use kafka_client_protocol_core::codec::*;

            let mut total = 0;
            #(#size_fields)*

            #tagged_overhead

            total
        }
    }
}

/// 生成单个字段的大小计算
fn generate_size_field(field: &FieldInfo, flexible: bool) -> TokenStream {
    let field_name = &field.name;
    let condition = field.versions.as_check_expr();

    // 标签字段
    if field.tagged_versions.is_some() {
        if flexible {
            // Tagged 字段仅在 flexible 模式下编码：存在性按协议默认值判断，
            // payload 大小按字段自身的 flexible 线格式计算。
            let tag = field.tag.expect("tagged field must have a tag");
            let presence = tagged_presence_expr(field);
            let field_size = generate_tagged_field_size(field);
            return quote! {
                if #condition && #presence {
                    let field_size = #field_size;
                    total += varint_len(#tag);
                    total += varint_len_usize(field_size);
                    total += field_size;
                }
            };
        } else {
            // 非 flexible 模式下 tagged 字段不存在
            return TokenStream::new();
        }
    }

    // 非 Option 的 encoded_as_bytes 字段：records 字节块（flexible:
    // varint(len+1)+payload；classic: i32 len+payload）。
    if field.encoded_as_bytes && !field.is_option() {
        let inner_ty = &field.ty;
        let size_body = if flexible {
            quote! {
                {
                    let payload = <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_size(
                        &self.#field_name,
                        version,
                    );
                    total += varint_len_usize(payload.saturating_add(1)) + payload;
                }
            }
        } else {
            quote! {
                total += 4 + <#inner_ty as ::kafka_client_protocol_core::Message>::size(
                    &self.#field_name,
                    version,
                );
            }
        };
        return if field.versions == VersionRange::All {
            size_body
        } else {
            quote! {
                if #condition {
                    #size_body
                }
            }
        };
    }

    // Option 字段：按内层类型的 Kafka 线格式计算大小，必须与 encode/decode
    // 使用完全相同的分支。
    if field.is_option() {
        let inner = field
            .option_inner()
            .expect("Option field must have an inner type");
        let size_body = generate_option_size(field, &inner, flexible);
        return if field.versions == VersionRange::All {
            size_body
        } else {
            quote! {
                if #condition {
                    #size_body
                }
            }
        };
    }

    // 普通字段
    let size_call = if flexible {
        quote! { total += self.#field_name.flexible_size(version); }
    } else {
        quote! { total += self.#field_name.size(version); }
    };

    if field.versions == VersionRange::All {
        size_call
    } else {
        quote! {
            if #condition {
                #size_call
            }
        }
    }
}

/// 生成 `Option<T>` 字段的大小计算，与 encode/decode 的分支一一对应。
fn generate_option_size(field: &FieldInfo, inner: &OptionInner, flexible: bool) -> TokenStream {
    let field_name = &field.name;
    let may_be_null = field
        .nullable_versions
        .as_ref()
        .map(|v| v.as_check_expr())
        .unwrap_or_else(|| quote! { true });

    let null_size: usize = if flexible {
        1
    } else if matches!(inner, OptionInner::String) {
        2
    } else {
        4
    };
    let nullable_some_size = generate_option_some_nullable_size(field_name, inner, flexible);
    let raw_some_size = generate_option_some_raw_size(field_name, inner, flexible);
    let default_size = generate_option_default_size(inner, flexible);

    quote! {
        if #may_be_null {
            if self.#field_name.is_none() {
                total += #null_size;
            } else {
                #nullable_some_size
            }
        } else if self.#field_name.is_none() {
            #default_size
        } else {
            #raw_some_size
        }
    }
}

/// `Some` 在可空版本上的大小。
fn generate_option_some_nullable_size(
    field_name: &syn::Ident,
    inner: &OptionInner,
    flexible: bool,
) -> TokenStream {
    match (inner, flexible) {
        (OptionInner::Vec(item), true) => quote! {
            total += compact_array_size(
                self.#field_name.as_ref().unwrap(),
                |item| <#item as ::kafka_client_protocol_core::Message>::flexible_size(item, version),
            );
        },
        (OptionInner::Vec(item), false) => quote! {
            total += array_size(
                self.#field_name.as_ref().unwrap(),
                |item| <#item as ::kafka_client_protocol_core::Message>::size(item, version),
            );
        },
        (OptionInner::String, true) => {
            quote! { total += compact_nullable_string_size(&self.#field_name); }
        }
        (OptionInner::String, false) => {
            quote! { total += nullable_string_size(&self.#field_name); }
        }
        (OptionInner::Bytes, true) => {
            quote! { total += compact_nullable_bytes_size(&self.#field_name); }
        }
        (OptionInner::Bytes, false) => {
            quote! { total += nullable_bytes_size(&self.#field_name); }
        }
        (OptionInner::EncodedAsBytes(_), true) => quote! {
            {
                let payload = ::kafka_client_protocol_core::Message::flexible_size(
                    self.#field_name.as_ref().unwrap(),
                    version,
                );
                total += varint_len_usize(payload.saturating_add(1)) + payload;
            }
        },
        (OptionInner::EncodedAsBytes(_), false) => quote! {
            total += 4 + ::kafka_client_protocol_core::Message::size(
                self.#field_name.as_ref().unwrap(),
                version,
            );
        },
        (OptionInner::Struct(inner_ty), true) => quote! {
            total += 1 + <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_size(
                self.#field_name.as_ref().unwrap(),
                version,
            );
        },
        (OptionInner::Struct(inner_ty), false) => quote! {
            // Classic nullable struct: i32 length + payload envelope.
            total += 4 + <#inner_ty as ::kafka_client_protocol_core::Message>::size(
                self.#field_name.as_ref().unwrap(),
                version,
            );
        },
        (OptionInner::Scalar(inner_ty), true) => quote! {
            total += <::core::option::Option<#inner_ty> as ::kafka_client_protocol_core::Message>::flexible_size(
                &self.#field_name,
                version,
            );
        },
        (OptionInner::Scalar(inner_ty), false) => quote! {
            total += <::core::option::Option<#inner_ty> as ::kafka_client_protocol_core::Message>::size(
                &self.#field_name,
                version,
            );
        },
    }
}

/// `Some` 在非可空版本上的大小（普通字段线格式）。
fn generate_option_some_raw_size(
    field_name: &syn::Ident,
    inner: &OptionInner,
    flexible: bool,
) -> TokenStream {
    match (inner, flexible) {
        (OptionInner::Vec(item), true) => quote! {
            total += compact_array_size(
                self.#field_name.as_ref().unwrap(),
                |item| <#item as ::kafka_client_protocol_core::Message>::flexible_size(item, version),
            );
        },
        (OptionInner::Vec(item), false) => quote! {
            total += array_size(
                self.#field_name.as_ref().unwrap(),
                |item| <#item as ::kafka_client_protocol_core::Message>::size(item, version),
            );
        },
        (OptionInner::String, true) => {
            quote! { total += compact_string_size(self.#field_name.as_ref().unwrap()); }
        }
        (OptionInner::String, false) => {
            quote! { total += string_size(self.#field_name.as_ref().unwrap()); }
        }
        (OptionInner::Bytes, true) => {
            quote! { total += compact_bytes_size(self.#field_name.as_ref().unwrap()); }
        }
        (OptionInner::Bytes, false) => {
            quote! { total += bytes_size(self.#field_name.as_ref().unwrap()); }
        }
        (OptionInner::EncodedAsBytes(inner_ty), true) => quote! {
            {
                let payload = <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_size(
                    self.#field_name.as_ref().unwrap(),
                    version,
                );
                total += varint_len_usize(payload.saturating_add(1)) + payload;
            }
        },
        (OptionInner::EncodedAsBytes(inner_ty), false) => quote! {
            total += 4 + <#inner_ty as ::kafka_client_protocol_core::Message>::size(
                self.#field_name.as_ref().unwrap(),
                version,
            );
        },
        (OptionInner::Struct(inner_ty) | OptionInner::Scalar(inner_ty), true) => quote! {
            total += <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_size(
                self.#field_name.as_ref().unwrap(),
                version,
            );
        },
        (OptionInner::Struct(inner_ty) | OptionInner::Scalar(inner_ty), false) => quote! {
            total += <#inner_ty as ::kafka_client_protocol_core::Message>::size(
                self.#field_name.as_ref().unwrap(),
                version,
            );
        },
    }
}

/// `None` 在非可空版本上编码为空值/默认值，其大小。
fn generate_option_default_size(inner: &OptionInner, flexible: bool) -> TokenStream {
    match (inner, flexible) {
        (OptionInner::Vec(_) | OptionInner::String | OptionInner::Bytes, true)
        | (OptionInner::EncodedAsBytes(_), true) => quote! { total += 1; },
        (OptionInner::String, false) => quote! { total += 2; },
        (OptionInner::Vec(_) | OptionInner::Bytes | OptionInner::EncodedAsBytes(_), false) => {
            quote! { total += 4; }
        }
        (OptionInner::Struct(inner_ty) | OptionInner::Scalar(inner_ty), true) => quote! {
            {
                let empty: #inner_ty = <#inner_ty as ::kafka_client_protocol_core::Message>::protocol_default();
                total += <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_size(
                    &empty,
                    version,
                );
            }
        },
        (OptionInner::Struct(inner_ty) | OptionInner::Scalar(inner_ty), false) => quote! {
            {
                let empty: #inner_ty = <#inner_ty as ::kafka_client_protocol_core::Message>::protocol_default();
                total += <#inner_ty as ::kafka_client_protocol_core::Message>::size(&empty, version);
            }
        },
    }
}

/// tagged 字段 payload 的大小（字段自身的 flexible 线格式），与
/// `encode.rs::generate_tagged_field_encode_body` 一一对应。
fn generate_tagged_field_size(field: &FieldInfo) -> TokenStream {
    let name = &field.name;

    if field.is_option() {
        let inner = field
            .option_inner()
            .expect("Option field must have an inner type");
        return match inner {
            OptionInner::Vec(item) => quote! {
                compact_array_size(
                    self.#name.as_ref().unwrap(),
                    |item| <#item as ::kafka_client_protocol_core::Message>::flexible_size(item, version),
                )
            },
            OptionInner::String => quote! { compact_nullable_string_size(&self.#name) },
            OptionInner::Bytes => quote! { compact_nullable_bytes_size(&self.#name) },
            OptionInner::EncodedAsBytes(inner_ty) => quote! {
                {
                    let payload = <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_size(
                        self.#name.as_ref().unwrap(),
                        version,
                    );
                    varint_len_usize(payload.saturating_add(1)) + payload
                }
            },
            OptionInner::Struct(inner_ty) => quote! {
                1 + <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_size(
                    self.#name.as_ref().unwrap(),
                    version,
                )
            },
            OptionInner::Scalar(inner_ty) => quote! {
                <::core::option::Option<#inner_ty> as ::kafka_client_protocol_core::Message>::flexible_size(
                    &self.#name,
                    version,
                )
            },
        };
    }

    if field.encoded_as_bytes {
        let inner_ty = &field.ty;
        return quote! {
            {
                let payload = <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_size(
                    &self.#name,
                    version,
                );
                varint_len_usize(payload.saturating_add(1)) + payload
            }
        };
    }

    quote! { self.#name.flexible_size(version) }
}
