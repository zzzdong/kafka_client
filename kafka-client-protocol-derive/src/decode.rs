// src/decode.rs
use crate::default::generate_default_value;
use crate::field::{FieldInfo, OptionInner};
use crate::version_range::VersionRange;
use proc_macro2::TokenStream;
use quote::quote;

/// 生成 decode 和 flexible_decode 方法
pub fn generate_decode(fields: &[FieldInfo], flexible_version: Option<i16>) -> TokenStream {
    let decode_method = generate_decode_single(fields, flexible_version, false);
    let flexible_decode_method = generate_decode_single(fields, flexible_version, true);

    quote! {
        #decode_method
        #flexible_decode_method
    }
}

/// 生成单个解码方法（decode 或 flexible_decode）
fn generate_decode_single(
    fields: &[FieldInfo],
    _flexible_version: Option<i16>,
    flexible: bool,
) -> TokenStream {
    let method_name = if flexible {
        syn::Ident::new("flexible_decode", proc_macro2::Span::call_site())
    } else {
        syn::Ident::new("decode", proc_macro2::Span::call_site())
    };

    let decode_fields: Vec<TokenStream> = fields
        .iter()
        .map(|field| generate_decode_field(field, flexible))
        .collect();

    let field_names: Vec<_> = fields.iter().map(|f| &f.name).collect();

    let tagged_decode = if flexible {
        let mut tagged_fields: Vec<&FieldInfo> = fields
            .iter()
            .filter(|f| f.tagged_versions.is_some())
            .collect();
        // Kafka requires tagged fields to be written in ascending tag order;
        // decoding order does not matter, but sorting keeps generated code and
        // diagnostics deterministic.
        tagged_fields.sort_by_key(|f| f.tag.unwrap_or(0));

        let tagged_assignments: Vec<TokenStream> = tagged_fields
            .iter()
            .map(|field| {
                let field_name = &field.name;
                let tag = field.tag.expect("tagged field must have a tag");
                let condition = field.versions.as_check_expr();
                let decode_body = generate_decode_body(field, true);
                let assign = quote! {
                    if let Some(__kafka_tagged) = __kafka_tagged_fields
                        .iter()
                        .find(|__kafka_t| __kafka_t.tag == #tag)
                    {
                        // Decode inside a nested block so the shadowed `buf` /
                        // payload variable names cannot collide with struct
                        // fields named `buf` / `value` / `tagged`.
                        let __kafka_tagged_value = {
                            let mut __kafka_tagged_buf = __kafka_tagged.data.clone();
                            let buf = &mut __kafka_tagged_buf;
                            let __kafka_value = { #decode_body };
                            if buf.has_remaining() {
                                return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                                    format!(
                                        "tagged field {} has {} trailing bytes",
                                        #tag,
                                        buf.remaining()
                                    ),
                                ));
                            }
                            __kafka_value
                        };
                        #field_name = __kafka_tagged_value;
                    }
                };
                if field.versions == VersionRange::All {
                    assign
                } else {
                    quote! {
                        if #condition {
                            #assign
                        }
                    }
                }
            })
            .collect();

        quote! {
            // Flexible 版本：读取 tagged fields，并把已知 tag 还原到对应字段；
            // 未知 tag 被跳过，未出现的已知 tag 保留协议默认值。
            let __kafka_tagged_fields =
                ::kafka_client_protocol_core::header::decode_tagged_fields(buf)?;
            #(#tagged_assignments)*
        }
    } else {
        TokenStream::new()
    };

    quote! {
        fn #method_name(buf: &mut ::kafka_client_protocol_core::bytes::Bytes, version: i16) -> kafka_client_protocol_core::ProtocolResult<Self> {
            use kafka_client_protocol_core::codec::*;
            use ::kafka_client_protocol_core::bytes::Buf;

            #(#decode_fields)*

            #tagged_decode

            Ok(Self {
                #(#field_names,)*
            })
        }
    }
}

/// Map a Rust scalar type to the bounds-checked reader in
/// `kafka_client_protocol_core::codec`.
fn scalar_reader(ty: &str) -> Option<&'static str> {
    Some(match ty {
        "bool" => "read_bool",
        "i8" => "read_i8",
        "u8" => "read_u8",
        "i16" => "read_i16",
        "u16" => "read_u16",
        "i32" => "read_i32",
        "u32" => "read_u32",
        "i64" => "read_i64",
        "u64" => "read_u64",
        "f64" => "read_f64",
        _ => return None,
    })
}

/// 生成字段解码体
fn generate_decode_field(field: &FieldInfo, flexible: bool) -> TokenStream {
    let field_name = &field.name;
    let condition = field.versions.as_check_expr();
    let default_expr = generate_default_value(field);

    // Tagged fields are NOT decoded inline — they appear in the tagged section
    // at the end of the struct in compact format. Declare them with their
    // protocol default here; `generate_decode_single` assigns decoded payloads
    // after the inline fields. Classic (non-flexible) messages have no tagged
    // section, so tagged fields keep their protocol default.
    if field.tagged_versions.is_some() {
        if flexible {
            return quote! {
                let mut #field_name = #default_expr;
            };
        } else {
            return quote! {
                let #field_name = #default_expr;
            };
        }
    }

    let decode_body = generate_decode_body(field, flexible);

    if field.versions == VersionRange::All {
        quote! {
            let #field_name = #decode_body;
        }
    } else {
        quote! {
            let #field_name = if #condition {
                #decode_body
            } else {
                #default_expr
            };
        }
    }
}

/// 生成字段解码体
fn generate_decode_body(field: &FieldInfo, flexible: bool) -> TokenStream {
    // encoded_as_bytes 字段：线上是 bytes（需读取长度前缀），但映射为结构化类型。
    // 可空 `Option<T>` 变体由下面的可空路径处理；非 Option 变体走普通
    // records 字节（flexible: varint(len+1)+payload；classic: i32 len+payload）。
    if field.encoded_as_bytes
        && field.is_option()
        && let Some(nullable_versions) = &field.nullable_versions
    {
        let null_condition = nullable_versions.as_check_expr();
        let inner_ty = FieldInfo::extract_option_inner(&field.ty)
            .expect("encoded_as_bytes field must be Option<T>");
        let decode_method = if flexible {
            "flexible_decode"
        } else {
            "decode"
        };
        let decode_ident = syn::Ident::new(decode_method, proc_macro2::Span::call_site());
        let batch_decode = quote! { <#inner_ty as ::kafka_client_protocol_core::Message>::#decode_ident(&mut batch_buf, version)? };
        if flexible {
            // Fetch v12+: COMPACT_NULLABLE_RECORDS → uvint N+1
            return quote! {
                if #null_condition {
                    let len = decode_unsigned_varint_checked(buf)?;
                    if len <= 1 {
                        None
                    } else {
                        let data_len = (len - 1) as usize;
                        if buf.remaining() < data_len {
                            return Err(::kafka_client_protocol_core::ProtocolError::invalid_data("encoded_as_bytes data exceeds remaining buffer"));
                        }
                        let mut batch_buf = buf.split_to(data_len);
                        Some(#batch_decode)
                    }
                } else {
                    let len = decode_unsigned_varint_checked(buf)?;
                    if len <= 1 {
                        None
                    } else {
                        let data_len = (len - 1) as usize;
                        if buf.remaining() < data_len {
                            return Err(::kafka_client_protocol_core::ProtocolError::invalid_data("encoded_as_bytes data exceeds remaining buffer"));
                        }
                        let mut batch_buf = buf.split_to(data_len);
                        Some(#batch_decode)
                    }
                }
            };
        } else {
            // Fetch v0-11: NULLABLE_RECORDS → INT32 len
            return quote! {
                if #null_condition {
                    if buf.remaining() < 4 {
                        return Err(::kafka_client_protocol_core::ProtocolError::insufficient_data(4, buf.remaining()));
                    }
                    let len = buf.get_i32();
                    if len <= 0 {
                        None
                    } else {
                        let data_len = len as usize;
                        if buf.remaining() < data_len {
                            return Err(::kafka_client_protocol_core::ProtocolError::invalid_data("encoded_as_bytes data exceeds remaining buffer"));
                        }
                        let mut batch_buf = buf.split_to(data_len);
                        Some(#batch_decode)
                    }
                } else {
                    if buf.remaining() < 4 {
                        return Err(::kafka_client_protocol_core::ProtocolError::insufficient_data(4, buf.remaining()));
                    }
                    let len = buf.get_i32();
                    if len < 0 {
                        return Err(::kafka_client_protocol_core::ProtocolError::invalid_data("unexpected negative length for non-nullable records"));
                    }
                    let data_len = len as usize;
                    if buf.remaining() < data_len {
                        return Err(::kafka_client_protocol_core::ProtocolError::invalid_data("encoded_as_bytes data exceeds remaining buffer"));
                    }
                    let mut batch_buf = buf.split_to(data_len);
                    Some(#batch_decode)
                }
            };
        }
    }

    if field.encoded_as_bytes && !field.is_option() {
        return generate_non_option_encoded_as_bytes_decode(field, flexible);
    }

    // Option 类型特殊处理：按内层类型的 Kafka 线格式解码，必须与 encode/size
    // 使用完全相同的分支。
    if field.is_option() {
        let inner = field
            .option_inner()
            .expect("Option field must have an inner type");
        return generate_option_decode(field, &inner, flexible);
    }

    generate_decode_body_inner(field, flexible)
}

/// 非 `Option` 的 `encoded_as_bytes` 字段（如 `FetchSnapshotResponse` 的
/// `unaligned_records: RecordBatch`）：线上是 records 字节块，而不是裸
/// `RecordBatch` 编码。
fn generate_non_option_encoded_as_bytes_decode(field: &FieldInfo, flexible: bool) -> TokenStream {
    let inner_ty = &field.ty;
    if flexible {
        quote! {
            {
                let len = decode_unsigned_varint_checked(buf)? as usize;
                if len == 0 {
                    return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                        "null compact records for non-nullable field",
                    ));
                }
                let data_len = len - 1;
                if buf.remaining() < data_len {
                    return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                        "encoded_as_bytes data exceeds remaining buffer",
                    ));
                }
                let mut batch_buf = buf.split_to(data_len);
                <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_decode(&mut batch_buf, version)?
            }
        }
    } else {
        quote! {
            {
                let len = read_i32(buf)?;
                if len < 0 {
                    return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                        "unexpected negative length for non-nullable records",
                    ));
                }
                let data_len = len as usize;
                if buf.remaining() < data_len {
                    return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                        "encoded_as_bytes data exceeds remaining buffer",
                    ));
                }
                let mut batch_buf = buf.split_to(data_len);
                <#inner_ty as ::kafka_client_protocol_core::Message>::decode(&mut batch_buf, version)?
            }
        }
    }
}

/// 生成 `Option<T>` 字段的解码体（返回 `Option<Inner>`）。
///
/// 可空版本上读取该类型的 null 标记：classic string 用 INT16 长度 -1，
/// classic 其它类型用 INT32 长度 -1，compact 用 varint 0；compact 可空 struct
/// 用单字节 marker（负数 = null，非负 = 存在，Kafka 写 -1/1）。非可空版本按
/// 普通字段解码并包成 `Some`。
fn generate_option_decode(field: &FieldInfo, inner: &OptionInner, flexible: bool) -> TokenStream {
    let may_be_null = field
        .nullable_versions
        .as_ref()
        .map(|v| v.as_check_expr())
        .unwrap_or_else(|| quote! { true });

    let nullable_decode = generate_option_nullable_decode(inner, flexible);
    let raw_decode = generate_option_raw_decode(inner, flexible);

    quote! {
        if #may_be_null {
            #nullable_decode
        } else {
            Some(#raw_decode)
        }
    }
}

/// 可空版本上读取 `Option<Inner>`。
fn generate_option_nullable_decode(inner: &OptionInner, flexible: bool) -> TokenStream {
    match (inner, flexible) {
        (OptionInner::Vec(item), true) => quote! {
            decode_compact_nullable_array(buf, |b| <#item as ::kafka_client_protocol_core::Message>::flexible_decode(b, version))?
        },
        (OptionInner::Vec(item), false) => quote! {
            decode_nullable_array(buf, |b| <#item as ::kafka_client_protocol_core::Message>::decode(b, version))?
        },
        (OptionInner::String, true) => quote! { decode_compact_nullable_string(buf)? },
        (OptionInner::String, false) => quote! { decode_nullable_string(buf)? },
        (OptionInner::Bytes, true) => quote! { decode_compact_nullable_bytes(buf)? },
        (OptionInner::Bytes, false) => quote! { decode_nullable_bytes(buf)? },
        (OptionInner::EncodedAsBytes(inner_ty), true) => quote! {
            {
                let len = decode_unsigned_varint_checked(buf)? as usize;
                // Keep the historical lenient behavior shared with the
                // fetch-response path: null (0) and empty (1) both map to None.
                if len <= 1 {
                    None
                } else {
                    let data_len = len - 1;
                    if buf.remaining() < data_len {
                        return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                            "encoded_as_bytes data exceeds remaining buffer",
                        ));
                    }
                    let mut batch_buf = buf.split_to(data_len);
                    Some(<#inner_ty as ::kafka_client_protocol_core::Message>::flexible_decode(&mut batch_buf, version)?)
                }
            }
        },
        (OptionInner::EncodedAsBytes(inner_ty), false) => quote! {
            {
                let len = read_i32(buf)?;
                // Empty (0) or null (<0) records payloads both map to None;
                // a non-null empty payload cannot contain a RecordBatch.
                if len <= 0 {
                    None
                } else {
                    let data_len = len as usize;
                    if buf.remaining() < data_len {
                        return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                            "encoded_as_bytes data exceeds remaining buffer",
                        ));
                    }
                    let mut batch_buf = buf.split_to(data_len);
                    Some(<#inner_ty as ::kafka_client_protocol_core::Message>::decode(&mut batch_buf, version)?)
                }
            }
        },
        (OptionInner::Struct(inner_ty), true) => quote! {
            {
                // Kafka compact nullable struct: one signed marker byte,
                // negative = null, non-negative (canonical 1) = present.
                let marker = read_i8(buf)?;
                if marker < 0 {
                    None
                } else {
                    Some(<#inner_ty as ::kafka_client_protocol_core::Message>::flexible_decode(buf, version)?)
                }
            }
        },
        (OptionInner::Struct(inner_ty), false) => quote! {
            <::core::option::Option<#inner_ty> as ::kafka_client_protocol_core::Message>::decode(buf, version)?
        },
        (OptionInner::Scalar(inner_ty), true) => quote! {
            <::core::option::Option<#inner_ty> as ::kafka_client_protocol_core::Message>::flexible_decode(buf, version)?
        },
        (OptionInner::Scalar(inner_ty), false) => quote! {
            <::core::option::Option<#inner_ty> as ::kafka_client_protocol_core::Message>::decode(buf, version)?
        },
    }
}

/// 非可空版本上按普通字段线格式读取 `Inner`。
fn generate_option_raw_decode(inner: &OptionInner, flexible: bool) -> TokenStream {
    match (inner, flexible) {
        (OptionInner::Vec(item), true) => quote! {
            decode_compact_array(buf, |b| <#item as ::kafka_client_protocol_core::Message>::flexible_decode(b, version))?
        },
        (OptionInner::Vec(item), false) => quote! {
            decode_array(buf, |b| <#item as ::kafka_client_protocol_core::Message>::decode(b, version))?
        },
        (OptionInner::String, true) => quote! { decode_compact_string(buf)? },
        (OptionInner::String, false) => quote! { decode_string(buf)? },
        (OptionInner::Bytes, true) => quote! { decode_compact_bytes(buf)? },
        (OptionInner::Bytes, false) => quote! { decode_bytes(buf)? },
        (OptionInner::EncodedAsBytes(inner_ty), true) => quote! {
            {
                let len = decode_unsigned_varint_checked(buf)? as usize;
                if len == 0 {
                    return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                        "null compact records for non-nullable field",
                    ));
                }
                let data_len = len - 1;
                if buf.remaining() < data_len {
                    return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                        "encoded_as_bytes data exceeds remaining buffer",
                    ));
                }
                let mut batch_buf = buf.split_to(data_len);
                <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_decode(&mut batch_buf, version)?
            }
        },
        (OptionInner::EncodedAsBytes(inner_ty), false) => quote! {
            {
                let len = read_i32(buf)?;
                if len < 0 {
                    return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                        "unexpected negative length for non-nullable records",
                    ));
                }
                let data_len = len as usize;
                if buf.remaining() < data_len {
                    return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                        "encoded_as_bytes data exceeds remaining buffer",
                    ));
                }
                let mut batch_buf = buf.split_to(data_len);
                <#inner_ty as ::kafka_client_protocol_core::Message>::decode(&mut batch_buf, version)?
            }
        },
        (OptionInner::Struct(inner_ty) | OptionInner::Scalar(inner_ty), true) => quote! {
            <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_decode(buf, version)?
        },
        (OptionInner::Struct(inner_ty) | OptionInner::Scalar(inner_ty), false) => quote! {
            <#inner_ty as ::kafka_client_protocol_core::Message>::decode(buf, version)?
        },
    }
}

/// 生成内部类型的解码体
fn generate_decode_body_inner(field: &FieldInfo, flexible: bool) -> TokenStream {
    let ty = &field.ty;

    // 移除可能的 Option 包装
    let inner_ty = if let Some(inner) = FieldInfo::extract_option_inner(ty) {
        inner
    } else {
        ty.clone()
    };

    // 检查是否是 Vec 类型
    if let Some(vec_inner_ty) = FieldInfo::extract_vec_inner(&inner_ty) {
        let decode_fn = if flexible {
            "decode_compact_array"
        } else {
            "decode_array"
        };
        let decode_ident = syn::Ident::new(decode_fn, proc_macro2::Span::call_site());
        let item_decode_method = if flexible {
            syn::Ident::new("flexible_decode", proc_macro2::Span::call_site())
        } else {
            syn::Ident::new("decode", proc_macro2::Span::call_site())
        };
        quote! {
            #decode_ident(buf, |b| <#vec_inner_ty as ::kafka_client_protocol_core::Message>::#item_decode_method(b, version))?
        }
    } else {
        // 对于非 Vec 类型，按线格式类型名（忽略路径限定）比较
        let inner_ty_str = FieldInfo::wire_type_name(&inner_ty);

        // 根据类型生成解码代码
        if inner_ty_str == "String" {
            let decode_fn = if flexible {
                "decode_compact_string"
            } else {
                "decode_string"
            };
            let fn_ident = syn::Ident::new(decode_fn, proc_macro2::Span::call_site());
            quote! { #fn_ident(buf)? }
        } else if inner_ty_str == "Bytes" {
            let decode_fn = if flexible {
                "decode_compact_bytes"
            } else {
                "decode_bytes"
            };
            let fn_ident = syn::Ident::new(decode_fn, proc_macro2::Span::call_site());
            quote! { #fn_ident(buf)? }
        } else if let Some(reader) = scalar_reader(&inner_ty_str) {
            let ident = syn::Ident::new(reader, proc_macro2::Span::call_site());
            quote! { #ident(buf)? }
        } else if inner_ty_str == "Uuid" {
            let decode_method = if flexible {
                syn::Ident::new("flexible_decode", proc_macro2::Span::call_site())
            } else {
                syn::Ident::new("decode", proc_macro2::Span::call_site())
            };
            quote! { <uuid::Uuid as ::kafka_client_protocol_core::Message>::#decode_method(buf, version)? }
        } else {
            let decode_method = if flexible {
                syn::Ident::new("flexible_decode", proc_macro2::Span::call_site())
            } else {
                syn::Ident::new("decode", proc_macro2::Span::call_site())
            };
            // Use the original type tokens so path-qualified/custom types
            // (`crate::Foo`, `my_mod::Bar<T>`) do not need to be a bare Ident.
            quote! { <#inner_ty as ::kafka_client_protocol_core::Message>::#decode_method(buf, version)? }
        }
    }
}
