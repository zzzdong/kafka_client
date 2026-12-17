// src/encode.rs
use crate::default::tagged_presence_expr;
use crate::field::{FieldInfo, OptionInner};
use crate::version_range::VersionRange;
use proc_macro2::TokenStream;
use quote::quote;

/// 生成 encode 和 flexible_encode 方法
pub fn generate_encode(fields: &[FieldInfo], flexible_version: Option<i16>) -> TokenStream {
    let encode_method = generate_encode_single(fields, flexible_version, false);
    let flexible_encode_method = generate_encode_single(fields, flexible_version, true);

    quote! {
        #encode_method
        #flexible_encode_method
    }
}

/// 生成单个编码方法（encode 或 flexible_encode）
fn generate_encode_single(
    fields: &[FieldInfo],
    _flexible_version: Option<i16>,
    flexible: bool,
) -> TokenStream {
    let method_name = if flexible {
        syn::Ident::new("flexible_encode", proc_macro2::Span::call_site())
    } else {
        syn::Ident::new("encode", proc_macro2::Span::call_site())
    };

    let inline_fields: Vec<TokenStream> = fields
        .iter()
        .filter(|f| f.tagged_versions.is_none())
        .map(|field| generate_encode_field_inline(field, flexible))
        .collect();

    // Tagged fields are only emitted in flexible mode. Kafka writes them in
    // ascending tag order; the tag payload is the field's own flexible wire
    // format (not the `Option<T>` envelope). A tag is omitted when the value
    // equals the field's protocol default.
    let tagged_fields: Vec<&FieldInfo> = if flexible {
        let mut tagged: Vec<&FieldInfo> = fields
            .iter()
            .filter(|f| f.tagged_versions.is_some())
            .collect();
        tagged.sort_by_key(|f| f.tag.unwrap_or(0));
        tagged
    } else {
        Vec::new()
    };

    let tagged_check: Vec<TokenStream> = tagged_fields
        .iter()
        .map(|field| {
            let condition = field.versions.as_check_expr();
            let presence = tagged_presence_expr(field);
            quote! {
                if #condition && #presence {
                    tagged_count += 1;
                }
            }
        })
        .collect();

    let tagged_encode: Vec<TokenStream> = tagged_fields
        .iter()
        .map(|field| {
            let condition = field.versions.as_check_expr();
            let presence = tagged_presence_expr(field);
            let tag = field.tag.expect("tagged field must have a tag");
            let encode_body = generate_tagged_field_encode_body(field);

            quote! {
                if #condition && #presence {
                    let mut field_buf = ::kafka_client_protocol_core::bytes::BytesMut::new();
                    #encode_body
                    if field_buf.len() > u32::MAX as usize {
                        return Err(kafka_client_protocol_core::ProtocolError::invalid_data(
                            "tagged field payload exceeds u32::MAX bytes",
                        ));
                    }
                    encode_unsigned_varint(&mut tagged_buf, #tag);
                    // Kafka tagged fields use the raw byte length, not the
                    // compact `len + 1` convention.
                    encode_unsigned_varint(&mut tagged_buf, field_buf.len() as u32);
                    tagged_buf.extend_from_slice(&field_buf);
                }
            }
        })
        .collect();

    // 灵活版本 tagged 字段处理
    let tagged_section = if flexible {
        quote! {
            let mut tagged_count = 0u32;
            #(#tagged_check)*
            encode_unsigned_varint(buf, tagged_count);
            if tagged_count > 0 {
                let mut tagged_buf = ::kafka_client_protocol_core::bytes::BytesMut::new();
                #(#tagged_encode)*
                buf.extend_from_slice(&tagged_buf);
            }
        }
    } else {
        TokenStream::new()
    };

    quote! {
        fn #method_name(&self, buf: &mut ::kafka_client_protocol_core::bytes::BytesMut, version: i16) -> kafka_client_protocol_core::ProtocolResult<()> {
            use kafka_client_protocol_core::codec::*;
            use ::kafka_client_protocol_core::bytes::BufMut;

            #(#inline_fields)*

            #tagged_section

            Ok(())
        }
    }
}

/// 生成内联字段（非 tagged）的编码代码
fn generate_encode_field_inline(field: &FieldInfo, flexible: bool) -> TokenStream {
    let condition = field.versions.as_check_expr();
    let encode_body = generate_encode_body(field, flexible);

    if field.versions == VersionRange::All {
        encode_body
    } else {
        quote! {
            if #condition {
                #encode_body
            }
        }
    }
}

/// 生成字段编码体
fn generate_encode_body(field: &FieldInfo, flexible: bool) -> TokenStream {
    let field_name = &field.name;

    // 非 Option 的 encoded_as_bytes 字段（如 FetchSnapshotResponse 的
    // unaligned_records: RecordBatch）：线上是 records 字节块，需要 bytes 长度
    // 前缀（flexible: varint(len+1)+payload；classic: i32 len+payload）。
    if field.encoded_as_bytes && !field.is_option() {
        let inner_ty = &field.ty;
        if flexible {
            return quote! {
                let mut batch_buf = ::kafka_client_protocol_core::bytes::BytesMut::new();
                <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_encode(&self.#field_name, &mut batch_buf, version)?;
                encode_unsigned_varint(buf, batch_buf.len() as u32 + 1);
                buf.extend_from_slice(&batch_buf);
            };
        }
        return quote! {
            let mut batch_buf = ::kafka_client_protocol_core::bytes::BytesMut::new();
            <#inner_ty as ::kafka_client_protocol_core::Message>::encode(&self.#field_name, &mut batch_buf, version)?;
            buf.put_i32(batch_buf.len() as i32);
            buf.extend_from_slice(&batch_buf);
        };
    }

    // Option 类型特殊处理：按内层类型的 Kafka 线格式编码，必须与 decode/size
    // 使用完全相同的分支。
    if field.is_option() {
        let inner = field
            .option_inner()
            .expect("Option field must have an inner type");
        return generate_option_encode(field, &inner, flexible);
    }

    // 根据类型生成编码代码
    if field.is_string() {
        let encode_fn = if flexible {
            "encode_compact_string"
        } else {
            "encode_string"
        };
        let fn_ident = syn::Ident::new(encode_fn, proc_macro2::Span::call_site());
        quote! {
            #fn_ident(buf, &self.#field_name);
        }
    } else if field.is_bytes() {
        let encode_fn = if flexible {
            "encode_compact_bytes"
        } else {
            "encode_bytes"
        };
        let fn_ident = syn::Ident::new(encode_fn, proc_macro2::Span::call_site());
        quote! {
            #fn_ident(buf, &self.#field_name);
        }
    } else if field.is_vec() {
        let array_fn = if flexible {
            "encode_compact_array"
        } else {
            "encode_array"
        };
        let array_ident = syn::Ident::new(array_fn, proc_macro2::Span::call_site());
        let item_encode = if flexible {
            quote! { item.flexible_encode(b, version)?; }
        } else {
            quote! { item.encode(b, version)?; }
        };
        quote! {
            #array_ident(buf, &self.#field_name, |b, item| -> kafka_client_protocol_core::ProtocolResult<()> {
                #item_encode
                Ok(())
            })?;
        }
    } else if field.is_bool() {
        quote! { buf.put_i8(self.#field_name as i8); }
    } else if field.is_integer() {
        let ty_str = FieldInfo::wire_type_name(&field.ty);
        let put_method = format!("put_{}", ty_str);
        let put_ident = syn::Ident::new(&put_method, proc_macro2::Span::call_site());
        quote! { buf.#put_ident(self.#field_name); }
    } else if field.is_float() {
        quote! { buf.put_f64(self.#field_name); }
    } else if field.is_uuid() {
        let encode_call = if flexible {
            quote! { self.#field_name.flexible_encode(buf, version)?; }
        } else {
            quote! { self.#field_name.encode(buf, version)?; }
        };
        quote! { #encode_call }
    } else {
        // 默认：使用 Message trait 的 encode
        let encode_call = if flexible {
            quote! { self.#field_name.flexible_encode(buf, version)?; }
        } else {
            quote! { self.#field_name.encode(buf, version)?; }
        };
        quote! { #encode_call }
    }
}

/// 生成 `Option<T>` 字段的编码体。
///
/// 线格式语义（与 decode/size 严格对应）：
/// - 可空版本（`nullable_versions`，缺省视为所有版本可空）+ `None`：
///   classic 写 -1/i16(-1)，flexible 写 varint(0)。
/// - 可空版本 + `Some`：按内层类型的可空线格式（nullable string/bytes/array；
///   flexible 可空 struct 用单字节 marker（-1 = null、1 = 存在）；标量用
///   `Option<T>` 封套）。
/// - 非可空版本：按普通字段线格式；`None` 编码为空/默认值而不是 null。
fn generate_option_encode(field: &FieldInfo, inner: &OptionInner, flexible: bool) -> TokenStream {
    let field_name = &field.name;
    let may_be_null = field
        .nullable_versions
        .as_ref()
        .map(|v| v.as_check_expr())
        .unwrap_or_else(|| quote! { true });

    let null_encode = generate_option_null_encode(inner, flexible);
    let nullable_some_encode = generate_option_some_nullable_encode(field_name, inner, flexible);
    let raw_some_encode = generate_option_some_raw_encode(field_name, inner, flexible);
    let default_encode = generate_option_default_encode(inner, flexible);

    quote! {
        if #may_be_null {
            if self.#field_name.is_none() {
                #null_encode
            } else {
                #nullable_some_encode
            }
        } else if self.#field_name.is_none() {
            // 该版本下字段非可空：编码默认（空）值，而不是 null 标记。
            #default_encode
        } else {
            #raw_some_encode
        }
    }
}

/// `None` 在可空版本上的 null 标记。
fn generate_option_null_encode(inner: &OptionInner, flexible: bool) -> TokenStream {
    if flexible {
        return match inner {
            // Kafka compact nullable struct: a single signed byte, negative =
            // null (Kafka writes -1 / 0xFF).
            OptionInner::Struct(_) => quote! { buf.put_i8(-1); },
            _ => quote! { encode_unsigned_varint(buf, 0); },
        };
    }
    match inner {
        OptionInner::String => quote! { buf.put_i16(-1); },
        _ => quote! { buf.put_i32(-1); },
    }
}

/// `Some` 在可空版本上的编码（内层类型的可空线格式）。
fn generate_option_some_nullable_encode(
    field_name: &syn::Ident,
    inner: &OptionInner,
    flexible: bool,
) -> TokenStream {
    match (inner, flexible) {
        (OptionInner::Vec(_), true) => quote! {
            encode_compact_array(buf, self.#field_name.as_ref().unwrap(), |b, item| -> kafka_client_protocol_core::ProtocolResult<()> {
                item.flexible_encode(b, version)?;
                Ok(())
            })?;
        },
        (OptionInner::Vec(_), false) => quote! {
            encode_array(buf, self.#field_name.as_ref().unwrap(), |b, item| -> kafka_client_protocol_core::ProtocolResult<()> {
                item.encode(b, version)?;
                Ok(())
            })?;
        },
        (OptionInner::String, true) => {
            quote! { encode_compact_nullable_string(buf, &self.#field_name); }
        }
        (OptionInner::String, false) => quote! { encode_nullable_string(buf, &self.#field_name); },
        (OptionInner::Bytes, true) => {
            quote! { encode_compact_nullable_bytes(buf, &self.#field_name); }
        }
        (OptionInner::Bytes, false) => quote! { encode_nullable_bytes(buf, &self.#field_name); },
        (OptionInner::EncodedAsBytes(_), true) => quote! {
            let batch = self.#field_name.as_ref().unwrap();
            let mut batch_buf = ::kafka_client_protocol_core::bytes::BytesMut::new();
            ::kafka_client_protocol_core::Message::flexible_encode(batch, &mut batch_buf, version)?;
            encode_unsigned_varint(buf, batch_buf.len() as u32 + 1);
            buf.extend_from_slice(&batch_buf);
        },
        (OptionInner::EncodedAsBytes(_), false) => quote! {
            let batch = self.#field_name.as_ref().unwrap();
            let mut batch_buf = ::kafka_client_protocol_core::bytes::BytesMut::new();
            ::kafka_client_protocol_core::Message::encode(batch, &mut batch_buf, version)?;
            buf.put_i32(batch_buf.len() as i32);
            buf.extend_from_slice(&batch_buf);
        },
        (OptionInner::Struct(_), true) => quote! {
            // Kafka compact nullable struct: marker byte 1 (non-negative =
            // present) followed by the struct fields.
            buf.put_i8(1);
            ::kafka_client_protocol_core::Message::flexible_encode(self.#field_name.as_ref().unwrap(), buf, version)?;
        },
        (OptionInner::Struct(_), false) => quote! {
            // Classic Kafka has no nullable struct wire type; use the
            // self-describing nullable-body envelope (i32 len + payload).
            ::kafka_client_protocol_core::Message::encode(&self.#field_name, buf, version)?;
        },
        (OptionInner::Scalar(_), true) => quote! {
            ::kafka_client_protocol_core::Message::flexible_encode(&self.#field_name, buf, version)?;
        },
        (OptionInner::Scalar(_), false) => quote! {
            ::kafka_client_protocol_core::Message::encode(&self.#field_name, buf, version)?;
        },
    }
}

/// `Some` 在非可空版本上的编码（普通字段线格式）。
fn generate_option_some_raw_encode(
    field_name: &syn::Ident,
    inner: &OptionInner,
    flexible: bool,
) -> TokenStream {
    match (inner, flexible) {
        (OptionInner::Vec(_), true) => quote! {
            encode_compact_array(buf, self.#field_name.as_ref().unwrap(), |b, item| -> kafka_client_protocol_core::ProtocolResult<()> {
                item.flexible_encode(b, version)?;
                Ok(())
            })?;
        },
        (OptionInner::Vec(_), false) => quote! {
            encode_array(buf, self.#field_name.as_ref().unwrap(), |b, item| -> kafka_client_protocol_core::ProtocolResult<()> {
                item.encode(b, version)?;
                Ok(())
            })?;
        },
        (OptionInner::String, true) => {
            quote! { encode_compact_string(buf, self.#field_name.as_ref().unwrap()); }
        }
        (OptionInner::String, false) => {
            quote! { encode_string(buf, self.#field_name.as_ref().unwrap()); }
        }
        (OptionInner::Bytes, true) => {
            quote! { encode_compact_bytes(buf, self.#field_name.as_ref().unwrap()); }
        }
        (OptionInner::Bytes, false) => {
            quote! { encode_bytes(buf, self.#field_name.as_ref().unwrap()); }
        }
        (OptionInner::EncodedAsBytes(_), true) => quote! {
            let batch = self.#field_name.as_ref().unwrap();
            let mut batch_buf = ::kafka_client_protocol_core::bytes::BytesMut::new();
            ::kafka_client_protocol_core::Message::flexible_encode(batch, &mut batch_buf, version)?;
            encode_unsigned_varint(buf, batch_buf.len() as u32 + 1);
            buf.extend_from_slice(&batch_buf);
        },
        (OptionInner::EncodedAsBytes(_), false) => quote! {
            let batch = self.#field_name.as_ref().unwrap();
            let mut batch_buf = ::kafka_client_protocol_core::bytes::BytesMut::new();
            ::kafka_client_protocol_core::Message::encode(batch, &mut batch_buf, version)?;
            buf.put_i32(batch_buf.len() as i32);
            buf.extend_from_slice(&batch_buf);
        },
        (OptionInner::Struct(_) | OptionInner::Scalar(_), true) => quote! {
            ::kafka_client_protocol_core::Message::flexible_encode(self.#field_name.as_ref().unwrap(), buf, version)?;
        },
        (OptionInner::Struct(_) | OptionInner::Scalar(_), false) => quote! {
            ::kafka_client_protocol_core::Message::encode(self.#field_name.as_ref().unwrap(), buf, version)?;
        },
    }
}

/// `None` 在非可空版本上的编码（空值/默认值，不是 null）。
fn generate_option_default_encode(inner: &OptionInner, flexible: bool) -> TokenStream {
    match (inner, flexible) {
        (OptionInner::Vec(_) | OptionInner::String | OptionInner::Bytes, true)
        | (OptionInner::EncodedAsBytes(_), true) => quote! { encode_unsigned_varint(buf, 1); },
        (OptionInner::String, false) => quote! { buf.put_i16(0); },
        (OptionInner::Vec(_) | OptionInner::Bytes | OptionInner::EncodedAsBytes(_), false) => {
            quote! { buf.put_i32(0); }
        }
        (OptionInner::Struct(ty) | OptionInner::Scalar(ty), true) => quote! {
            let empty: #ty = <#ty as ::kafka_client_protocol_core::Message>::protocol_default();
            ::kafka_client_protocol_core::Message::flexible_encode(&empty, buf, version)?;
        },
        (OptionInner::Struct(ty) | OptionInner::Scalar(ty), false) => quote! {
            let empty: #ty = <#ty as ::kafka_client_protocol_core::Message>::protocol_default();
            ::kafka_client_protocol_core::Message::encode(&empty, buf, version)?;
        },
    }
}

/// 生成 tagged 字段的 payload 编码（字段自身的 flexible 线格式）。
///
/// tag payload 是字段在原位置的 compact 线格式，而不是 `Option<T>` 的
/// “可空消息体”封套：
/// - `Option<String>` → compact nullable string（`uvint(len+1)+bytes`）；
/// - `Option<Bytes>` → compact nullable bytes；
/// - `Option<Vec<T>>` → compact array（`uvint(count+1)+items`）；
/// - `Option<encoded_as_bytes>` → `uvint(len+1)+payload`；
/// - `Option<Struct>` → Kafka 单字节 marker（1）+ 结构体字段；
/// - 非 Option → 字段自身 `flexible_encode`（compact string/array、结构体字段、
///   原始标量/Uuid 字节）。
///
/// 调用方只在字段存在（值不等于协议默认值）时调用，因此 `None` 分支不会执行。
fn generate_tagged_field_encode_body(field: &FieldInfo) -> TokenStream {
    let name = &field.name;

    if field.is_option() {
        let inner = field
            .option_inner()
            .expect("Option field must have an inner type");
        return match inner {
            OptionInner::Vec(_) => quote! {
                encode_compact_array(&mut field_buf, self.#name.as_ref().unwrap(), |b, item| -> kafka_client_protocol_core::ProtocolResult<()> {
                    item.flexible_encode(b, version)?;
                    Ok(())
                })?;
            },
            OptionInner::String => {
                quote! { encode_compact_nullable_string(&mut field_buf, &self.#name); }
            }
            OptionInner::Bytes => {
                quote! { encode_compact_nullable_bytes(&mut field_buf, &self.#name); }
            }
            OptionInner::EncodedAsBytes(_) => quote! {
                let batch = self.#name.as_ref().unwrap();
                let mut batch_buf = ::kafka_client_protocol_core::bytes::BytesMut::new();
                ::kafka_client_protocol_core::Message::flexible_encode(batch, &mut batch_buf, version)?;
                encode_unsigned_varint(&mut field_buf, batch_buf.len() as u32 + 1);
                field_buf.extend_from_slice(&batch_buf);
            },
            OptionInner::Struct(inner_ty) => quote! {
                field_buf.put_i8(1);
                <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_encode(self.#name.as_ref().unwrap(), &mut field_buf, version)?;
            },
            OptionInner::Scalar(_) => quote! {
                ::kafka_client_protocol_core::Message::flexible_encode(&self.#name, &mut field_buf, version)?;
            },
        };
    }

    if field.encoded_as_bytes {
        let inner_ty = &field.ty;
        return quote! {
            let mut batch_buf = ::kafka_client_protocol_core::bytes::BytesMut::new();
            <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_encode(&self.#name, &mut batch_buf, version)?;
            encode_unsigned_varint(&mut field_buf, batch_buf.len() as u32 + 1);
            field_buf.extend_from_slice(&batch_buf);
        };
    }

    quote! { self.#name.flexible_encode(&mut field_buf, version)?; }
}
