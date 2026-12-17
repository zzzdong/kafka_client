// src/decode.rs
use crate::default::generate_default_value;
use crate::field::{FieldInfo, OptionInner};
use crate::version_range::VersionRange;
use proc_macro2::TokenStream;
use quote::quote;

/// Generate the decode and flexible_decode methods
pub fn generate_decode(fields: &[FieldInfo]) -> TokenStream {
    let decode_method = generate_decode_single(fields, false);
    let flexible_decode_method = generate_decode_single(fields, true);

    quote! {
        #decode_method
        #flexible_decode_method
    }
}

/// Generate a single decoding method (decode or flexible_decode)
fn generate_decode_single(fields: &[FieldInfo], flexible: bool) -> TokenStream {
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
                let tag = field.tag.expect("tagged field must have a tag: fields with tagged_versions must declare tag = N");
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
            // Flexible versions: read tagged fields and restore known tags into
            // the corresponding fields; unknown tags are skipped and absent
            // known tags keep their protocol default.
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

/// Generate the field decoding body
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

/// Generate the field decoding body
fn generate_decode_body(field: &FieldInfo, flexible: bool) -> TokenStream {
    // encoded_as_bytes fields: on the wire they are bytes (with a length
    // prefix), but mapped to a structured type. The nullable `Option<T>`
    // variant is handled by the nullable path below; the non-Option variant
    // uses plain records bytes (flexible: varint(len+1)+payload; classic:
    // i32 len+payload).
    if field.encoded_as_bytes
        && field.is_option()
        && let Some(nullable_versions) = &field.nullable_versions
    {
        let null_condition = nullable_versions.as_check_expr();
        let inner_ty = FieldInfo::extract_option_inner(&field.ty)
            .expect("encoded_as_bytes field must be Option<T>: derive invariant for nullable encoded_as_bytes fields");
        let nullable_decode = generate_option_encoded_as_bytes_decode(&inner_ty, flexible, true);
        let raw_decode = generate_option_encoded_as_bytes_decode(&inner_ty, flexible, false);
        return quote! {
            if #null_condition {
                #nullable_decode
            } else {
                #raw_decode
            }
        };
    }

    if field.encoded_as_bytes && !field.is_option() {
        return generate_non_option_encoded_as_bytes_decode(field, flexible);
    }

    // Special handling for Option types: decode using the inner type's Kafka
    // wire format, and use exactly the same branches as encode/size.
    if field.is_option() {
        let inner = field
            .option_inner()
            .expect("Option field must have an inner type: derive invariant for Option<T>");
        return generate_option_decode(field, &inner, flexible);
    }

    generate_decode_body_inner(field, flexible)
}

/// Non-`Option` `encoded_as_bytes` fields (for example `FetchSnapshotResponse`'s
/// `unaligned_records: RecordBatch`): on the wire these are records byte blocks,
/// not a bare `RecordBatch` encoding.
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

/// Decode an `Option<encoded_as_bytes>` field: read the bytes length prefix,
/// split the payload off `buf` and decode its value.
///
/// Null/empty semantics (unchanged from the single-batch implementation):
/// * nullable versions: classic `len <= 0` and compact `len <= 1` map to
///   `None` (both the null marker and a zero-length payload); the returned
///   expression has type `Option<Inner>`;
/// * non-nullable versions: a negative classic length / compact null marker is
///   a protocol error, and an empty payload decodes to `Some(vec![])` for
///   `Vec<T>` (or fails for a single-`T` element); the returned expression also
///   has type `Option<Inner>`.
fn generate_option_encoded_as_bytes_decode(
    inner_ty: &syn::Type,
    flexible: bool,
    nullable: bool,
) -> TokenStream {
    let value = generate_encoded_as_bytes_decode_value(inner_ty, flexible);
    let is_vec = FieldInfo::extract_vec_inner(inner_ty).is_some();
    if flexible {
        if nullable {
            // Fetch v12+: COMPACT_NULLABLE_RECORDS -> uvint N+1
            quote! {
                {
                    let len = decode_unsigned_varint_checked(buf)?;
                    if len <= 1 {
                        None
                    } else {
                        let data_len = (len - 1) as usize;
                        if buf.remaining() < data_len {
                            return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                                "encoded_as_bytes data exceeds remaining buffer",
                            ));
                        }
                        let mut batch_buf = buf.split_to(data_len);
                        Some(#value)
                    }
                }
            }
        } else {
            if is_vec {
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
                        Some(#value)
                    }
                }
            } else {
                // Single element: keep the historical lenient rule for
                // non-nullable versions — the compact null marker (0) and an
                // empty payload (1) both map to `None` (e.g. an empty
                // `ShareFetchResponse` records field is written as length 0).
                quote! {
                    {
                        let len = decode_unsigned_varint_checked(buf)? as usize;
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
                            Some(#value)
                        }
                    }
                }
            }
        }
    } else if nullable {
        // Fetch v0-11: NULLABLE_RECORDS -> INT32 len
        quote! {
            {
                if buf.remaining() < 4 {
                    return Err(::kafka_client_protocol_core::ProtocolError::insufficient_data(
                        4,
                        buf.remaining(),
                    ));
                }
                let len = buf.get_i32();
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
                    Some(#value)
                }
            }
        }
    } else {
        quote! {
            {
                if buf.remaining() < 4 {
                    return Err(::kafka_client_protocol_core::ProtocolError::insufficient_data(
                        4,
                        buf.remaining(),
                    ));
                }
                let len = buf.get_i32();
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
                Some(#value)
            }
        }
    }
}

/// Decode the value carried by an `encoded_as_bytes` payload from `batch_buf`.
///
/// * `Vec<T>`: decode `T` values back-to-back until the payload is exhausted.
///   Every byte must belong to a complete element — trailing garbage or a
///   truncated final element surfaces as a [`ProtocolError`] instead of being
///   silently dropped (the old single-`RecordBatch` decode ignored trailing
///   bytes and lost every batch after the first). A decode that consumes no
///   bytes is rejected so the loop always terminates.
/// * `T`: decode exactly one element.
fn generate_encoded_as_bytes_decode_value(inner_ty: &syn::Type, flexible: bool) -> TokenStream {
    let decode_method = if flexible {
        syn::Ident::new("flexible_decode", proc_macro2::Span::call_site())
    } else {
        syn::Ident::new("decode", proc_macro2::Span::call_site())
    };
    if let Some(elem) = FieldInfo::extract_vec_inner(inner_ty) {
        quote! {
            {
                let mut __kafka_items = Vec::new();
                while batch_buf.has_remaining() {
                    let __kafka_before = batch_buf.remaining();
                    let __kafka_item =
                        <#elem as ::kafka_client_protocol_core::Message>::#decode_method(
                            &mut batch_buf,
                            version,
                        )?;
                    if batch_buf.remaining() == __kafka_before {
                        return Err(::kafka_client_protocol_core::ProtocolError::invalid_data(
                            "encoded_as_bytes element decoded without consuming bytes",
                        ));
                    }
                    __kafka_items.push(__kafka_item);
                }
                __kafka_items
            }
        }
    } else {
        quote! {
            <#inner_ty as ::kafka_client_protocol_core::Message>::#decode_method(
                &mut batch_buf,
                version,
            )?
        }
    }
}

/// Generate the decoding body for an `Option<T>` field (returns
/// `Option<Inner>`).
///
/// On nullable versions, read that type's null marker: classic string uses
/// INT16 length -1, other classic types use INT32 length -1, compact uses
/// varint 0; compact nullable struct uses a one-byte marker (negative = null,
/// non-negative = present; Kafka writes -1/1). On non-nullable versions, decode
/// as a normal field and wrap in `Some`.
fn generate_option_decode(field: &FieldInfo, inner: &OptionInner, flexible: bool) -> TokenStream {
    let may_be_null = field
        .nullable_versions
        .as_ref()
        .map(|v| v.as_check_expr())
        .unwrap_or_else(|| quote! { true });

    let nullable_decode = generate_option_nullable_decode(inner, flexible);
    let raw_decode = generate_option_raw_decode(inner, flexible);
    // `encoded_as_bytes` decoding already returns `Option<Inner>` for both
    // nullable and non-nullable versions, so it must not be wrapped in `Some`
    // a second time.
    let raw_expr = if matches!(inner, OptionInner::EncodedAsBytes(_)) {
        raw_decode
    } else {
        quote! { Some(#raw_decode) }
    };

    quote! {
        if #may_be_null {
            #nullable_decode
        } else {
            #raw_expr
        }
    }
}

/// Read `Option<Inner>` on nullable versions.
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
        (OptionInner::EncodedAsBytes(inner_ty), is_flexible) => {
            generate_option_encoded_as_bytes_decode(inner_ty, is_flexible, true)
        }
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

/// Read `Inner` on non-nullable versions using the normal field wire format.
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
        (OptionInner::EncodedAsBytes(inner_ty), is_flexible) => {
            // Returns `Option<Inner>` directly (not a bare inner value).
            generate_option_encoded_as_bytes_decode(inner_ty, is_flexible, false)
        }
        (OptionInner::Struct(inner_ty) | OptionInner::Scalar(inner_ty), true) => quote! {
            <#inner_ty as ::kafka_client_protocol_core::Message>::flexible_decode(buf, version)?
        },
        (OptionInner::Struct(inner_ty) | OptionInner::Scalar(inner_ty), false) => quote! {
            <#inner_ty as ::kafka_client_protocol_core::Message>::decode(buf, version)?
        },
    }
}

/// Generate the decoding body for the inner type
fn generate_decode_body_inner(field: &FieldInfo, flexible: bool) -> TokenStream {
    let ty = &field.ty;

    // Strip a possible Option wrapper
    let inner_ty = if let Some(inner) = FieldInfo::extract_option_inner(ty) {
        inner
    } else {
        ty.clone()
    };

    // Check whether this is a Vec type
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
        // For non-Vec types, compare by wire type name (ignoring path
        // qualification)
        let inner_ty_str = FieldInfo::wire_type_name(&inner_ty);

        // Generate decoding code based on the type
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
