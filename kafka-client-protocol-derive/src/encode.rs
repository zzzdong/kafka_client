// src/encode.rs
use crate::default::tagged_presence_expr;
use crate::field::{FieldInfo, OptionInner};
use crate::version_range::VersionRange;
use proc_macro2::TokenStream;
use quote::quote;

/// Generate the encode and flexible_encode methods
pub fn generate_encode(fields: &[FieldInfo]) -> TokenStream {
    let encode_method = generate_encode_single(fields, false);
    let flexible_encode_method = generate_encode_single(fields, true);

    quote! {
        #encode_method
        #flexible_encode_method
    }
}

/// Generate a single encoding method (encode or flexible_encode)
fn generate_encode_single(fields: &[FieldInfo], flexible: bool) -> TokenStream {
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
            let tag = field.tag.expect(
                "tagged field must have a tag: fields with tagged_versions must declare tag = N",
            );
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

    // Flexible-version tagged field handling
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

/// Generate encoding code for an inline (non-tagged) field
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

/// Generate the field encoding body
fn generate_encode_body(field: &FieldInfo, flexible: bool) -> TokenStream {
    let field_name = &field.name;

    // Non-Option encoded_as_bytes fields (for example FetchSnapshotResponse's
    // unaligned_records: RecordBatch): on the wire these are records byte
    // blocks and need a bytes length prefix (flexible: varint(len+1)+payload;
    // classic: i32 len+payload).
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

    // Special handling for Option types: encode using the inner type's Kafka
    // wire format, and use exactly the same branches as decode/size.
    if field.is_option() {
        let inner = field
            .option_inner()
            .expect("Option field must have an inner type: derive invariant for Option<T>");
        return generate_option_encode(field, &inner, flexible);
    }

    // Generate encoding code based on the type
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
        // Default: use the Message trait's encode
        let encode_call = if flexible {
            quote! { self.#field_name.flexible_encode(buf, version)?; }
        } else {
            quote! { self.#field_name.encode(buf, version)?; }
        };
        quote! { #encode_call }
    }
}

/// Generate the encoding body for an `Option<T>` field.
///
/// Wire-format semantics (strictly mirrored by decode/size):
/// - Nullable version (`nullable_versions`, defaulting to all versions
///   nullable) + `None`: classic writes -1/i16(-1), flexible writes varint(0).
/// - Nullable version + `Some`: use the inner type's nullable wire format
///   (nullable string/bytes/array; flexible nullable struct uses a one-byte
///   marker (-1 = null, 1 = present); scalars use the `Option<T>` envelope).
/// - Non-nullable version: use the normal field wire format; `None` encodes as
///   the empty/default value rather than null.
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
            // The field is not nullable in this version: encode the default
            // (empty) value rather than a null marker.
            #default_encode
        } else {
            #raw_some_encode
        }
    }
}

/// The null marker for `None` in nullable versions.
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

/// Encoding for `Some` in nullable versions (the inner type's nullable wire
/// format).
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
        (OptionInner::EncodedAsBytes(inner), true) => {
            generate_encoded_as_bytes_some_encode(field_name, inner, true, &quote! { buf })
        }
        (OptionInner::EncodedAsBytes(inner), false) => {
            generate_encoded_as_bytes_some_encode(field_name, inner, false, &quote! { buf })
        }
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

/// Encoding for `Some` in non-nullable versions (normal field wire format).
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
        (OptionInner::EncodedAsBytes(inner), true) => {
            generate_encoded_as_bytes_some_encode(field_name, inner, true, &quote! { buf })
        }
        (OptionInner::EncodedAsBytes(inner), false) => {
            generate_encoded_as_bytes_some_encode(field_name, inner, false, &quote! { buf })
        }
        (OptionInner::Struct(_) | OptionInner::Scalar(_), true) => quote! {
            ::kafka_client_protocol_core::Message::flexible_encode(self.#field_name.as_ref().unwrap(), buf, version)?;
        },
        (OptionInner::Struct(_) | OptionInner::Scalar(_), false) => quote! {
            ::kafka_client_protocol_core::Message::encode(self.#field_name.as_ref().unwrap(), buf, version)?;
        },
    }
}

/// Encoding for `None` in non-nullable versions (empty/default value, not
/// null).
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

/// Generate the payload encoding for a tagged field (the field's own flexible
/// wire format).
///
/// The tag payload is the field's compact wire format at its original
/// position, not the `Option<T>` "nullable message body" envelope:
/// - `Option<String>` -> compact nullable string (`uvint(len+1)+bytes`);
/// - `Option<Bytes>` -> compact nullable bytes;
/// - `Option<Vec<T>>` -> compact array (`uvint(count+1)+items`);
/// - `Option<encoded_as_bytes>` -> `uvint(len+1)+payload`;
/// - `Option<Struct>` -> Kafka single-byte marker (1) + struct fields;
/// - non-Option -> the field's own `flexible_encode` (compact string/array,
///   struct fields, raw scalar/Uuid bytes).
///
/// Callers only invoke this when the field is present (value differs from the
/// protocol default), so the `None` branch never executes.
fn generate_tagged_field_encode_body(field: &FieldInfo) -> TokenStream {
    let name = &field.name;

    if field.is_option() {
        let inner = field
            .option_inner()
            .expect("Option field must have an inner type: derive invariant for Option<T>");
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
            OptionInner::EncodedAsBytes(inner) => {
                generate_encoded_as_bytes_some_encode(name, &inner, true, &quote! { field_buf })
            }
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

/// Build the payload bytes for an `Option<encoded_as_bytes>` value whose
/// `Some` variant is being encoded.
///
/// `Option<T>` produces one item; `Option<Vec<T>>` encodes every element
/// back-to-back into the payload (Kafka's `records` field is a sequence of
/// record batches with no per-batch length prefix — the outer bytes length
/// covers the whole sequence).
fn generate_encoded_as_bytes_payload(
    field_name: &syn::Ident,
    inner: &syn::Type,
    flexible: bool,
) -> TokenStream {
    if FieldInfo::extract_vec_inner(inner).is_some() {
        let encode_item = if flexible {
            quote! {
                ::kafka_client_protocol_core::Message::flexible_encode(
                    __kafka_item,
                    &mut batch_buf,
                    version,
                )?;
            }
        } else {
            quote! {
                ::kafka_client_protocol_core::Message::encode(
                    __kafka_item,
                    &mut batch_buf,
                    version,
                )?;
            }
        };
        quote! {
            let mut batch_buf = ::kafka_client_protocol_core::bytes::BytesMut::new();
            for __kafka_item in self.#field_name.as_ref().unwrap().iter() {
                #encode_item
            }
        }
    } else {
        let encode_item = if flexible {
            quote! {
                ::kafka_client_protocol_core::Message::flexible_encode(
                    self.#field_name.as_ref().unwrap(),
                    &mut batch_buf,
                    version,
                )?;
            }
        } else {
            quote! {
                ::kafka_client_protocol_core::Message::encode(
                    self.#field_name.as_ref().unwrap(),
                    &mut batch_buf,
                    version,
                )?;
            }
        };
        quote! {
            let mut batch_buf = ::kafka_client_protocol_core::bytes::BytesMut::new();
            #encode_item
        }
    }
}

/// Encode the `Some` variant of an `Option<encoded_as_bytes>` field: the
/// payload bytes of [`generate_encoded_as_bytes_payload`] prefixed with the
/// bytes length (classic: `INT32 len`; flexible: `uvint(len + 1)`) and
/// appended to `target` (`buf` for inline fields, `field_buf` for a tagged
/// payload).
fn generate_encoded_as_bytes_some_encode(
    field_name: &syn::Ident,
    inner: &syn::Type,
    flexible: bool,
    target: &TokenStream,
) -> TokenStream {
    let payload = generate_encoded_as_bytes_payload(field_name, inner, flexible);
    let write = if flexible {
        quote! {
            encode_unsigned_varint(#target, batch_buf.len() as u32 + 1);
            #target.extend_from_slice(&batch_buf);
        }
    } else {
        quote! {
            #target.put_i32(batch_buf.len() as i32);
            #target.extend_from_slice(&batch_buf);
        }
    };
    quote! {
        {
            #payload
            #write
        }
    }
}
