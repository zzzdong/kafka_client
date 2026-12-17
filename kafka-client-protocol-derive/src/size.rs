// src/size.rs
use crate::default::tagged_presence_expr;
use crate::field::{FieldInfo, OptionInner};
use crate::version_range::VersionRange;
use proc_macro2::TokenStream;
use quote::quote;

/// Generate the size and flexible_size methods
pub fn generate_size(fields: &[FieldInfo]) -> TokenStream {
    let size_method = generate_size_single(fields, false);
    let flexible_size_method = generate_size_single(fields, true);

    quote! {
        #size_method
        #flexible_size_method
    }
}

/// Generate a single size method (size or flexible_size)
fn generate_size_single(fields: &[FieldInfo], flexible: bool) -> TokenStream {
    let method_name = if flexible {
        syn::Ident::new("flexible_size", proc_macro2::Span::call_site())
    } else {
        syn::Ident::new("size", proc_macro2::Span::call_site())
    };

    let size_fields: Vec<TokenStream> = fields
        .iter()
        .map(|field| generate_size_field(field, flexible))
        .collect();

    // Flexible versions: an empty tagged-fields section takes 1 byte (varint 0)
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

/// Generate the size computation for a single field
fn generate_size_field(field: &FieldInfo, flexible: bool) -> TokenStream {
    let field_name = &field.name;
    let condition = field.versions.as_check_expr();

    // Tagged fields
    if field.tagged_versions.is_some() {
        if flexible {
            // Tagged fields are only encoded in flexible mode: presence is
            // decided against the protocol default, and the payload size uses
            // the field's own flexible wire format.
            let tag = field.tag.expect(
                "tagged field must have a tag: fields with tagged_versions must declare tag = N",
            );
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
            // Tagged fields do not exist in non-flexible mode
            return TokenStream::new();
        }
    }

    // Non-Option encoded_as_bytes fields: a records byte block (flexible:
    // varint(len+1)+payload; classic: i32 len+payload).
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

    // Option fields: compute the size using the inner type's Kafka wire format,
    // and use exactly the same branches as encode/decode.
    if field.is_option() {
        let inner = field
            .option_inner()
            .expect("Option field must have an inner type: derive invariant for Option<T>");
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

    // Regular field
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

/// Generate the size computation for an `Option<T>` field, mirroring the
/// encode/decode branches one-to-one.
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

/// Size of `Some` in nullable versions.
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
        (OptionInner::EncodedAsBytes(inner), true) => {
            let payload = generate_encoded_as_bytes_payload_size(field_name, inner, true);
            quote! {
                {
                    #payload
                    total += varint_len_usize(payload.saturating_add(1)) + payload;
                }
            }
        }
        (OptionInner::EncodedAsBytes(inner), false) => {
            let payload = generate_encoded_as_bytes_payload_size(field_name, inner, false);
            quote! {
                {
                    #payload
                    total += 4 + payload;
                }
            }
        }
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

/// Size of `Some` in non-nullable versions (normal field wire format).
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
        (OptionInner::EncodedAsBytes(inner_ty), true) => {
            let payload = generate_encoded_as_bytes_payload_size(field_name, inner_ty, true);
            quote! {
                {
                    #payload
                    total += varint_len_usize(payload.saturating_add(1)) + payload;
                }
            }
        }
        (OptionInner::EncodedAsBytes(inner_ty), false) => {
            let payload = generate_encoded_as_bytes_payload_size(field_name, inner_ty, false);
            quote! {
                {
                    #payload
                    total += 4 + payload;
                }
            }
        }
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

/// Size of `None` in non-nullable versions, where it encodes as the
/// empty/default value.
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

/// Size of a tagged field's payload (the field's own flexible wire format),
/// matching `encode.rs::generate_tagged_field_encode_body` one-to-one.
fn generate_tagged_field_size(field: &FieldInfo) -> TokenStream {
    let name = &field.name;

    if field.is_option() {
        let inner = field
            .option_inner()
            .expect("Option field must have an inner type: derive invariant for Option<T>");
        return match inner {
            OptionInner::Vec(item) => quote! {
                compact_array_size(
                    self.#name.as_ref().unwrap(),
                    |item| <#item as ::kafka_client_protocol_core::Message>::flexible_size(item, version),
                )
            },
            OptionInner::String => quote! { compact_nullable_string_size(&self.#name) },
            OptionInner::Bytes => quote! { compact_nullable_bytes_size(&self.#name) },
            OptionInner::EncodedAsBytes(inner_ty) => {
                let payload = generate_encoded_as_bytes_payload_size(name, &inner_ty, true);
                quote! {
                    {
                        #payload
                        varint_len_usize(payload.saturating_add(1)) + payload
                    }
                }
            }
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

/// Size of the payload bytes of an `Option<encoded_as_bytes>` `Some` variant,
/// matching `encode::generate_encoded_as_bytes_payload` one-to-one.
///
/// For `Option<Vec<T>>` this is the sum of all element sizes (the payload is
/// the elements encoded back-to-back); for `Option<T>` it is the single
/// element's size.
fn generate_encoded_as_bytes_payload_size(
    field_name: &syn::Ident,
    inner: &syn::Type,
    flexible: bool,
) -> TokenStream {
    if let Some(elem) = FieldInfo::extract_vec_inner(inner) {
        let item_size = if flexible {
            quote! {
                <#elem as ::kafka_client_protocol_core::Message>::flexible_size(
                    __kafka_item,
                    version,
                )
            }
        } else {
            quote! {
                <#elem as ::kafka_client_protocol_core::Message>::size(__kafka_item, version)
            }
        };
        quote! {
            let payload: usize = self.#field_name
                .as_ref()
                .unwrap()
                .iter()
                .map(|__kafka_item| #item_size)
                .sum();
        }
    } else if flexible {
        quote! {
            let payload = ::kafka_client_protocol_core::Message::flexible_size(
                self.#field_name.as_ref().unwrap(),
                version,
            );
        }
    } else {
        quote! {
            let payload = ::kafka_client_protocol_core::Message::size(
                self.#field_name.as_ref().unwrap(),
                version,
            );
        }
    }
}
