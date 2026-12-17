// src/lib.rs
use proc_macro::TokenStream;
use quote::quote;
use syn::{Data, DeriveInput, Fields, parse_macro_input};

mod decode;
mod default;
mod encode;
mod field;
mod size;
mod version_range;

use default::generate_default_value;
use field::FieldInfo;
use version_range::VersionRange;

/// Derive the KafkaMessage trait
///
/// # Wire-format conventions
///
/// - **Protocol defaults**: `Message::protocol_default()` is generated
///   recursively from each field's `#[kafka(default = ...)]`; old-version
///   defaults in `decode` and the omission check for tagged fields both use it,
///   rather than the all-zero values of Rust's derived `Default`.
/// - **nullable / `Option<T>` fields**: encoded using Kafka's field-level wire
///   format (nullable string/bytes/array; flexible nullable structs use a
///   single-byte marker `-1`/`1`), and the symmetric encode/size/decode
///   branches are generated together.
/// - **`encoded_as_bytes` fields**: on the wire these are records byte blocks
///   (`Option<T>` as nullable bytes, non-`Option` as non-null bytes: classic
///   `INT32 len`, flexible `varint(len+1)` followed by the payload).
/// - **tagged fields**: only written in flexible versions, in ascending tag
///   order; the payload is the field's own compact wire format (**not** the
///   `Option<T>` envelope); the tag is omitted when the value equals the
///   protocol default (e.g. `finalized_features_epoch = -1`,
///   `high_watermark = i64::MAX`, `ReplicaState { -1, -1 }`). Decoding reads
///   the tagged section and restores known tags to their fields (verifying the
///   payload has no trailing bytes), skips unknown tags, and uses the protocol
///   default for known tags that are absent.
///
/// # Example
/// ```ignore
/// use kafka_client_protocol_derive::KafkaMessage;
///
/// // Request message
/// #[derive(KafkaMessage, Debug, Clone, Default)]
/// #[kafka(api_key = 3, msg_type = "request", valid_versions = "0-12", flexible_versions = "9+")]
/// pub struct MetadataRequest {
///     #[kafka(versions = "0+", nullable_versions = "0+")]
///     pub topics: Option<Vec<String>>,
///     #[kafka(versions = "4+", default = "true")]
///     pub allow_auto_topic_creation: bool,
/// }
///
/// // Response message
/// #[derive(KafkaMessage, Debug, Clone, Default)]
/// #[kafka(api_key = 3, msg_type = "response", valid_versions = "0-12", flexible_versions = "9+")]
/// pub struct MetadataResponse {
///     #[kafka(versions = "0+")]
///     pub brokers: Vec<Broker>,
///     #[kafka(versions = "2+", nullable_versions = "2+")]
///     pub cluster_id: Option<String>,
/// }
///
/// // Plain struct
/// #[derive(KafkaMessage, Debug, Clone, Default)]
/// #[kafka(valid_versions = "0+")]
/// pub struct Broker {
///     #[kafka(versions = "0+")]
///     pub node_id: i32,
/// }
/// ```
#[proc_macro_derive(KafkaMessage, attributes(kafka))]
pub fn kafka_message_derive(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = &input.ident;

    // Parse struct attributes
    let mut api_key = None;
    let mut msg_type = None;
    let mut valid_versions = VersionRange::All;
    let mut flexible_versions = None;
    let mut flexible_versions_raw = String::new();

    for attr in &input.attrs {
        if attr.path().is_ident("kafka")
            && let Err(err) = parse_struct_attr(
                attr,
                &mut api_key,
                &mut msg_type,
                &mut valid_versions,
                &mut flexible_versions,
                &mut flexible_versions_raw,
            )
        {
            return err.to_compile_error().into();
        }
    }

    // Parse fields
    let fields = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => match fields
                .named
                .iter()
                .map(FieldInfo::from_field)
                .collect::<syn::Result<Vec<_>>>()
            {
                Ok(fields) => fields,
                Err(err) => return err.to_compile_error().into(),
            },
            _ => {
                return syn::Error::new_spanned(&input, "Only named fields are supported")
                    .to_compile_error()
                    .into();
            }
        },
        _ => {
            return syn::Error::new_spanned(&input, "Only structs are supported")
                .to_compile_error()
                .into();
        }
    };

    let encode_impl = encode::generate_encode(&fields);
    let decode_impl = decode::generate_decode(&fields);
    let size_impl = size::generate_size(&fields);

    let min_version = valid_versions.min_version();
    let max_version = valid_versions.max_version().unwrap_or(i16::MAX);
    // "none" means flexible is not supported, even though parse yields
    // min_version = 0
    let flexible_version_expr = if flexible_versions_raw == "none" {
        quote! { None }
    } else if let Some(ref fv) = flexible_versions {
        let v = fv.min_version();
        quote! { Some(#v) }
    } else {
        quote! { None }
    };

    let type_name = name.to_string();

    // Protocol defaults: generated from each field's `#[kafka(default = ...)]`
    // (nested structs recursively use `Message::protocol_default()`), for the
    // tagged-field omission check and old-version defaults.
    let field_names: Vec<_> = fields.iter().map(|f| &f.name).collect();
    let field_defaults: Vec<proc_macro2::TokenStream> =
        fields.iter().map(generate_default_value).collect();

    // Build the Message trait implementation
    let message_impl = quote! {
        impl ::kafka_client_protocol_core::Message for #name {
            fn type_name() -> &'static str {
                #type_name
            }

            fn min_version() -> i16 {
                #min_version
            }

            fn max_version() -> i16 {
                #max_version
            }

            fn flexible_version() -> Option<i16> {
                #flexible_version_expr
            }

            #encode_impl
            #decode_impl
            #size_impl

            fn protocol_default() -> Self {
                Self {
                    #(#field_names: #field_defaults,)*
                }
            }
        }
    };

    // Generate extra trait implementations depending on whether api_key and
    // msg_type are present
    let extra_impls = if let (Some(key), Some(ty)) = (api_key, msg_type) {
        match ty.as_str() {
            "request" => {
                quote! {
                    impl ::kafka_client_protocol_core::Request for #name {
                        fn api_key(&self) -> i16 {
                            #key
                        }
                    }
                }
            }
            "response" => {
                quote! {
                    impl ::kafka_client_protocol_core::Response for #name {
                        fn api_key(&self) -> i16 {
                            #key
                        }
                    }
                }
            }
            _ => quote! {},
        }
    } else {
        quote! {}
    };

    let expanded = quote! {
        #message_impl
        #extra_impls
    };

    TokenStream::from(expanded)
}

/// Parse struct attributes
fn parse_struct_attr(
    attr: &syn::Attribute,
    api_key: &mut Option<i16>,
    msg_type: &mut Option<String>,
    valid_versions: &mut VersionRange,
    flexible_versions: &mut Option<VersionRange>,
    flexible_versions_raw: &mut String,
) -> syn::Result<()> {
    attr.parse_nested_meta(|meta| {
        if meta.path.is_ident("api_key") {
            let value: syn::LitInt = meta.value()?.parse()?;
            *api_key = Some(value.base10_parse()?);
        } else if meta.path.is_ident("msg_type") {
            let value: syn::LitStr = meta.value()?.parse()?;
            *msg_type = Some(value.value());
        } else if meta.path.is_ident("valid_versions") {
            let value: syn::LitStr = meta.value()?.parse()?;
            *valid_versions = VersionRange::parse(&value.value());
        } else if meta.path.is_ident("flexible_versions") {
            let value: syn::LitStr = meta.value()?.parse()?;
            let raw = value.value();
            *flexible_versions_raw = raw.clone();
            *flexible_versions = Some(VersionRange::parse(&raw));
        } else {
            return Err(meta.error("unknown kafka struct attribute"));
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn struct_attr(item: syn::ItemStruct) -> syn::Attribute {
        item.attrs
            .into_iter()
            .find(|attr| attr.path().is_ident("kafka"))
            .expect("kafka attribute")
    }

    #[test]
    fn valid_struct_attributes_are_parsed() {
        let item: syn::ItemStruct = syn::parse_quote! {
            #[kafka(api_key = 3, msg_type = "request", valid_versions = "0-12", flexible_versions = "9+")]
            struct Probe;
        };
        let mut api_key = None;
        let mut msg_type = None;
        let mut valid_versions = VersionRange::All;
        let mut flexible_versions = None;
        let mut flexible_versions_raw = String::new();
        parse_struct_attr(
            &struct_attr(item),
            &mut api_key,
            &mut msg_type,
            &mut valid_versions,
            &mut flexible_versions,
            &mut flexible_versions_raw,
        )
        .expect("valid struct attributes");
        assert_eq!(api_key, Some(3));
        assert_eq!(msg_type.as_deref(), Some("request"));
        assert_eq!(valid_versions, VersionRange::Range(0, 12));
        assert_eq!(flexible_versions, Some(VersionRange::From(9)));
        assert_eq!(flexible_versions_raw, "9+");
    }

    #[test]
    fn malformed_struct_attribute_is_an_error_not_silently_ignored() {
        let item: syn::ItemStruct = syn::parse_quote! {
            #[kafka(api_key = "three")]
            struct Probe;
        };
        let mut api_key = None;
        let mut msg_type = None;
        let mut valid_versions = VersionRange::All;
        let mut flexible_versions = None;
        let mut flexible_versions_raw = String::new();
        let err = parse_struct_attr(
            &struct_attr(item),
            &mut api_key,
            &mut msg_type,
            &mut valid_versions,
            &mut flexible_versions,
            &mut flexible_versions_raw,
        )
        .expect_err("a non-integer `api_key` attribute must fail to parse");
        assert!(
            err.to_string().contains("integer"),
            "unexpected error: {err}"
        );
        assert!(api_key.is_none());
    }

    #[test]
    fn unknown_struct_attribute_is_an_error_not_silently_ignored() {
        let item: syn::ItemStruct = syn::parse_quote! {
            #[kafka(versions = "0+")]
            struct Probe;
        };
        let mut api_key = None;
        let mut msg_type = None;
        let mut valid_versions = VersionRange::All;
        let mut flexible_versions = None;
        let mut flexible_versions_raw = String::new();
        let err = parse_struct_attr(
            &struct_attr(item),
            &mut api_key,
            &mut msg_type,
            &mut valid_versions,
            &mut flexible_versions,
            &mut flexible_versions_raw,
        )
        .expect_err("`versions` is a field attribute, not a struct attribute");
        assert!(
            err.to_string().contains("unknown kafka struct attribute"),
            "unexpected error: {err}"
        );
    }
}
