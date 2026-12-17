use crate::types::{ParsedField, ParsedMessage};
use crate::utils::escape_string;
use crate::{InlineStructInfo, ParsedStruct};
use anyhow::Result;
use inflector::Inflector;
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

/// Escape Markdown link-like bracket groups in generated doc comments.
///
/// Kafka protocol descriptions contain text such as `Array[0]`, which rustdoc
/// interprets as an intra-doc link (`[0]`) and fails under `-D warnings`.
///
/// Only `Word[digits]` groups **outside** existing inline-code spans are wrapped
/// as a whole in a code span (`Array[0]` → `` `Array[0]` ``). Markdown links
/// (`[text](url)`), bare bracket groups (`[0]`) and text already inside
/// backticks are left untouched, so the rewrite is safe to apply to arbitrary
/// descriptions.
fn escape_doc_brackets(text: &str) -> String {
    // Split on backticks: even-indexed segments are outside inline code, odd
    // segments are already code and must not be rewritten (avoids nested
    // backticks / broken spans).
    let mut out = String::with_capacity(text.len() + 8);
    for (index, segment) in text.split('`').enumerate() {
        if index > 0 {
            out.push('`');
        }
        if index % 2 == 1 {
            out.push_str(segment);
            continue;
        }
        out.push_str(&escape_doc_brackets_outside_code(segment));
    }
    out
}

/// Wrap `Word[digits]` groups in a code span; leave links / bare brackets alone.
///
/// The pattern is a static literal, so compilation can only fail if the
/// source text itself is malformed; `LazyLock` builds it once and reuses it.
fn escape_doc_brackets_outside_code(text: &str) -> String {
    static DOC_ESCAPE_RE: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"[A-Za-z_][A-Za-z0-9_]*\[[0-9]+\]")
            .expect("static doc-escaping regex must compile")
    });
    DOC_ESCAPE_RE.replace_all(text, "`$0`").into_owned()
}

/// Generate API modules
pub fn generate_api_module(
    messages: &[ParsedMessage],
    structs: &[ParsedStruct],
    output_dir: &Path,
) -> Result<()> {
    fs::create_dir_all(output_dir)?;

    // Generate shared structs (Message only, no api_key)
    for s in structs {
        generate_struct_file(s, output_dir)?;
    }

    // Generate message files (including inline structs)
    for msg in messages {
        generate_message_file(msg, output_dir)?;
    }

    // Generate mod.rs
    generate_mod_file(messages, structs, output_dir)?;

    // Generate the version map
    generate_version_map_file(messages, output_dir)?;

    Ok(())
}

/// Generate a message file
fn generate_message_file(msg: &ParsedMessage, output_dir: &Path) -> Result<()> {
    let file_name = msg.name.to_snake_case();
    let file_path = output_dir.join(format!("{}.rs", file_name));

    let mut content = String::new();
    content.push_str("//! Auto-generated from Kafka protocol\n");
    content.push_str(&format!("//! Message: {}\n", msg.name));
    content.push_str("//! DO NOT EDIT\n\n");
    content.push_str("use kafka_client_protocol_core::{KafkaMessage, RecordBatch};\n");
    content.push_str("use bytes::Bytes;\n");
    content.push_str("use uuid::Uuid;\n\n");

    // Kafka fetch responses may pack several record batches into one
    // partition's `records` payload, so `FetchResponse.PartitionData.records`
    // maps to `Option<Vec<RecordBatch>>` (all batches are decoded in order and
    // invalid trailing/truncated bytes are rejected). `ProduceRequest` stays
    // single-batch (a producer sends exactly one batch) and
    // `FetchSnapshotResponse`/`ShareFetchResponse` keep `Option<RecordBatch>`
    // /`RecordBatch`; only `FetchResponse` carries a multi-batch records field.
    let multi_batch_records = msg.name == "FetchResponse";

    // Generate all inline structs first (Message only)
    for s in &msg.inline_structs {
        generate_inline_struct_def(&mut content, s, multi_batch_records);
        content.push('\n');
    }

    // Generate the main message struct
    generate_main_struct_def(&mut content, msg);

    fs::write(file_path, content)?;
    Ok(())
}

/// Generate the main message struct definition
fn generate_main_struct_def(content: &mut String, msg: &ParsedMessage) {
    // Struct attributes
    let mut attrs = Vec::new();
    if let Some(api_key) = msg.api_key {
        attrs.push(format!("api_key = {}", api_key));
    }
    // Add the msg_type attribute
    attrs.push(format!("msg_type = \"{}\"", msg.msg_type));
    attrs.push(format!(
        "valid_versions = \"{}\"",
        escape_string(&msg.valid_versions)
    ));
    if let Some(flex) = &msg.flexible_versions {
        attrs.push(format!("flexible_versions = \"{}\"", escape_string(flex)));
    }

    if let Some(about) = &msg.about {
        content.push_str(&format!("/// {}\n", escape_doc_brackets(about)));
    }

    content.push_str("#[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]\n");
    if !attrs.is_empty() {
        content.push_str(&format!("#[kafka({})]\n", attrs.join(", ")));
    }
    content.push_str(&format!("pub struct {} {{\n", msg.struct_name));

    let multi_batch_records = msg.name == "FetchResponse";
    for field in &msg.fields {
        generate_field(content, field, multi_batch_records);
    }
    content.push_str("}\n\n");

    // Note: trait implementations are generated automatically by the derive
    // macro, so they do not need to be generated manually here. The derive
    // macro implements Request or Response from #[kafka(msg_type = "...")].
}

/// Generate an inline struct definition (Message only)
fn generate_inline_struct_def(
    content: &mut String,
    s: &InlineStructInfo,
    multi_batch_records: bool,
) {
    content.push_str("#[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]\n");
    content.push_str(&format!("pub struct {} {{\n", s.struct_name));
    for field in &s.fields {
        generate_field(content, field, multi_batch_records);
    }
    content.push_str("}\n\n");
}

/// Generate a field definition
fn generate_field(content: &mut String, field: &ParsedField, multi_batch_records: bool) {
    // `FetchResponse` may pack multiple record batches into the records payload
    // of one partition (the wire format is a sequence of batches inside the
    // bytes block). Every other `records` field stays single-batch; see the
    // comment in `generate_message_file`.
    let rust_type = if multi_batch_records && field.rust_type == "Option<RecordBatch>" {
        "Option<Vec<RecordBatch>>".to_string()
    } else {
        field.rust_type.clone()
    };

    if let Some(about) = &field.about {
        content.push_str(&format!("    /// {}\n", escape_doc_brackets(about)));
    }

    let mut attrs = Vec::new();
    attrs.push(format!("versions = \"{}\"", escape_string(&field.versions)));

    if let Some(nv) = &field.nullable_versions {
        attrs.push(format!("nullable_versions = \"{}\"", escape_string(nv)));
    }
    if let Some(tag) = field.tag {
        attrs.push(format!("tag = {}", tag));
    }
    if let Some(tv) = &field.tagged_versions {
        attrs.push(format!("tagged_versions = \"{}\"", escape_string(tv)));
    }

    if let Some(def) = &field.default {
        let default_expr = format_default_value(def, &rust_type);
        attrs.push(format!("default = {}", default_expr));
    }

    if field.map_key {
        attrs.push("map_key".to_string());
    }

    // bytes -> struct mapping: the wire format uses a bytes length prefix while
    // the actual type is a struct
    if rust_type.contains("RecordBatch") {
        attrs.push("encoded_as_bytes".to_string());
    }

    content.push_str(&format!("    #[kafka({})]\n", attrs.join(", ")));
    content.push_str(&format!("    pub {}: {},\n", field.rust_name, rust_type));
}

/// Format a default value according to the Rust type
fn format_default_value(default: &str, rust_type: &str) -> String {
    // Handle null
    if default == "null" || default == "None" {
        return "None".to_string();
    }

    // Handle the empty string
    if default == "\"\"" && (rust_type == "String" || rust_type == "Option<String>") {
        return "String::new()".to_string();
    }

    // Format according to the target type
    match rust_type {
        // Integer types
        "i8" | "i16" | "i32" | "i64" | "u8" | "u16" | "u32" | "u64" => {
            // Hex format such as "0x7fffffff"
            if default.starts_with("0x") {
                return default.to_string();
            }
            // Try to parse as an integer
            if let Ok(num) = default.parse::<i64>() {
                return num.to_string();
            }
            // Otherwise, use the raw string as-is
            default.to_string()
        }
        // Float types
        "f32" | "f64" => {
            if let Ok(num) = default.parse::<f64>() {
                return num.to_string();
            }
            default.to_string()
        }
        // Boolean type
        "bool" => match default {
            "true" => "true".to_string(),
            "false" => "false".to_string(),
            _ => default.to_string(),
        },
        // String type
        "String" => {
            format!("\"{}\"", escape_string(default))
        }
        // Option<String>
        "Option<String>" => {
            if default == "null" {
                "None".to_string()
            } else if default == "\"\"" {
                "Some(String::new())".to_string()
            } else {
                format!("Some(\"{}\")", escape_string(default))
            }
        }
        // Option type (non-String)
        s if s.starts_with("Option<") => {
            if default == "null" {
                return "None".to_string();
            }
            let inner = s.trim_start_matches("Option<").trim_end_matches('>');
            let inner_default = format_default_value(default, inner);
            format!("Some({})", inner_default)
        }
        // Vec type
        s if s.starts_with("Vec<") => {
            if default == "null" || default == "None" {
                return "Vec::new()".to_string();
            }
            default.to_string()
        }
        // Other types (e.g. structs)
        _ => {
            if default == "null" || default == "None" {
                return "None".to_string();
            }
            default.to_string()
        }
    }
}

/// Generate a shared struct file
fn generate_struct_file(s: &ParsedStruct, output_dir: &Path) -> Result<()> {
    let file_name = s.name.to_snake_case();
    let file_path = output_dir.join(format!("{}.rs", file_name));

    let mut content = String::new();
    content.push_str("//! Auto-generated common struct\n");
    content.push_str(&format!("//! Struct: {}\n", s.name));
    content.push_str("//! DO NOT EDIT\n\n");
    content.push_str("use kafka_client_protocol_core::Message;\n");
    content.push_str("use bytes::Bytes;\n");
    content.push_str("use uuid::Uuid;\n\n");

    if let Some(about) = &s.about {
        content.push_str(&format!("/// {}\n", escape_doc_brackets(about)));
    }

    // Shared structs only need valid_versions; api_key and msg_type are not
    // required
    let mut attrs = Vec::new();
    attrs.push(format!(
        "valid_versions = \"{}\"",
        escape_string(&s.valid_versions)
    ));
    if let Some(flex) = &s.flexible_versions {
        attrs.push(format!("flexible_versions = \"{}\"", escape_string(flex)));
    }

    content.push_str("#[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]\n");
    if !attrs.is_empty() {
        content.push_str(&format!("#[kafka({})]\n", attrs.join(", ")));
    }
    content.push_str(&format!("pub struct {} {{\n", s.struct_name));

    for field in &s.fields {
        generate_field(&mut content, field, false);
    }

    content.push_str("}\n");

    fs::write(file_path, content)?;
    Ok(())
}

/// Generate mod.rs
fn generate_mod_file(
    messages: &[ParsedMessage],
    structs: &[ParsedStruct],
    output_dir: &Path,
) -> Result<()> {
    let file_path = output_dir.join("mod.rs");
    let mut content = String::new();

    content.push_str("//! Auto-generated Kafka protocol messages\n");
    content.push_str("//! DO NOT EDIT\n\n");

    for s in structs {
        let file_name = s.name.to_snake_case();
        content.push_str(&format!("mod {};\n", file_name));
        content.push_str(&format!("pub use {}::{};\n", file_name, s.struct_name));
    }

    for msg in messages {
        let file_name = msg.name.to_snake_case();
        content.push_str(&format!("pub mod {};\n", file_name));
        content.push_str(&format!("pub use {}::{};\n", file_name, msg.struct_name));
    }

    content.push_str(&format!("mod {};\n", "version_map"));
    content.push_str(&format!("pub use {}::*;\n", "version_map"));

    fs::write(file_path, content)?;
    Ok(())
}

/// Generate the version map file
fn generate_version_map_file(messages: &[ParsedMessage], output_dir: &Path) -> Result<()> {
    let file_path = output_dir.join("version_map.rs");
    let mut content = String::new();

    content.push_str("//! API version mapping\n");
    content.push_str("//! DO NOT EDIT\n\n");

    // Generate the static array (sorted by API key)
    content.push_str("/// API version ranges supported by the client (static array)\n");
    content.push_str("pub const CLIENT_SUPPORTED_VERSIONS: &[(i16, i16, i16)] = &[\n");

    let mut version_entries: Vec<(&ParsedMessage, i16, i16, i16)> = messages
        .iter()
        .filter_map(|msg| msg.api_key.map(|key| (msg, key)))
        .map(|(msg, key)| {
            let (min, max) = parse_version_range(&msg.valid_versions);
            (msg, key, min, max)
        })
        .collect();
    version_entries.sort_by_key(|e| e.1);

    for (msg, api_key, min, max) in &version_entries {
        content.push_str(&format!(
            "    ({}, {}, {}), // {}\n",
            api_key, min, max, msg.struct_name
        ));
    }

    content.push_str("];\n\n");

    // Generate helper functions (already sorted by api_key, using binary search)
    content.push_str("/// Get the supported version range for the given API\n");
    content.push_str("pub fn get_version_range(api_key: i16) -> Option<(i16, i16)> {\n");
    content.push_str("    CLIENT_SUPPORTED_VERSIONS\n");
    content.push_str("        .binary_search_by_key(&api_key, |&(key, _, _)| key)\n");
    content.push_str("        .ok()\n");
    content.push_str("        .map(|idx| {\n");
    content.push_str("            let (_, min, max) = CLIENT_SUPPORTED_VERSIONS[idx];\n");
    content.push_str("            (min, max)\n");
    content.push_str("        })\n");
    content.push_str("}\n\n");

    content.push_str("/// Check whether the given version is supported\n");
    content.push_str("pub fn supports_version(api_key: i16, version: i16) -> bool {\n");
    content.push_str("    CLIENT_SUPPORTED_VERSIONS\n");
    content.push_str("        .binary_search_by_key(&api_key, |&(key, _, _)| key)\n");
    content.push_str("        .ok()\n");
    content.push_str("        .map(|idx| {\n");
    content.push_str("            let (_, min, max) = CLIENT_SUPPORTED_VERSIONS[idx];\n");
    content.push_str("            version >= min && version <= max\n");
    content.push_str("        })\n");
    content.push_str("        .unwrap_or(false)\n");
    content.push_str("}\n");

    fs::write(file_path, content)?;
    Ok(())
}

fn parse_version_range(s: &str) -> (i16, i16) {
    if s.contains('-') {
        let parts: Vec<&str> = s.split('-').collect();
        let min = parts[0].parse::<i16>().unwrap_or(0);
        let max = parts[1].parse::<i16>().unwrap_or(i16::MAX);
        (min, max)
    } else if s.ends_with('+') {
        let min = s.trim_end_matches('+').parse::<i16>().unwrap_or(0);
        (min, i16::MAX)
    } else {
        let v = s.parse::<i16>().unwrap_or(0);
        (v, v)
    }
}

#[cfg(test)]
mod tests {
    use super::escape_doc_brackets;
    use crate::{generate_api_module, parse_directory};
    use std::fs;

    #[test]
    fn word_digit_brackets_become_code_spans() {
        assert_eq!(
            escape_doc_brackets(
                "Empty array: No metrics subscribed, Array[0] empty string: All metrics subscribed."
            ),
            "Empty array: No metrics subscribed, `Array[0]` empty string: All metrics subscribed."
        );
        assert_eq!(
            escape_doc_brackets("First Foo[1], then Bar[22] and Baz_2[333]."),
            "First `Foo[1]`, then `Bar[22]` and `Baz_2[333]`."
        );
    }

    #[test]
    fn existing_code_spans_are_not_rewritten() {
        let text = "Already `Array[0]` and `Foo[1]` stay as-is.";
        assert_eq!(escape_doc_brackets(text), text);
        assert_eq!(
            escape_doc_brackets("mixed `Array[0]` with Bar[2]"),
            "mixed `Array[0]` with `Bar[2]`"
        );
    }

    #[test]
    fn links_and_bare_brackets_are_left_alone() {
        for text in [
            "See [KIP-74](https://cwiki.apache.org/confluence/display/KAFKA/KIP-74) for details.",
            "Range [0] and [1, 2] are not touched.",
            "Brackets [foo] and [](empty) stay.",
            "Percent [100%] and [42] stay.",
        ] {
            assert_eq!(escape_doc_brackets(text), text, "text: {text}");
        }
    }

    #[test]
    fn only_fetch_response_records_maps_to_multi_batch_vec() {
        let dir = tempfile::tempdir().unwrap();
        // Minimal definitions capturing the records field of the fetch and
        // produce paths. FetchResponse.PartitionData.records carries a sequence
        // of batches; ProduceRequest.PartitionProduceData.records carries one.
        let fetch = r#"{
            "apiKey": 1, "type": "response", "name": "FetchResponse",
            "validVersions": "4-18", "flexibleVersions": "12+",
            "fields": [
                { "name": "Responses", "type": "[]FetchableTopicResponse", "versions": "0+", "fields": [
                    { "name": "Topic", "type": "string", "versions": "0-12" },
                    { "name": "Partitions", "type": "[]PartitionData", "versions": "0+", "fields": [
                        { "name": "PartitionIndex", "type": "int32", "versions": "0+" },
                        { "name": "Records", "type": "records", "versions": "0+", "nullableVersions": "0+" }
                    ]}
                ]}
            ]
        }"#;
        let produce = r#"{
            "apiKey": 0, "type": "request", "name": "ProduceRequest",
            "validVersions": "3-13", "flexibleVersions": "9+",
            "fields": [
                { "name": "TopicData", "type": "[]TopicProduceData", "versions": "0+", "fields": [
                    { "name": "Name", "type": "string", "versions": "0-12" },
                    { "name": "PartitionData", "type": "[]PartitionProduceData", "versions": "0+", "fields": [
                        { "name": "Index", "type": "int32", "versions": "0+" },
                        { "name": "Records", "type": "records", "versions": "0+", "nullableVersions": "0+" }
                    ]}
                ]}
            ]
        }"#;
        fs::write(dir.path().join("FetchResponse.json"), fetch).unwrap();
        fs::write(dir.path().join("ProduceRequest.json"), produce).unwrap();

        let (messages, structs) = parse_directory(dir.path()).unwrap();
        assert!(structs.is_empty());
        let out = dir.path().join("api");
        generate_api_module(&messages, &structs, &out).unwrap();

        let fetch_generated = fs::read_to_string(out.join("fetch_response.rs")).unwrap();
        assert!(
            fetch_generated.contains(
                "#[kafka(versions = \"0+\", nullable_versions = \"0+\", encoded_as_bytes)]\n    pub records: Option<Vec<RecordBatch>>,"
            ),
            "FetchResponse.PartitionData.records must be Option<Vec<RecordBatch>> with \
             encoded_as_bytes:\n{fetch_generated}"
        );

        let produce_generated = fs::read_to_string(out.join("produce_request.rs")).unwrap();
        assert!(
            produce_generated.contains("pub records: Option<RecordBatch>,"),
            "ProduceRequest records must stay single-batch:\n{produce_generated}"
        );
        assert!(
            !produce_generated.contains("Option<Vec<RecordBatch>>"),
            "the multi-batch mapping is specific to FetchResponse"
        );
    }
}
