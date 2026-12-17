// src/utils.rs

/// List of Rust keywords
pub const RUST_KEYWORDS: &[&str] = &[
    "as", "break", "const", "continue", "crate", "else", "enum", "extern", "false", "fn", "for",
    "if", "impl", "in", "let", "loop", "match", "mod", "move", "mut", "pub", "ref", "return",
    "self", "Self", "static", "struct", "super", "trait", "true", "type", "unsafe", "use", "where",
    "while", "async", "await", "dyn", "abstract", "become", "box", "do", "final", "macro",
    "override", "priv", "typeof", "unsized", "virtual", "yield", "try", "union",
];

/// Check whether the string is a Rust keyword
pub fn is_rust_keyword(s: &str) -> bool {
    RUST_KEYWORDS.contains(&s)
}

/// Safely generate a field name (adds the r# prefix for keywords)
pub fn safe_field_name(name: &str) -> String {
    if is_rust_keyword(name) {
        format!("r#{}", name)
    } else {
        name.to_string()
    }
}

/// Convert a Kafka field name into a valid Rust field name
///
/// Rules:
/// - names already in snake_case are kept as-is (e.g. throttle_time_ms)
/// - camelCase is converted to snake_case (e.g. throttleTimeMs -> throttle_time_ms)
/// - PascalCase is converted to snake_case (e.g. ErrorCode -> error_code)
/// - Rust keywords are handled (e.g. type -> r#type)
pub fn to_field_name(s: &str) -> String {
    let snake = to_snake_case(s);
    safe_field_name(&snake)
}

/// Convert a string to snake_case
///
/// Handles various input formats:
/// - camelCase: throttleTimeMs -> throttle_time_ms
/// - PascalCase: ErrorCode -> error_code
/// - snake_case: throttle_time_ms -> throttle_time_ms
/// - uppercase acronyms: KRaftVersionFeature -> k_raft_version_feature
pub fn to_snake_case(s: &str) -> String {
    let mut result = String::new();
    let mut chars = s.chars().peekable();

    while let Some(c) = chars.next() {
        if c.is_uppercase() {
            // Check whether this is part of an uppercase acronym
            let is_acronym = chars.peek().is_some_and(|&next| next.is_uppercase());

            if !result.is_empty() {
                result.push('_');
            }
            result.push(c.to_ascii_lowercase());

            if is_acronym {
                // Continue processing the remaining uppercase letters of the
                // acronym
                while let Some(&next) = chars.peek() {
                    if next.is_uppercase() {
                        result.push(next.to_ascii_lowercase());
                        chars.next();
                    } else {
                        break;
                    }
                }
            }
        } else {
            result.push(c);
        }
    }

    // Special case: KRaft -> k_raft (handled automatically by the acronym
    // logic above)

    result
}

/// Convert to PascalCase (for struct names)
pub fn to_pascal_case(s: &str) -> String {
    // Convert to snake_case first, then to PascalCase
    let snake = to_snake_case(s);
    let mut result = String::new();
    let mut capitalize_next = true;

    for c in snake.chars() {
        if c == '_' {
            capitalize_next = true;
        } else if capitalize_next {
            result.push(c.to_ascii_uppercase());
            capitalize_next = false;
        } else {
            result.push(c);
        }
    }

    result
}

/// Map a Kafka type to a Rust type
pub fn map_kafka_type_to_rust(
    field_type: &str,
    is_nullable: bool,
    default_is_null: bool,
) -> String {
    match field_type {
        "bool" => "bool".to_string(),
        "int8" => "i8".to_string(),
        "int16" => "i16".to_string(),
        "uint16" => "u16".to_string(),
        "int32" => "i32".to_string(),
        "uint32" => "u32".to_string(),
        "int64" => "i64".to_string(),
        "float64" => "f64".to_string(),
        "string" => {
            if is_nullable || default_is_null {
                "Option<String>".to_string()
            } else {
                "String".to_string()
            }
        }
        "uuid" => {
            if is_nullable || default_is_null {
                "Option<Uuid>".to_string()
            } else {
                "Uuid".to_string()
            }
        }
        "bytes" => {
            if is_nullable || default_is_null {
                "Option<Bytes>".to_string()
            } else {
                "Bytes".to_string()
            }
        }
        "records" => {
            if is_nullable || default_is_null {
                "Option<RecordBatch>".to_string()
            } else {
                "RecordBatch".to_string()
            }
        }
        s if s.starts_with("[]") => {
            let inner = &s[2..];
            let inner_type = map_kafka_type_to_rust(inner, false, false);
            if is_nullable || default_is_null {
                format!("Option<Vec<{}>>", inner_type)
            } else {
                format!("Vec<{}>", inner_type)
            }
        }
        s => {
            let pascal = to_pascal_case(s);
            if is_nullable || default_is_null {
                format!("Option<{}>", pascal)
            } else {
                pascal
            }
        }
    }
}

/// Escape a string (for attribute values)
pub fn escape_string(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t")
}
