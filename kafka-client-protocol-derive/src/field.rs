// src/field.rs
use crate::version_range::VersionRange;
#[allow(unused_imports)]
use proc_macro2::Span;
#[allow(unused_imports)]
use quote::ToTokens;
#[allow(unused_imports)]
use quote::format_ident;
use syn::{Field, GenericArgument, Ident, PathArguments, Type};

/// `Option<T>` 字段内层类型的线格式分类。
///
/// Kafka 的可空性线格式按字段类型区分：可空 string/bytes/array 有各自的长
/// 度前缀约定；灵活版本里的可空 struct 用 presence marker；而 `Option<T>` 的
/// `Message` impl 只是自描述的可空消息体封装。derive 生成 encode/decode/size
/// 时必须按这里的分类选择同一种线格式，保证三者严格对称。
#[derive(Debug, Clone)]
pub enum OptionInner {
    /// `Option<Vec<T>>`，元素类型为 `T`。
    Vec(Type),
    /// `Option<String>`。
    String,
    /// `Option<Bytes>`。
    Bytes,
    /// `Option<T>` 且标记了 `encoded_as_bytes`（如 `Option<RecordBatch>`）。
    EncodedAsBytes(Type),
    /// `Option<Struct>`：灵活版本用 Kafka compact nullable struct 的单字节
    /// marker（负数 = null，非负 = 存在；Kafka 写 -1 / 1）。
    Struct(Type),
    /// 其它（标量/Uuid 等）：使用 `Option<T>` 的“可空消息体”封套。
    Scalar(Type),
}

/// 字段信息
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct FieldInfo {
    /// 字段名
    pub name: Ident,
    /// Rust 类型
    pub ty: Type,
    /// 版本范围
    pub versions: VersionRange,
    /// 可空版本范围
    pub nullable_versions: Option<VersionRange>,
    /// 标签字段的标签号
    pub tag: Option<u32>,
    /// 标签字段适用的版本范围
    pub tagged_versions: Option<VersionRange>,
    /// 是否可忽略
    pub ignorable: bool,
    /// 自定义默认值
    pub default: Option<String>,
    /// 是否作为 map key
    pub map_key: bool,
    /// 字段说明
    pub about: Option<String>,
    /// 字段在线格式中是 bytes 类型但映射为结构体（如 records: Option<RecordBatch>）
    pub encoded_as_bytes: bool,
}

impl FieldInfo {
    /// 从 syn::Field 解析
    pub fn from_field(field: &Field) -> Self {
        let name = field.ident.clone().unwrap();
        let ty = field.ty.clone();

        let mut state = FieldParseState::default();

        for attr in &field.attrs {
            if attr.path().is_ident("kafka") {
                parse_kafka_attr(attr, &mut state);
            }
        }

        Self {
            name,
            ty,
            versions: state.versions,
            nullable_versions: state.nullable_versions,
            tag: state.tag,
            tagged_versions: state.tagged_versions,
            ignorable: state.ignorable,
            default: state.default,
            map_key: state.map_key,
            about: state.about,
            encoded_as_bytes: state.encoded_as_bytes,
        }
    }

    /// 获取类型的字符串表示
    pub fn type_str(&self) -> String {
        let ty = &self.ty;
        quote::quote! { #ty }.to_string()
    }

    /// 获取内部类型（如果是 Option<T>，返回 T 的类型字符串）
    #[allow(dead_code)]
    pub fn inner_type_str(&self) -> String {
        if let Some(inner) = Self::extract_option_inner(&self.ty) {
            quote::quote! { #inner }.to_string()
        } else {
            self.type_str()
        }
    }

    /// 检查类型是否是 Option<T>
    pub fn is_option(&self) -> bool {
        Self::is_option_type(&self.ty)
    }

    /// 检查类型是否是 Vec<T>
    pub fn is_vec(&self) -> bool {
        Self::is_vec_type(&self.ty)
    }

    /// 检查类型是否是 String
    pub fn is_string(&self) -> bool {
        Self::wire_type_name(&self.ty) == "String"
    }

    /// 检查类型是否是 Bytes
    pub fn is_bytes(&self) -> bool {
        Self::wire_type_name(&self.ty) == "Bytes"
    }

    /// 检查类型是否是 bool
    pub fn is_bool(&self) -> bool {
        Self::wire_type_name(&self.ty) == "bool"
    }

    /// 检查类型是否是整数类型
    pub fn is_integer(&self) -> bool {
        let s = Self::wire_type_name(&self.ty);
        matches!(
            s.as_str(),
            "i8" | "i16" | "i32" | "i64" | "u8" | "u16" | "u32" | "u64"
        )
    }

    /// 检查类型是否是浮点类型
    pub fn is_float(&self) -> bool {
        Self::wire_type_name(&self.ty) == "f64"
    }

    /// 检查类型是否是数字类型
    #[allow(dead_code)]
    pub fn is_numeric(&self) -> bool {
        self.is_integer() || self.is_float()
    }

    /// 检查类型是否是 UUID
    pub fn is_uuid(&self) -> bool {
        Self::wire_type_name(&self.ty) == "Uuid"
    }

    /// 检查字段是否在指定版本存在
    #[allow(dead_code)]
    pub fn is_available(&self, version: i16) -> bool {
        self.versions.contains(version)
    }

    /// 检查字段在指定版本是否可空
    #[allow(dead_code)]
    pub fn is_nullable(&self, version: i16) -> bool {
        self.nullable_versions
            .as_ref()
            .map(|v| v.contains(version))
            .unwrap_or(false)
    }

    /// 检查是否为标签字段
    #[allow(dead_code)]
    pub fn is_tagged(&self, version: i16) -> bool {
        self.tagged_versions
            .as_ref()
            .map(|v| v.contains(version))
            .unwrap_or(false)
    }

    /// 获取编码方法名
    #[allow(dead_code)]
    pub fn encode_method(&self, use_flexible: bool) -> String {
        #[allow(unused_variables)]
        let ty_str = self.type_str();

        if self.is_option() {
            return if use_flexible {
                "encode_compact_nullable".to_string()
            } else {
                "encode_nullable".to_string()
            };
        }

        if self.is_string() {
            return if use_flexible {
                "encode_compact_string".to_string()
            } else {
                "encode_string".to_string()
            };
        }

        if self.is_bytes() {
            return if use_flexible {
                "encode_compact_bytes".to_string()
            } else {
                "encode_bytes".to_string()
            };
        }

        if self.is_vec() {
            return if use_flexible {
                "encode_compact_array".to_string()
            } else {
                "encode_array".to_string()
            };
        }

        "encode_primitive".to_string()
    }

    /// 获取解码方法名
    #[allow(dead_code)]
    pub fn decode_method(&self, use_flexible: bool) -> String {
        #[allow(unused_variables)]
        let ty_str = self.type_str();

        if self.is_option() {
            return if use_flexible {
                "decode_compact_nullable".to_string()
            } else {
                "decode_nullable".to_string()
            };
        }

        if self.is_string() {
            return if use_flexible {
                "decode_compact_string".to_string()
            } else {
                "decode_string".to_string()
            };
        }

        if self.is_bytes() {
            return if use_flexible {
                "decode_compact_bytes".to_string()
            } else {
                "decode_bytes".to_string()
            };
        }

        if self.is_vec() {
            return if use_flexible {
                "decode_compact_array".to_string()
            } else {
                "decode_array".to_string()
            };
        }

        "decode_primitive".to_string()
    }

    // ============ 静态辅助方法 ============

    /// Last path segment of a `Type::Path` (`Option<T>`, `std::option::Option<T>`
    /// and `core::option::Option<T>` all yield the `Option` segment).
    fn last_segment(ty: &Type) -> Option<&syn::PathSegment> {
        match ty {
            Type::Path(type_path) => type_path.path.segments.last(),
            _ => None,
        }
    }

    /// Wire-level type name, independent of how the type was imported/qualified.
    ///
    /// `bytes::Bytes` -> `Bytes`, `std::string::String` -> `String`,
    /// `std::primitive::i32` -> `i32`, `Vec<T>`/`Option<T>` -> `Vec`/`Option`.
    /// Non-path types fall back to their compact token string.
    pub(crate) fn wire_type_name(ty: &Type) -> String {
        if let Some(segment) = Self::last_segment(ty) {
            return segment.ident.to_string();
        }
        quote::ToTokens::to_token_stream(ty)
            .to_string()
            .replace(' ', "")
    }

    /// 检查类型是否是 Option<T>
    pub fn is_option_type(ty: &Type) -> bool {
        Self::last_segment(ty).is_some_and(|segment| segment.ident == "Option")
    }

    /// 检查类型是否是 Vec<T>
    pub fn is_vec_type(ty: &Type) -> bool {
        Self::last_segment(ty).is_some_and(|segment| segment.ident == "Vec")
    }

    /// 从 Option<T> 中提取内部类型
    pub fn extract_option_inner(ty: &Type) -> Option<Type> {
        if let Some(segment) = Self::last_segment(ty)
            && segment.ident == "Option"
            && let PathArguments::AngleBracketed(args) = &segment.arguments
            && let Some(GenericArgument::Type(inner)) = args.args.first()
        {
            return Some(inner.clone());
        }
        None
    }

    /// 将 `Option<T>` 字段按线格式分类；非 `Option` 字段返回 `None`。
    pub fn option_inner(&self) -> Option<OptionInner> {
        let inner = Self::extract_option_inner(&self.ty)?;
        if self.encoded_as_bytes {
            return Some(OptionInner::EncodedAsBytes(inner));
        }
        if let Some(item) = Self::extract_vec_inner(&inner) {
            return Some(OptionInner::Vec(item));
        }
        match Self::wire_type_name(&inner).as_str() {
            "String" => Some(OptionInner::String),
            "Bytes" => Some(OptionInner::Bytes),
            // Kafka forbids nullable scalars/uuid; keep the self-describing
            // `Option<T>` envelope for these Rust-only cases.
            "bool" | "i8" | "u8" | "i16" | "u16" | "i32" | "u32" | "i64" | "u64" | "f64"
            | "Uuid" => Some(OptionInner::Scalar(inner)),
            _ => Some(OptionInner::Struct(inner)),
        }
    }

    /// 从 Vec<T> 中提取内部类型
    pub fn extract_vec_inner(ty: &Type) -> Option<Type> {
        if let Some(segment) = Self::last_segment(ty)
            && segment.ident == "Vec"
            && let PathArguments::AngleBracketed(args) = &segment.arguments
            && let Some(GenericArgument::Type(inner)) = args.args.first()
        {
            return Some(inner.clone());
        }
        None
    }
}

/// 字段解析状态
struct FieldParseState {
    versions: VersionRange,
    nullable_versions: Option<VersionRange>,
    tag: Option<u32>,
    tagged_versions: Option<VersionRange>,
    ignorable: bool,
    default: Option<String>,
    map_key: bool,
    about: Option<String>,
    encoded_as_bytes: bool,
}

impl Default for FieldParseState {
    fn default() -> Self {
        Self {
            versions: VersionRange::All,
            nullable_versions: None,
            tag: None,
            tagged_versions: None,
            ignorable: false,
            default: None,
            map_key: false,
            about: None,
            encoded_as_bytes: false,
        }
    }
}

/// 解析 kafka 属性
fn parse_kafka_attr(attr: &syn::Attribute, state: &mut FieldParseState) {
    attr.parse_nested_meta(|meta| {
        if meta.path.is_ident("versions") {
            let value: syn::LitStr = meta.value()?.parse()?;
            state.versions = VersionRange::parse(&value.value());
        } else if meta.path.is_ident("nullable_versions") {
            let value: syn::LitStr = meta.value()?.parse()?;
            state.nullable_versions = Some(VersionRange::parse(&value.value()));
        } else if meta.path.is_ident("tag") {
            let value: syn::LitInt = meta.value()?.parse()?;
            state.tag = Some(value.base10_parse()?);
        } else if meta.path.is_ident("tagged_versions") {
            let value: syn::LitStr = meta.value()?.parse()?;
            state.tagged_versions = Some(VersionRange::parse(&value.value()));
        } else if meta.path.is_ident("ignorable") {
            state.ignorable = true;
        } else if meta.path.is_ident("default") {
            // The generator historically emitted unquoted literals
            // (`default = -1`, `default = None`), so accept any expression and
            // normalise it instead of requiring a string literal.
            let value: syn::Expr = meta.value()?.parse()?;
            state.default = Some(normalize_default_expr(&value));
        } else if meta.path.is_ident("map_key") {
            state.map_key = true;
        } else if meta.path.is_ident("about") {
            let value: syn::LitStr = meta.value()?.parse()?;
            state.about = Some(value.value());
        } else if meta.path.is_ident("encoded_as_bytes") {
            state.encoded_as_bytes = true;
        }
        Ok(())
    })
    .ok();
}

fn normalize_default_expr(expr: &syn::Expr) -> String {
    use syn::Expr;
    match expr {
        Expr::Lit(lit) => match &lit.lit {
            syn::Lit::Str(s) => s.value(),
            syn::Lit::Int(i) => i.base10_digits().to_string(),
            syn::Lit::Bool(b) => b.value.to_string(),
            syn::Lit::Float(f) => f.base10_digits().to_string(),
            other => quote::ToTokens::to_token_stream(other).to_string(),
        },
        Expr::Path(path) => path
            .path
            .get_ident()
            .map(|ident| ident.to_string())
            .unwrap_or_else(|| "null".to_string()),
        Expr::Unary(unary) if matches!(unary.op, syn::UnOp::Neg(_)) => {
            format!("-{}", normalize_default_expr(&unary.expr))
        }
        Expr::Call(call) => {
            // `String::new()` (generated for `default = ""`).
            let tokens = quote::ToTokens::to_token_stream(&call.func).to_string();
            if tokens.replace(' ', "") == "String::new" {
                String::new()
            } else {
                quote::ToTokens::to_token_stream(expr).to_string()
            }
        }
        other => quote::ToTokens::to_token_stream(other).to_string(),
    }
}
