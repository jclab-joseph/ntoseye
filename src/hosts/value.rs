//! The value tree a `#[record]` renders to (`ntoseye-macros`), apart from
//! any host: the Python SDK builds its classes and `to_dict()` from it
//! (`hosts::python::record`), and the JSON-RPC host writes it as JSON
//! (`hosts::jsonrpc`). Each field's Rust type and mode ([`Plain`], or
//! [`Hex`] and [`Bytes`] from `#[record(hex)]` and `#[record(bytes)]`)
//! choose its [`ToValue`] impl. The scalars, `Option`, `Vec`, `Box`,
//! arrays, [`DiagnosticValue`], [`DiagnosticMetric`], [`Keyed`], records
//! and record enums are the only `ToValue`s, all implemented in this file
//! (the last two by the macro).
//!
//! Under `python-stubs` each impl also names the Python type of its value
//! ([`ToValue::HINT`]), which the SDK's stub prints; see
//! `hosts::python::record` for what the hints must agree with.

#[cfg(feature = "python-stubs")]
use pyo3::inspect::{PyStaticExpr, PyStaticOperator};
#[cfg(feature = "python-stubs")]
use pyo3::types::PyDict;
#[cfg(feature = "python-stubs")]
use pyo3::{PyTypeInfo, type_hint_identifier, type_hint_subscript};

use crate::base::types::{Keyed, VirtAddr};
use crate::nt::target::{DiagnosticMetric, DiagnosticValue};

/// A node in the value tree a record renders to.
pub enum Value {
    /// An address, pointer or status: an int that records show in hex.
    Hex(u64),
    /// A plain count.
    Num(u64),
    /// A signed count.
    Int(i64),
    Bool(bool),
    Str(String),
    /// Raw bytes: `bytes` in the SDK, base64 text in JSON.
    Bytes(Vec<u8>),
    Null,
    List(Vec<Value>),
    /// An ordered key/value object (insertion order is preserved on render).
    Object(Vec<(&'static str, Value)>),
    /// A `#[record]`: rendered as an [`Object`](Self::Object), and as its
    /// own class in the SDK.
    Record(RecordFields),
    /// A value that can fail to read on its own: an `ntoseye.Diagnostic`, or
    /// `{available, value, error}` in plain form (`to_dict()`, JSON).
    Diagnostic(Box<Diagnosed>),
}

pub struct Diagnosed {
    pub value: Option<Value>,
    pub error: Option<String>,
    /// `Some` for a metric, whose provenance is part of the value even when
    /// unknown (`source: null`).
    pub source: Option<Option<String>>,
}

/// How a value of this type renders in mode `M`, and its SDK type there.
pub trait ToValue<M = Plain> {
    fn to_value(&self) -> Value;

    /// The type the field's SDK property returns, for the stub.
    #[cfg(feature = "python-stubs")]
    const HINT: PyStaticExpr;
}

/// A field as it is: numbers are ints, addresses ints the SDK's `repr`
/// shows in hex.
pub enum Plain {}

/// `#[record(hex)]`: integers (a register, ID, or flags value) the SDK's
/// `repr` shows in hex.
pub enum Hex {}

/// `#[record(bytes)]`: a `Vec<u8>` is Python `bytes`.
pub enum Bytes {}

/// The computed properties a `#[record] impl` block adds to its record.
pub trait RecordImpl {
    fn computed(&self, fields: &mut Vec<(&'static str, Value)>);
}

/// A `tagged` record enum: which variant a value is, and that variant's
/// fields. In the SDK, also its class, a subclass of the enum's class or of
/// the record struct that holds it in a `#[record(flatten)]` field (its
/// `base`).
pub trait Variants {
    /// A type whose hint is the `Literal` of the variants' kinds.
    #[cfg(feature = "python")]
    type Kind: ToValue;
    fn kind(&self) -> &'static str;
    fn payload(&self, fields: &mut Vec<(&'static str, Value)>);
    #[cfg(feature = "python")]
    fn class(&self) -> crate::hosts::python::record::Wrap;
}

macro_rules! scalars {
    ($mode:ty: $($t:ty => |$v:ident| $value:expr, $hint:literal;)*) => {$(
        impl ToValue<$mode> for $t {
            fn to_value(&self) -> Value {
                let $v = *self;
                $value
            }
            #[cfg(feature = "python-stubs")]
            const HINT: PyStaticExpr = type_hint_identifier!("builtins", $hint);
        }
    )*};
}
scalars! { Plain:
    u8 => |v| Value::Num(v.into()), "int";
    u16 => |v| Value::Num(v.into()), "int";
    u32 => |v| Value::Num(v.into()), "int";
    u64 => |v| Value::Num(v), "int";
    usize => |v| Value::Num(v as u64), "int";
    i16 => |v| Value::Int(v.into()), "int";
    i32 => |v| Value::Int(v.into()), "int";
    i64 => |v| Value::Int(v), "int";
    // Holds both signed values and full-width `u64` ones (an operand that is
    // either an immediate or a branch target).
    i128 => |v| i64::try_from(v).map_or(Value::Num(v as u64), Value::Int), "int";
    VirtAddr => |v| Value::Hex(v.0), "int";
    bool => |v| Value::Bool(v), "bool";
    &'static str => |v| Value::Str(v.to_string()), "str";
}
scalars! { Hex:
    u8 => |v| Value::Hex(v.into()), "int";
    u16 => |v| Value::Hex(v.into()), "int";
    u32 => |v| Value::Hex(v.into()), "int";
    u64 => |v| Value::Hex(v), "int";
    usize => |v| Value::Hex(v as u64), "int";
    VirtAddr => |v| Value::Hex(v.0), "int";
}

impl ToValue for String {
    fn to_value(&self) -> Value {
        Value::Str(self.clone())
    }
    #[cfg(feature = "python-stubs")]
    const HINT: PyStaticExpr = type_hint_identifier!("builtins", "str");
}

impl ToValue<Bytes> for Vec<u8> {
    fn to_value(&self) -> Value {
        Value::Bytes(self.clone())
    }
    #[cfg(feature = "python-stubs")]
    const HINT: PyStaticExpr = type_hint_identifier!("builtins", "bytes");
}

/// An action that reports nothing (`Debugger.select_partition`): `None`.
impl ToValue for () {
    fn to_value(&self) -> Value {
        Value::Null
    }
    #[cfg(feature = "python-stubs")]
    const HINT: PyStaticExpr = type_hint_identifier!("builtins", "None");
}

impl<M, T: ToValue<M>> ToValue<M> for Keyed<T> {
    fn to_value(&self) -> Value {
        Value::Object(
            self.0
                .iter()
                .map(|(key, value)| (*key, value.to_value()))
                .collect(),
        )
    }
    /// `dict[str, T]`, in the order of the pairs.
    #[cfg(feature = "python-stubs")]
    const HINT: PyStaticExpr = type_hint_subscript!(
        PyDict::TYPE_HINT,
        type_hint_identifier!("builtins", "str"),
        T::HINT
    );
}

impl<M, T: ToValue<M>> ToValue<M> for Option<T> {
    fn to_value(&self) -> Value {
        self.as_ref().map_or(Value::Null, T::to_value)
    }
    /// `T | None`, or `T`'s own hint when that already ends in `| None`
    /// (`Option<Option<T>>`, a tagged enum's optional field).
    #[cfg(feature = "python-stubs")]
    const HINT: PyStaticExpr = if is_optional(&T::HINT) {
        T::HINT
    } else {
        PyStaticExpr::BinOp {
            left: &T::HINT,
            op: PyStaticOperator::BitOr,
            right: &type_hint_identifier!("builtins", "None"),
        }
    };
}

/// Whether `hint` is a union whose last member is `None`, as an `Option`'s.
#[cfg(feature = "python-stubs")]
const fn is_optional(hint: &PyStaticExpr) -> bool {
    let PyStaticExpr::BinOp {
        op: PyStaticOperator::BitOr,
        right: PyStaticExpr::Name { id },
        ..
    } = hint
    else {
        return false;
    };
    let (id, none) = (id.as_bytes(), b"None");
    if id.len() != none.len() {
        return false;
    }
    let mut index = 0;
    while index < id.len() {
        if id[index] != none[index] {
            return false;
        }
        index += 1;
    }
    true
}

impl<M, T: ToValue<M>> ToValue<M> for Vec<T> {
    fn to_value(&self) -> Value {
        Value::List(self.iter().map(T::to_value).collect())
    }
    #[cfg(feature = "python-stubs")]
    const HINT: PyStaticExpr =
        type_hint_subscript!(type_hint_identifier!("builtins", "list"), T::HINT);
}

impl<M, T: ToValue<M>> ToValue<M> for Box<T> {
    fn to_value(&self) -> Value {
        T::to_value(self)
    }
    #[cfg(feature = "python-stubs")]
    const HINT: PyStaticExpr = T::HINT;
}

/// A fixed-size array: a `list`, as a `Vec`.
impl<M, T: ToValue<M>, const N: usize> ToValue<M> for [T; N] {
    fn to_value(&self) -> Value {
        Value::List(self.iter().map(T::to_value).collect())
    }
    #[cfg(feature = "python-stubs")]
    const HINT: PyStaticExpr = <Vec<T> as ToValue<M>>::HINT;
}

fn diagnostic<M, T: ToValue<M>>(
    value: &DiagnosticValue<T>,
    source: Option<Option<String>>,
) -> Value {
    let (value, error) = match value {
        DiagnosticValue::Available(value) => (Some(value.to_value()), None),
        DiagnosticValue::Unavailable(error) => (None, Some(error.clone())),
    };
    Value::Diagnostic(Box::new(Diagnosed {
        value,
        error,
        source,
    }))
}

impl<M, T: ToValue<M>> ToValue<M> for DiagnosticValue<T> {
    fn to_value(&self) -> Value {
        diagnostic(self, None)
    }
    /// `ntoseye.Diagnostic[T]`: the package declares `Diagnostic` in Python,
    /// generic over its value.
    #[cfg(feature = "python-stubs")]
    const HINT: PyStaticExpr =
        type_hint_subscript!(type_hint_identifier!("ntoseye", "Diagnostic"), T::HINT);
}

/// A [`DiagnosticValue`] that also names where the value came from
/// (`source`, possibly unknown).
impl<M, T: ToValue<M>> ToValue<M> for DiagnosticMetric<T> {
    fn to_value(&self) -> Value {
        let source = self.source.map(|source| source.to_string());
        diagnostic(&self.value, Some(source))
    }
    #[cfg(feature = "python-stubs")]
    const HINT: PyStaticExpr = <DiagnosticValue<T> as ToValue<M>>::HINT;
}

/// A record's fields in order, and the SDK class it becomes.
pub struct RecordFields {
    pub fields: Vec<(&'static str, Value)>,
    /// Wraps the fields' `BaseRecord` in the record's class.
    #[cfg(feature = "python")]
    pub class: crate::hosts::python::record::Wrap,
}
