//! `crate::hosts::python::record` for a build with `jsonrpc` and without
//! `python`: the value tree a `#[record]` renders to, at the path the
//! `#[record]` macro names, without the SDK's classes and stub hints. It is
//! the pyo3-free part of `src/hosts/python/record.rs`, kept the same, so a
//! record renders to the same tree with and without Python; a new `ToValue`
//! impl there needs its copy here, or a record using it fails to compile in
//! this build. The JSON-RPC host writes the tree as JSON.

pub mod record {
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
    /// fields.
    pub trait Variants {
        fn kind(&self) -> &'static str;
        fn payload(&self, fields: &mut Vec<(&'static str, Value)>);
    }

    macro_rules! scalars {
        ($mode:ty: $($t:ty => |$v:ident| $value:expr, $hint:literal;)*) => {$(
            impl ToValue<$mode> for $t {
                fn to_value(&self) -> Value {
                    let $v = *self;
                    $value
                }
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
    }

    impl ToValue<Bytes> for Vec<u8> {
        fn to_value(&self) -> Value {
            Value::Bytes(self.clone())
        }
    }

    /// An action that reports nothing (`Debugger.select_partition`): `None`.
    impl ToValue for () {
        fn to_value(&self) -> Value {
            Value::Null
        }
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
    }

    impl<M, T: ToValue<M>> ToValue<M> for Option<T> {
        fn to_value(&self) -> Value {
            self.as_ref().map_or(Value::Null, T::to_value)
        }
    }

    impl<M, T: ToValue<M>> ToValue<M> for Vec<T> {
        fn to_value(&self) -> Value {
            Value::List(self.iter().map(T::to_value).collect())
        }
    }

    impl<M, T: ToValue<M>> ToValue<M> for Box<T> {
        fn to_value(&self) -> Value {
            T::to_value(self)
        }
    }

    /// A fixed-size array: a `list`, as a `Vec`.
    impl<M, T: ToValue<M>, const N: usize> ToValue<M> for [T; N] {
        fn to_value(&self) -> Value {
            Value::List(self.iter().map(T::to_value).collect())
        }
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
    }

    /// A [`DiagnosticValue`] that also names where the value came from
    /// (`source`, possibly unknown).
    impl<M, T: ToValue<M>> ToValue<M> for DiagnosticMetric<T> {
        fn to_value(&self) -> Value {
            let source = self.source.map(|source| source.to_string());
            diagnostic(&self.value, Some(source))
        }
    }

    /// A record's fields in order.
    pub struct RecordFields {
        pub fields: Vec<(&'static str, Value)>,
    }
}
