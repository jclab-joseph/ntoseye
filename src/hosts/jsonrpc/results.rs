//! The records a line's commands return, kept for a host that sends them on
//! beside the text (JSON-RPC). Every `#[command]` handler that returns a
//! result offers it here before it renders it, and [`capture_results`]
//! collects one entry per command run inside it, in the order they ran: a
//! command that failed offers nothing, nor does one that drives the target
//! (`g`, `p`, whose stop the run state reports) or dispatches other commands
//! (`.foreach`, whose commands offer their own). The value is the result's
//! value tree ([`ToValue`]), the record the Python SDK returns, and
//! [`Value::Null`] for a result that has none (an action that prints as it
//! goes). Outside [`capture_results`] nothing is converted.

use std::cell::RefCell;

use crate::hosts::python::record::{ToValue, Value};

/// One command's result: its canonical name (`!analyze` for `analyze`) and
/// its record, `Null` when it has none.
pub struct CommandResult {
    pub command: &'static str,
    pub value: Value,
}

thread_local! {
    /// The results of the commands run inside [`capture_results`], or `None`
    /// outside it. Commands run on the thread that dispatches the line.
    static RESULTS: RefCell<Option<Vec<CommandResult>>> = const { RefCell::new(None) };
}

/// Run `f`, and return what it returned with the results its commands
/// offered. Nested calls each keep their own: an inner call's results are
/// not the outer's.
pub fn capture_results<R>(f: impl FnOnce() -> R) -> (R, Vec<CommandResult>) {
    /// Puts back the enclosing call's results, also when `f` panics.
    struct Restore(Option<Vec<CommandResult>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let outer = self.0.take();
            RESULTS.with(|results| *results.borrow_mut() = outer);
        }
    }
    let restore = Restore(RESULTS.with(|results| results.replace(Some(Vec::new()))));
    let value = f();
    let captured = RESULTS
        .with(|results| results.borrow_mut().take())
        .unwrap_or_default();
    drop(restore);
    (value, captured)
}

/// Offer a command's result: `value` is called, and its value kept, only
/// inside [`capture_results`]. [`offer!`] calls this.
#[doc(hidden)]
pub fn keep(command: &'static str, value: impl FnOnce() -> Option<Value>) {
    let capturing = RESULTS.with(|results| results.borrow().is_some());
    if !capturing {
        return;
    }
    let value = value().unwrap_or(Value::Null);
    RESULTS.with(|results| {
        if let Some(results) = results.borrow_mut().as_mut() {
            results.push(CommandResult { command, value });
        }
    });
}

/// Offer a command's result, `offer!(name, value)`: what every `#[command]`
/// handler runs before it renders. It expands where the result's type is
/// concrete, which [`Structured`] needs.
macro_rules! offer {
    ($command:expr, $result:expr) => {
        $crate::hosts::jsonrpc::results::keep($command, || {
            #[allow(unused_imports)]
            use $crate::hosts::jsonrpc::results::{ViaNothing as _, ViaToValue as _};
            (&$crate::hosts::jsonrpc::results::Structured(&$result)).structured()
        })
    };
}
pub(crate) use offer;

/// A command's result, whose value tree [`ViaToValue`] gives when its type
/// has one and [`ViaNothing`] (`None`) when it has not. The handler calls
/// `(&Structured(&value)).structured()` on the concrete type, and method
/// resolution picks `ViaToValue` first, since it needs no extra reference.
#[doc(hidden)]
pub struct Structured<'a, T>(pub &'a T);

#[doc(hidden)]
pub trait ViaToValue {
    fn structured(&self) -> Option<Value>;
}

impl<T: ToValue> ViaToValue for Structured<'_, T> {
    fn structured(&self) -> Option<Value> {
        Some(self.0.to_value())
    }
}

#[doc(hidden)]
pub trait ViaNothing {
    fn structured(&self) -> Option<Value>;
}

impl<T> ViaNothing for &Structured<'_, T> {
    fn structured(&self) -> Option<Value> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Opaque;

    // The same expression for both, as the handler writes it for every type.
    #[allow(clippy::needless_borrow)]
    #[test]
    fn a_result_is_kept_only_when_it_has_a_value_tree() {
        #[allow(unused_imports)]
        use super::{ViaNothing as _, ViaToValue as _};
        assert!(matches!(
            (&Structured(&7u32)).structured(),
            Some(Value::Num(7))
        ));
        assert!((&Structured(&Opaque)).structured().is_none());
    }

    #[test]
    fn results_are_kept_only_while_captured_and_per_call() {
        keep("outside", || panic!("converted outside a capture"));
        let ((), outer) = capture_results(|| {
            keep("first", || Some(Value::Num(1)));
            let ((), inner) = capture_results(|| keep("inner", || Some(Value::Num(2))));
            assert_eq!(inner.len(), 1);
            keep("none", || None);
            keep("last", || Some(Value::Num(3)));
        });
        let commands: Vec<&str> = outer.iter().map(|result| result.command).collect();
        assert_eq!(commands, ["first", "none", "last"]);
        assert!(matches!(outer[1].value, Value::Null));
    }
}
