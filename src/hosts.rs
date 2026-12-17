#[cfg(feature = "cli")]
pub mod cli;
#[cfg(feature = "cli")]
pub mod configure;
#[cfg(feature = "dap")]
pub mod dap;
#[cfg(feature = "gdbserver")]
pub mod gdbserver;
#[cfg(feature = "jsonrpc")]
pub mod jsonrpc;
#[cfg(feature = "mcp")]
pub mod mcp;
#[cfg(feature = "python")]
pub mod python;
#[cfg(all(feature = "jsonrpc", not(feature = "python")))]
#[path = "hosts/jsonrpc/python_shim.rs"]
pub mod python;
#[cfg(feature = "repl")]
pub mod repl;
#[cfg(any(feature = "dap", feature = "gdbserver", feature = "jsonrpc"))]
mod termination;
#[cfg(feature = "repl")]
pub mod ui;
