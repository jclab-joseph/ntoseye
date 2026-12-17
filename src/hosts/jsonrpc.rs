//! JSON-RPC 2.0 server over stdin and stdout: the REPL's command language
//! for a program that wants each command's result as data.
//!
//! Each line of stdin is one request (or a batch, a JSON array of them), and
//! each response is one line of stdout; nothing else is written to stdout,
//! and the server's own messages go to stderr. A request is answered before
//! the next is read, in order.
//!
//! `execute` runs one REPL line, as typed at the prompt, and returns its
//! text with every command's record (`results`): the record the command
//! rendered as that text, the value the Python SDK's method of the same
//! command returns, written as its `to_dict()` is (see [`write_json`]).
//! `analyze` is `!analyze`'s record alone, built as the SDK's `triage()`,
//! `hang()` and `decode_bugcheck()` build it, `status` the run state, and
//! `shutdown` (or closing stdin) releases the target and ends the server.
//!
//! Run control is MCP's, and the REPL sees `execute` as an MCP client: a
//! resuming command waits up to `timeout_ms` for the next stop, and
//! otherwise hands control back with the target running, which the server
//! services between requests. See
//! `docs/integrations/jsonrpc.md` for the methods' parameters and results.

use std::fmt::Write as _;
use std::io::{self, BufRead, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::time::Duration;

use base64::Engine as _;
use serde_json::{Map, Value as Json, json};

use crate::TargetSpec;
use crate::analysis::triage_report::TriageReport;
use crate::analysis::triage_report::hang::{BugcheckDecoding, gather_hang_report};
use crate::analysis::triage_report::power_failure_finding;
use crate::backend::dbg_backend::BugcheckInfo;
use crate::base::error::Result;
use crate::base::output;
use crate::hosts::python::record::{Diagnosed, Plain, RecordFields, ToValue, Value};
use crate::hosts::repl::{
    RemoteClient, ReplStore, StopWaitBudget, open_session, run_remote_command,
};
use crate::hosts::termination;
use crate::nt::bugchecks::analyze_bugcheck;
use crate::session::Session;

use self::results::{CommandResult, capture_results};

pub mod results;

/// How often the server services a running target between requests.
const IDLE_TICK: Duration = Duration::from_millis(20);
/// How long `execute` waits for a stop when the request does not say.
const DEFAULT_TIMEOUT_MS: u64 = 10_000;
/// The longest wait a request may ask for, so the server, which answers one
/// request at a time, always reads the next one.
const MAX_TIMEOUT_MS: u64 = 300_000;

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
const INTERNAL_ERROR: i64 = -32603;
/// A server error (the range JSON-RPC leaves to the server): `analyze`
/// could not read the target.
const COMMAND_FAILED: i64 = -32000;

/// Attach to `spec` and serve requests from stdin until `shutdown`, the end
/// of stdin, or a termination signal; then release the target as `q` does.
pub fn run(spec: TargetSpec) -> Result<()> {
    // Anything the attach prints is for a person, and stdout is the client's.
    let (opened, text) = output::capture(|| open_session(&spec, &mut |line| eprintln!("{line}")));
    eprint!("{text}");
    let mut session = opened?;
    let cancel = Arc::new(AtomicBool::new(false));
    session.target.set_interrupt(Arc::clone(&cancel));
    let terminating = termination::install(&cancel);

    let (tx, rx) = mpsc::channel();
    spawn_reader(tx);
    eprintln!("ntoseye-jsonrpc: serving over stdio");
    let mut server = Server::new(session, cancel);
    server.serve(&rx, &terminating, &mut io::stdout().lock());
    if terminating.load(Ordering::SeqCst) {
        eprintln!("ntoseye-jsonrpc: termination signal received; detaching");
    }
    if let Err(error) = server.session.cleanup_for_exit() {
        eprintln!("ntoseye-jsonrpc: debugger cleanup failed; target was not resumed: {error}");
    }
    Ok(())
}

/// What the stdin reader hands the server.
enum Incoming {
    Line(Vec<u8>),
    Eof,
    Error(io::Error),
}

/// Read stdin a line at a time on a thread of its own, so the server can
/// service a running target while it waits for the next request.
fn spawn_reader(tx: Sender<Incoming>) {
    std::thread::spawn(move || {
        let mut stdin = io::stdin().lock();
        loop {
            let mut line = Vec::new();
            let message = match stdin.read_until(b'\n', &mut line) {
                Ok(0) => Incoming::Eof,
                Ok(_) => Incoming::Line(line),
                Err(error) => Incoming::Error(error),
            };
            let last = !matches!(message, Incoming::Line(_));
            if tx.send(message).is_err() || last {
                return;
            }
        }
    });
}

/// A JSON-RPC error object.
#[derive(Debug)]
struct RpcError {
    code: i64,
    message: String,
    data: Option<Json>,
}

impl RpcError {
    fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    fn invalid_params(message: impl Into<String>) -> Self {
        Self::new(INVALID_PARAMS, message)
    }
}

/// The session and what the server keeps between requests.
struct Server {
    session: Session,
    /// The REPL state `execute` keeps between calls (aliases, the `u` and
    /// `ls` cursors), as the prompt keeps it between lines.
    repl: Option<ReplStore>,
    /// Cursor into the guest's debug output; each `execute` returns the
    /// lines since the previous one.
    debug_seq: u64,
    /// Raised by a termination signal, to end a wait or a long command.
    cancel: Arc<AtomicBool>,
    /// `shutdown` was answered.
    done: bool,
}

impl Server {
    fn new(session: Session, cancel: Arc<AtomicBool>) -> Self {
        Self {
            session,
            repl: None,
            debug_seq: 0,
            cancel,
            done: false,
        }
    }

    fn serve(&mut self, rx: &Receiver<Incoming>, terminating: &AtomicBool, out: &mut impl Write) {
        while !self.done && !terminating.load(Ordering::SeqCst) {
            match rx.recv_timeout(IDLE_TICK) {
                Ok(Incoming::Line(line)) => {
                    if let Some(response) = self.handle_line(&line) {
                        // A client that stopped reading has gone; so does
                        // the server.
                        if writeln!(out, "{response}")
                            .and_then(|()| out.flush())
                            .is_err()
                        {
                            return;
                        }
                    }
                }
                Ok(Incoming::Eof) | Err(RecvTimeoutError::Disconnected) => return,
                Ok(Incoming::Error(error)) => {
                    eprintln!("ntoseye-jsonrpc: reading stdin: {error}");
                    return;
                }
                Err(RecvTimeoutError::Timeout) => self.service(),
            }
        }
    }

    /// Between requests, take in a stop a running target reached, so a
    /// breakpoint hit in the wrong process resumes instead of leaving the
    /// guest frozen; the next `execute` shows the stop.
    fn service(&mut self) {
        if !self.session.backend.is_running() {
            return;
        }
        let ((), text) = output::capture(|| self.session.service_idle());
        eprint!("{text}");
    }

    /// The response to one line of stdin: a request, a notification (no
    /// response), or a batch of them. `None` when there is nothing to send.
    fn handle_line(&mut self, line: &[u8]) -> Option<String> {
        if line.iter().all(u8::is_ascii_whitespace) {
            return None;
        }
        let message: Json = match serde_json::from_slice(line) {
            Ok(message) => message,
            Err(error) => {
                return Some(error_response(
                    &Json::Null,
                    &RpcError::new(PARSE_ERROR, format!("parse error: {error}")),
                ));
            }
        };
        match message {
            Json::Array(batch) if batch.is_empty() => Some(error_response(
                &Json::Null,
                &RpcError::new(INVALID_REQUEST, "an empty batch"),
            )),
            Json::Array(batch) => {
                let mut responses = Vec::new();
                for message in batch {
                    // Stop at `shutdown`: the target is released after it.
                    if self.done {
                        break;
                    }
                    responses.extend(self.handle_message(message));
                }
                (!responses.is_empty()).then(|| format!("[{}]", responses.join(",")))
            }
            message => self.handle_message(message),
        }
    }

    /// One request's response, or `None` for a notification.
    fn handle_message(&mut self, message: Json) -> Option<String> {
        let Json::Object(mut request) = message else {
            return Some(error_response(
                &Json::Null,
                &RpcError::new(INVALID_REQUEST, "a request is a JSON object"),
            ));
        };
        let id = request.remove("id");
        let reply_to = id.clone().unwrap_or(Json::Null);
        if !matches!(
            id,
            None | Some(Json::Null | Json::Number(_) | Json::String(_))
        ) {
            return Some(error_response(
                &Json::Null,
                &RpcError::new(INVALID_REQUEST, "id is a string, a number or null"),
            ));
        }
        if request.get("jsonrpc").and_then(Json::as_str) != Some("2.0") {
            return Some(error_response(
                &reply_to,
                &RpcError::new(INVALID_REQUEST, "jsonrpc must be \"2.0\""),
            ));
        }
        let Some(Json::String(method)) = request.remove("method") else {
            return Some(error_response(
                &reply_to,
                &RpcError::new(INVALID_REQUEST, "method is a string"),
            ));
        };
        let params = match request.remove("params") {
            None | Some(Json::Null) => Map::new(),
            Some(Json::Object(params)) => params,
            Some(_) => {
                return Some(error_response(
                    &reply_to,
                    &RpcError::invalid_params("params is an object of named parameters"),
                ));
            }
        };
        self.cancel.store(false, Ordering::SeqCst);
        // A bug in one request fails that request, not the server, which
        // still owes the target its cleanup.
        let outcome =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.call(&method, params)))
                .unwrap_or_else(|payload| {
                    let message = payload
                        .downcast_ref::<&str>()
                        .map(|message| (*message).to_string())
                        .or_else(|| payload.downcast_ref::<String>().cloned())
                        .unwrap_or_else(|| "unknown panic".to_string());
                    Err(RpcError::new(
                        INTERNAL_ERROR,
                        format!("the request failed: {message}"),
                    ))
                });
        // A notification is not answered, even when it fails.
        id.as_ref()?;
        Some(match outcome {
            Ok(result) => {
                let mut response = String::from("{\"jsonrpc\":\"2.0\",\"id\":");
                response.push_str(&reply_to.to_string());
                response.push_str(",\"result\":");
                write_json(&result, &mut response);
                response.push('}');
                response
            }
            Err(error) => error_response(&reply_to, &error),
        })
    }

    fn call(
        &mut self,
        method: &str,
        params: Map<String, Json>,
    ) -> std::result::Result<Value, RpcError> {
        match method {
            "execute" => {
                let mut params = Params::new(params, &["line", "timeout_ms"])?;
                let line = params.string("line")?;
                let timeout = params.timeout_ms()?;
                let run = self.execute(&line, timeout);
                Ok(run.into_value())
            }
            "analyze" => {
                let mut params = Params::new(params, &["verbose", "hang", "show"])?;
                let verbose = params.flag("verbose")?;
                let hang = params.flag("hang")?;
                let show = show_param(&mut params)?;
                let (analysis, text) = output::capture(|| self.analyze(verbose, hang, show));
                eprint!("{text}");
                analysis
            }
            "status" => {
                Params::new(params, &[])?;
                let (status, text) = output::capture(|| self.session.run_status());
                eprint!("{text}");
                Ok(ToValue::<Plain>::to_value(&status))
            }
            "shutdown" => {
                Params::new(params, &[])?;
                self.done = true;
                Ok(Value::Null)
            }
            other => Err(RpcError::new(
                METHOD_NOT_FOUND,
                format!("no method '{other}': execute, analyze, status, or shutdown"),
            )),
        }
    }

    /// `!analyze [-v] [-hang] [-show ...]`'s records, read as the command
    /// reads them: `{show, report, hang}`. `report` comes without `-show`
    /// and `-hang`, or with `-show` and `verbose`, as at the prompt.
    fn analyze(
        &mut self,
        verbose: bool,
        hang: bool,
        show: Option<BugcheckInfo>,
    ) -> std::result::Result<Value, RpcError> {
        let session = &mut self.session;
        if hang || show.is_some() {
            session.target.require_kernel().map_err(|error| {
                let option = if show.is_some() { "show" } else { "hang" };
                RpcError::new(COMMAND_FAILED, format!("analyze {option}: {error}"))
            })?;
        }
        let show = show.map(|info| BugcheckDecoding {
            analysis: analyze_bugcheck(&session.target, &info),
            power: power_failure_finding(session, info.code, &info.parameters),
        });
        let (report, hang) = if hang {
            (None, Some(gather_hang_report(session)))
        } else if show.is_none() || verbose {
            (Some(TriageReport::build(session)), None)
        } else {
            (None, None)
        };
        Ok(Value::Object(vec![
            ("show", ToValue::<Plain>::to_value(&show)),
            ("report", ToValue::<Plain>::to_value(&report)),
            ("hang", ToValue::<Plain>::to_value(&hang)),
        ]))
    }

    /// Run `line` as the REPL would, and collect its text, its commands'
    /// records, and the guest's debug output since the previous call.
    fn execute(&mut self, line: &str, timeout: Duration) -> Execution {
        let budget = StopWaitBudget::new(timeout, Arc::clone(&self.cancel));
        let (remote, results) = capture_results(|| {
            run_remote_command(
                &mut self.session,
                &mut self.repl,
                // MCP's policy is JSON-RPC's (bounded waits, `quit` refused).
                RemoteClient::Mcp,
                line,
                budget,
            )
        });
        let page = self.session.read_debug_output(self.debug_seq);
        self.debug_seq = page.next_seq;
        Execution {
            ok: remote.ok && !remote.reported_error,
            output: remote.text,
            results,
            dbgprint: page.lines.into_iter().map(|line| line.text).collect(),
            status: ToValue::<Plain>::to_value(&remote.status),
        }
    }
}

/// What `execute` returns.
struct Execution {
    /// Every command on the line ran, and none reported an error.
    ok: bool,
    /// The line's text, as the prompt shows it, without styling.
    output: String,
    results: Vec<CommandResult>,
    dbgprint: Vec<String>,
    status: Value,
}

impl Execution {
    /// `{ok, output, results: [{command, value}], dbgprint, status}`.
    fn into_value(self) -> Value {
        let results = self
            .results
            .into_iter()
            .map(|result| {
                Value::Object(vec![
                    ("command", Value::Str(result.command.to_string())),
                    ("value", result.value),
                ])
            })
            .collect();
        Value::Object(vec![
            ("ok", Value::Bool(self.ok)),
            ("output", Value::Str(self.output)),
            ("results", Value::List(results)),
            (
                "dbgprint",
                Value::List(self.dbgprint.into_iter().map(Value::Str).collect()),
            ),
            ("status", self.status),
        ])
    }
}

/// A request's named parameters, refusing any the method does not take.
struct Params(Map<String, Json>);

impl Params {
    fn new(params: Map<String, Json>, known: &[&str]) -> std::result::Result<Self, RpcError> {
        if let Some(unknown) = params.keys().find(|key| !known.contains(&key.as_str())) {
            return Err(RpcError::invalid_params(if known.is_empty() {
                format!("unknown parameter '{unknown}': the method takes none")
            } else {
                format!(
                    "unknown parameter '{unknown}': the method takes {}",
                    known.join(", ")
                )
            }));
        }
        Ok(Self(params))
    }

    fn take(&mut self, name: &str) -> Option<Json> {
        self.0.remove(name).filter(|value| !value.is_null())
    }

    fn string(&mut self, name: &str) -> std::result::Result<String, RpcError> {
        match self.take(name) {
            Some(Json::String(text)) => Ok(text),
            Some(_) => Err(RpcError::invalid_params(format!("{name} is a string"))),
            None => Err(RpcError::invalid_params(format!("{name} is required"))),
        }
    }

    fn flag(&mut self, name: &str) -> std::result::Result<bool, RpcError> {
        match self.take(name) {
            None => Ok(false),
            Some(Json::Bool(value)) => Ok(value),
            Some(_) => Err(RpcError::invalid_params(format!("{name} is a boolean"))),
        }
    }

    fn timeout_ms(&mut self) -> std::result::Result<Duration, RpcError> {
        let ms = match self.take("timeout_ms") {
            None => DEFAULT_TIMEOUT_MS,
            Some(value) => value.as_u64().ok_or_else(|| {
                RpcError::invalid_params("timeout_ms is a whole number of milliseconds")
            })?,
        };
        if ms > MAX_TIMEOUT_MS {
            return Err(RpcError::invalid_params(format!(
                "timeout_ms is at most {MAX_TIMEOUT_MS}"
            )));
        }
        Ok(Duration::from_millis(ms))
    }
}

/// `analyze`'s `show` (`{code, parameters}`): the bugcheck `-show` decodes.
fn show_param(params: &mut Params) -> std::result::Result<Option<BugcheckInfo>, RpcError> {
    let Some(show) = params.take("show") else {
        return Ok(None);
    };
    let Json::Object(show) = show else {
        return Err(RpcError::invalid_params(
            "show is an object: {code, parameters}",
        ));
    };
    let mut show = Params::new(show, &["code", "parameters"])?;
    let code = show
        .take("code")
        .and_then(|code| code.as_u64())
        .and_then(|code| u32::try_from(code).ok())
        .ok_or_else(|| RpcError::invalid_params("show.code is a 32-bit bugcheck code"))?;
    let mut parameters = [0u64; 4];
    match show.take("parameters") {
        None => {}
        Some(Json::Array(values)) if values.len() <= 4 => {
            for (slot, value) in parameters.iter_mut().zip(values) {
                *slot = value.as_u64().ok_or_else(|| {
                    RpcError::invalid_params("show.parameters are 64-bit numbers")
                })?;
            }
        }
        Some(_) => {
            return Err(RpcError::invalid_params(
                "show.parameters is a list of at most 4 numbers",
            ));
        }
    }
    Ok(Some(BugcheckInfo {
        code,
        parameters,
        driver: None,
    }))
}

fn error_response(id: &Json, error: &RpcError) -> String {
    let mut object = json!({ "code": error.code, "message": error.message });
    if let Some(data) = &error.data {
        object["data"] = data.clone();
    }
    json!({ "jsonrpc": "2.0", "id": id, "error": object }).to_string()
}

/// Write a value tree as JSON, in the shape the Python SDK's `to_dict()`
/// gives it: a record or object is an object whose keys keep their order, an
/// address or count a number (a full 64-bit one, not a double), bytes base64
/// text (as Go writes a `[]byte`), and a field that can fail to read on its
/// own `{available, value, error}` (with `source` for a metric).
fn write_json(value: &Value, out: &mut String) {
    match value {
        Value::Hex(number) | Value::Num(number) => {
            let _ = write!(out, "{number}");
        }
        Value::Int(number) => {
            let _ = write!(out, "{number}");
        }
        Value::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Value::Str(text) => write_string(text, out),
        Value::Bytes(bytes) => {
            write_string(
                &base64::engine::general_purpose::STANDARD.encode(bytes),
                out,
            );
        }
        Value::Null => out.push_str("null"),
        Value::List(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_json(item, out);
            }
            out.push(']');
        }
        Value::Object(fields) | Value::Record(RecordFields { fields, .. }) => {
            write_object(fields.iter().map(|(key, value)| (*key, Some(value))), out);
        }
        Value::Diagnostic(diagnostic) => {
            let Diagnosed {
                value,
                error,
                source,
            } = &**diagnostic;
            let available = Value::Bool(error.is_none());
            let error = error.clone().map(Value::Str);
            let source = source
                .as_ref()
                .map(|source| source.clone().map_or(Value::Null, Value::Str));
            let mut fields = vec![
                ("available", Some(&available)),
                ("value", value.as_ref()),
                ("error", error.as_ref()),
            ];
            if let Some(source) = &source {
                fields.push(("source", Some(source)));
            }
            write_object(fields.into_iter(), out);
        }
    }
}

/// An object of `fields` in order; a `None` value is `null`.
fn write_object<'a>(fields: impl Iterator<Item = (&'a str, Option<&'a Value>)>, out: &mut String) {
    out.push('{');
    for (index, (key, value)) in fields.enumerate() {
        if index > 0 {
            out.push(',');
        }
        write_string(key, out);
        out.push(':');
        match value {
            Some(value) => write_json(value, out),
            None => out.push_str("null"),
        }
    }
    out.push('}');
}

fn write_string(text: &str, out: &mut String) {
    out.push_str(&Json::from(text).to_string());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nt::target::DiagnosticValue;
    use crate::session::tests::{MockBackend, session_with_mock};

    fn server() -> Server {
        Server::new(
            session_with_mock(MockBackend::default()),
            Arc::new(AtomicBool::new(false)),
        )
    }

    fn call(server: &mut Server, request: &str) -> Json {
        let response = server
            .handle_line(request.as_bytes())
            .expect("a request is answered");
        serde_json::from_str(&response).expect("a response is JSON")
    }

    #[test]
    fn the_value_tree_writes_as_to_dict_does() {
        let value = Value::Object(vec![
            ("z", Value::Hex(u64::MAX)),
            ("a", Value::Int(-1)),
            ("text", Value::Str("\"quoted\"\n".into())),
            ("bytes", Value::Bytes(vec![0, 1, 0xff])),
            (
                "list",
                Value::List(vec![Value::Bool(true), Value::Null, Value::Num(7)]),
            ),
            (
                "read",
                ToValue::<Plain>::to_value(&DiagnosticValue::Available(5u8)),
            ),
            (
                "failed",
                ToValue::<Plain>::to_value(&DiagnosticValue::<u8>::unavailable("paged out")),
            ),
        ]);
        let mut out = String::new();
        write_json(&value, &mut out);
        assert_eq!(
            out,
            r#"{"z":18446744073709551615,"a":-1,"text":"\"quoted\"\n","bytes":"AAH/","list":[true,null,7],"read":{"available":true,"value":5,"error":null},"failed":{"available":false,"value":null,"error":"paged out"}}"#
        );
    }

    #[test]
    fn execute_returns_the_text_and_each_commands_record() {
        let mut server = server();
        let response = call(
            &mut server,
            r#"{"jsonrpc":"2.0","id":1,"method":"execute","params":{"line":"bl; .echo hi"}}"#,
        );
        assert_eq!(response["id"], 1);
        let result = &response["result"];
        assert_eq!(result["ok"], true, "{response}");
        assert!(
            result["output"].as_str().unwrap().contains("hi"),
            "{response}"
        );
        assert_eq!(result["status"]["running"], false);
        // One entry per command, under its canonical name: `bl`'s list,
        // and `null` for `.echo`, which only prints.
        let results = result["results"].as_array().unwrap();
        assert_eq!(results.len(), 2, "{results:?}");
        assert_eq!(results[0]["command"], "bl");
        assert!(results[0]["value"].is_array(), "{results:?}");
        assert_eq!(results[1]["command"], ".echo");
        assert_eq!(results[1]["value"], Json::Null);
    }

    #[test]
    fn analyze_returns_the_records_the_line_asks_for() {
        let mut server = server();
        let response = call(
            &mut server,
            r#"{"jsonrpc":"2.0","id":1,"method":"analyze","params":{"hang":true}}"#,
        );
        let result = &response["result"];
        assert!(result["hang"]["processors"].is_array(), "{response}");
        assert_eq!(result["show"], Json::Null);
        assert_eq!(result["report"], Json::Null);
        let response = call(
            &mut server,
            r#"{"jsonrpc":"2.0","id":2,"method":"analyze","params":{"show":{"code":10,"parameters":[1,2]}}}"#,
        );
        let result = &response["result"];
        assert_eq!(result["show"]["analysis"]["code"], 10, "{response}");
        assert_eq!(result["report"], Json::Null);
    }

    #[test]
    fn a_failed_command_is_not_ok_and_says_why() {
        let mut server = server();
        let response = call(
            &mut server,
            r#"{"jsonrpc":"2.0","id":"a","method":"execute","params":{"line":"nosuchcommand"}}"#,
        );
        assert_eq!(response["id"], "a");
        assert_eq!(response["result"]["ok"], false, "{response}");
        assert!(
            !response["result"]["output"].as_str().unwrap().is_empty(),
            "{response}"
        );
    }

    #[test]
    fn requests_are_checked_before_they_run() {
        let mut server = server();
        for (request, code) in [
            ("{", PARSE_ERROR),
            ("[]", INVALID_REQUEST),
            ("3", INVALID_REQUEST),
            (r#"{"id":1,"method":"status"}"#, INVALID_REQUEST),
            (
                r#"{"jsonrpc":"2.0","id":1,"method":"nope"}"#,
                METHOD_NOT_FOUND,
            ),
            (
                r#"{"jsonrpc":"2.0","id":1,"method":"execute","params":{}}"#,
                INVALID_PARAMS,
            ),
            (
                r#"{"jsonrpc":"2.0","id":1,"method":"execute","params":{"line":"r","extra":1}}"#,
                INVALID_PARAMS,
            ),
            (
                r#"{"jsonrpc":"2.0","id":1,"method":"execute","params":["r"]}"#,
                INVALID_PARAMS,
            ),
            (
                r#"{"jsonrpc":"2.0","id":1,"method":"execute","params":{"line":"r","timeout_ms":300001}}"#,
                INVALID_PARAMS,
            ),
            (
                r#"{"jsonrpc":"2.0","id":1,"method":"analyze","params":{"show":{"code":4294967296}}}"#,
                INVALID_PARAMS,
            ),
        ] {
            let response = call(&mut server, request);
            assert_eq!(response["error"]["code"], code, "{request}: {response}");
        }
    }

    #[test]
    fn notifications_are_not_answered_and_batches_answer_in_order() {
        let mut server = server();
        assert!(
            server
                .handle_line(br#"{"jsonrpc":"2.0","method":"status"}"#)
                .is_none()
        );
        assert!(server.handle_line(b"  \n").is_none());
        let response = call(
            &mut server,
            r#"[{"jsonrpc":"2.0","id":1,"method":"status"},{"jsonrpc":"2.0","method":"status"},{"jsonrpc":"2.0","id":2,"method":"nope"}]"#,
        );
        let responses = response.as_array().unwrap();
        assert_eq!(responses.len(), 2, "{response}");
        assert_eq!(responses[0]["id"], 1);
        assert_eq!(responses[0]["result"]["running"], false);
        assert_eq!(responses[1]["id"], 2);
        assert_eq!(responses[1]["error"]["code"], METHOD_NOT_FOUND);
    }

    #[test]
    fn show_names_the_bugcheck_to_decode() {
        let show = |params: Json| {
            let Json::Object(params) = params else {
                unreachable!()
            };
            show_param(&mut Params::new(params, &["show"]).unwrap())
                .map(|info| info.map(|info| (info.code, info.parameters)))
                .map_err(|error| error.message)
        };
        assert_eq!(show(json!({})).unwrap(), None);
        assert_eq!(
            show(json!({"show": {"code": 0x9f, "parameters": [3, 18446744073709551615u64]}}))
                .unwrap(),
            Some((0x9f, [3, u64::MAX, 0, 0]))
        );
        assert!(show(json!({"show": {"code": 1, "parameters": [1, 2, 3, 4, 5]}})).is_err());
        assert!(show(json!({"show": {"parameters": [1]}})).is_err());
    }

    #[test]
    fn shutdown_ends_the_batch_it_is_in() {
        let mut server = server();
        let response = call(
            &mut server,
            r#"[{"jsonrpc":"2.0","id":1,"method":"shutdown"},{"jsonrpc":"2.0","id":2,"method":"status"}]"#,
        );
        assert!(server.done);
        let responses = response.as_array().unwrap();
        assert_eq!(responses.len(), 1, "{response}");
        assert_eq!(responses[0]["result"], Json::Null);
    }

    #[test]
    fn quit_is_refused() {
        let mut server = server();
        let response = call(
            &mut server,
            r#"{"jsonrpc":"2.0","id":1,"method":"execute","params":{"line":"q"}}"#,
        );
        assert_eq!(response["result"]["ok"], false, "{response}");
        assert!(
            response["result"]["output"]
                .as_str()
                .unwrap()
                .contains("ends the interactive REPL"),
            "{response}"
        );
        assert!(!server.done);
    }
}
