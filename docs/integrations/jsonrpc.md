---
orphan: true
---

# JSON-RPC integration

`ntoseye jsonrpc` serves the debugger over [JSON-RPC 2.0](https://www.jsonrpc.org/specification) on stdin and stdout, for a program that wants each command's result as JSON instead of text. You run REPL lines as you type them at the prompt. With each line's text, the server returns the record that every command on it rendered: the value that the [Python SDK](../scripting/sdk.md) method of the same command returns, in the shape that its `to_dict()` gives.

## Quickstart

You give the target on the command line, as for [`ntoseye gdbserver`](gdbserver.md):

```bash
ntoseye --dump crash.dmp jsonrpc
ntoseye --connect /tmp/ntoseye-kd.sock jsonrpc
ntoseye --backend kdnet --kdnet-key 1.2.3.4 jsonrpc
```

Write one request on each line of stdin. The server answers each request with one line on stdout, in order, before it reads the next request. stdout carries only responses. The server writes its own messages, such as symbol downloads, to stderr.

```bash
printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"analyze","params":{"verbose":true}}' \
  '{"jsonrpc":"2.0","id":2,"method":"execute","params":{"line":"lm; k"}}' \
  '{"jsonrpc":"2.0","id":3,"method":"shutdown"}' \
  | ntoseye --dump app.exe.4242.dmp jsonrpc
```

The server also takes a batch (a JSON array of requests on one line) and notifications (requests without an `id`, which get no response).

## Methods

### execute

Runs one REPL line, with `;` between commands, as if you typed it at the prompt.

| Parameter | Type | Description |
| --- | --- | --- |
| `line` | string | The line to run. An empty line waits for the next stop. |
| `timeout_ms` | number | How long a resuming command (`g`, `p`, `t`, ...) waits for the next stop. The default is 10000 and the maximum is 300000. |

The result:

```json
{
  "ok": true,
  "output": "Start             End               Module  ...\n",
  "results": [
    {"command": "lm", "value": [{"info": {"name": "app.exe", "base": 140694807117824, "...": "..."}}]},
    {"command": "kn", "value": {"...": "..."}}
  ],
  "dbgprint": [],
  "status": {"running": false, "current_thread": "1092.1234", "rip": 140694807122484, "symbol": "app+0x1234", "...": "..."}
}
```

- `ok` is false when a command on the line reported an error or was refused. `output` then says why. The line stops at that command, as it does at the prompt.
- `output` is the text that the prompt shows, without colors.
- `results` has one entry for each command that returned a result, in the order that they ran. `command` is the command's canonical name, the first name that `help` lists (`!analyze` for `analyze`, and `kn` for `k`). `value` is the command's record, or `null` for a command that only prints, such as `.echo`, or whose result has no record. `!analyze` is one of these: use the `analyze` method for its records. A command that failed adds no entry. Neither does a command that moves the target (`g`, `p`, `t`), because `status` reports the stop, or a command that runs other commands (`.foreach`), because each of those commands adds its own entry.
- `dbgprint` holds the guest's `DbgPrint` lines since the previous `execute`.
- `status` is the run state, the SDK's `RunStatus` record: whether the target runs, the selected thread, and where it stopped.

### analyze

Returns the records that `!analyze` shows, without the text. The server reads them as the SDK's `dbg.inspect.triage()`, `dbg.inspect.hang()`, and `dbg.inspect.decode_bugcheck()` do.

| Parameter | Type | Description |
| --- | --- | --- |
| `verbose` | boolean | `-v`. With `show`, also returns `report`, as `!analyze -show ... -v` shows the report. Otherwise it changes nothing, because the record is always complete. |
| `hang` | boolean | `-hang`: triage the waits on each processor. The target must be a kernel. |
| `show` | object | `-show`: `{"code": <bugcheck code>, "parameters": [p1, p2, p3, p4]}`, where `parameters` is optional. The target must be a kernel. |

The result is `{show, report, hang}`:

- `report` is the crash triage report (the SDK's `dbg.inspect.triage()`), or `null` with only `show` or `hang`.
- `hang` is the hang analysis (`dbg.inspect.hang()`), or `null`.
- `show` is the decoded bugcheck (`dbg.inspect.decode_bugcheck()`), or `null`.

```json
{
  "show": null,
  "report": {
    "status": {"...": "..."},
    "bugcheck": null,
    "exception": {"code": 3221225477, "flags": 0, "address": 140694807122484, "...": "..."},
    "modules": ["..."],
    "failure_signature": {
      "code_kind": "exception", "code": 3221225477, "module": "app", "symbol": null,
      "source": "exception_address",
      "components": ["exception:c0000005", "module:app"],
      "bucket": "exception:c0000005|module:app"
    },
    "culprit": {
      "subject": {"kind": "module", "module": "app.exe"},
      "confidence": "medium",
      "evidence": [{"kind": "exception_address", "detail": "exception address resolves to app.exe", "address": 140694807122484}]
    },
    "user": {"...": "..."},
    "warnings": [],
    "backtrace": ["..."]
  },
  "hang": null
}
```

When `hang` or `show` is given and the target is not a kernel (a user-mode minidump or process), the response is an error with code `-32000`.

### status

Returns the run state, the `RunStatus` record that `status` in `execute`'s result holds. This method takes no parameters.

### shutdown

Releases the target as `q` does at the prompt: the server removes its breakpoints, resumes a live target, and exits. Closing stdin and a termination signal (Ctrl+C, `SIGTERM`, `SIGHUP`) have the same effect. `q` itself is refused over JSON-RPC. The refusal's text names MCP's `close` tool, because the REPL treats a JSON-RPC client as an MCP client. The method returns `null` and takes no parameters.

## Records

A record is a JSON object whose keys are in the order that the SDK class lists its properties. The keys are the ones that the SDK and the [command reference](../reference/commands/index.md) use. Other values are represented as follows:

- An address, a count, or a code is a JSON number. It can need all 64 bits (`0xfffff80312345678` is `18446735289862870648`), which is more than a double holds exactly. Parse these numbers as 64-bit integers, as Go, Python, and Rust do by default. Do not read them as JavaScript `number`s.
- Bytes are base64 text, as Go encodes a `[]byte`.
- A value that can fail to read on its own is `{"available": ..., "value": ..., "error": ...}`. A metric adds `source`, which says where the value came from.
- An enum is its text, for example `"medium"`. A tagged enum is an object whose `kind` names the variant, followed by the variant's fields.

## Run control

Run control works as in the [MCP server](mcp.md#run-control). A resuming command waits up to `timeout_ms` for the next stop. If no stop arrives, the server returns with `status.running` true and the target still running. Between requests, the server takes in the stops that the target reaches. A halted-only command that you send while the target runs waits for the stop that a breakpoint causes. Without a breakpoint, the server refuses the command at once, so send `break` first. After a stop that the client has not seen yet, the server shows the stop and refuses the resume. Send the resume again to continue.

## Errors

| Code | Meaning |
| --- | --- |
| `-32700` | The line is not valid JSON. |
| `-32600` | The request is not a JSON-RPC 2.0 request object, or the batch is empty. |
| `-32601` | There is no method with that name. |
| `-32602` | A parameter is missing, has the wrong type, or is not one that the method takes. `params` must be an object. |
| `-32603` | The request failed inside the server. The server keeps running. |
| `-32000` | `analyze`: `hang` or `show` needs a kernel target. |

A command that fails in `execute` is not a JSON-RPC error. Its result has `ok` set to false.
