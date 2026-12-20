# superset-module-sdk (Rust)

Write a module for a Newboot Superset in Rust. The SDK reads the `module.json` a Superset mounts
into every module and gives you its four operations without re-implementing the wire contract:

- **fetch the module twin**: the fields saved in the console and the module's variables;
- **read a secret** by name;
- **send telemetry** on the module's own topic;
- **receive telemetry** from the modules your Superset links to this one;
- **receive image frames** from the modules that forward their frames to this one;
- **send image frames** to the modules your Superset forwards this one's frames to;
- **publish files** for the cluster's Azure Blob sinks, and learn whether the broker took each one;

It answers the Superset's **`reload`** command for you (the module twin changed: fetch it again), and
your module's **own commands** (`getStatus`, custom commands) with a handler.
It also counts the module's data flow for the Newboot console: serve `metrics()` on `/metrics`
(see [`metrics()`](#metrics---string-and-flow)).

The same API exists for TypeScript and Python:
[superset-module-sdk-ts](https://github.com/Newboot-io/superset-module-sdk-ts) and
[superset-module-sdk-py](https://github.com/Newboot-io/superset-module-sdk-py). This repository is
[superset-module-sdk-rs](https://github.com/Newboot-io/superset-module-sdk-rs).

## Requirements

- Rust 1.85 or later, edition 2021.
- A [Tokio](https://tokio.rs) multi-thread runtime (the MQTT connection and reloads run on it).
- A Superset that deploys the module with `mqtt.mode` `mutual-tls` (see [Compatibility](#compatibility)).

TLS uses [rustls](https://github.com/rustls/rustls) with the `ring` provider; no OpenSSL. MQTT 5 is
[rumqttc](https://github.com/bytebeamio/rumqtt), HTTPS is [reqwest](https://github.com/seanmonstar/reqwest).

## Install

From GitHub for now (crates.io later), at the release tag:

```toml
[dependencies]
superset-module-sdk = { git = "https://github.com/Newboot-io/superset-module-sdk-rs", tag = "v0.4.0" }
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal", "time"] }
```

## Quick start

```rust,no_run
use std::sync::{Arc, Mutex};
use std::time::Duration;
use superset_module_sdk::{ModuleClient, Telemetry};

/// Read your machine or sensor here.
fn read_sensor(_variable_id: &str) -> f64 {
    21.5
}

#[tokio::main]
async fn main() -> superset_module_sdk::Result<()> {
    let client = ModuleClient::from_env()?; // MODULE_CONFIG or /etc/newboot/module.json
    client.check_secrets()?; // stop at start when a declared secret is missing
    let twin = Arc::new(Mutex::new(client.get_twin(None).await?));

    client.on_telemetry(|input| eprintln!("input from {}", input.variable_id));
    // A `reload` from the Superset fetches the twin again and calls this before answering.
    let changed = twin.clone();
    client.on_twin_change(move |new| *changed.lock().unwrap() = new.clone());
    client.connect().await?;

    // Send every 5 s once connected: send_telemetry returns Ok(false) and queues nothing
    // while the client is not connected (before the first connection, while reconnecting).
    let mut every = tokio::time::interval(Duration::from_secs(5));
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = every.tick() => {
                if !client.is_connected() {
                    continue;
                }
                let twin = twin.lock().unwrap();
                for variable_id in twin.variable_ids() {
                    // No name given: the SDK uses the variable's name from the twin.
                    let reading = Telemetry::new(variable_id, read_sensor(variable_id));
                    client.send_telemetry(reading)?;
                }
            }
        }
    }
    client.close().await;
    Ok(())
}
```

[`examples/minimal`](examples/minimal) is a complete module: it sends one reading per variable every
5 s, logs linked inputs by name only, follows reloads, and serves `/healthz`, `/readyz` and
`/metrics` on port 8080. Build its image from the repository root:

```sh
docker build -f examples/minimal/Dockerfile -t minimal-module .
```

## Samples

[`samples/alarm-monitor`](samples/alarm-monitor) is a sample module with real logic: it raises an
alarm when the smoothed temperature from a linked module leaves the band its twin sets. It is the
last stage of a three-module pipeline built with the three SDKs: `sensor-sim` (TypeScript), then
`smoother` (Python), then `alarm-monitor` (Rust). Its README describes the settings, variables,
secret and how to run it.

## API

Everything is re-exported from the crate root. Errors are one enum, `Error`, with the same set as
the TypeScript and Python SDKs: `Config` (with `UnsupportedMode` for an unsupported `mqtt.mode`),
`Secret`, `Twin` and `Telemetry`, plus `File` for a file `send_file` refuses, `Frame` for a frame
`send_frame` refuses and `Closed` for `connect()` after `close()`. `Error` is the
base type (the other SDKs' `SdkError`). Messages never quote a secret's value or a file's or frame's
contents.

### `ModuleClient::from_env() -> Result<ModuleClient>`

Reads the file named by `MODULE_CONFIG` (default `/etc/newboot/module.json`) and validates it.
`ModuleClient::new(ModuleConfig)` takes a config you parsed yourself (`ModuleConfig::from_path`,
`ModuleConfig::from_slice`).

Errors: `Error::UnsupportedMode` when `mqtt.mode` is not the string `mutual-tls` (missing or not a
string included). The mode is checked first,
on the raw JSON, so a config rendered for another mode (other fields, no `identity`) reports the
mode, not a missing field. `Error::Config` for anything else that is not what a Superset renders:

- the file is unreadable, not JSON, or a field is missing;
- `brokerUrl`, matched on the raw string (no trimming or normalisation), is not exactly
  `tcps://host[:port]` or `mqtts://host[:port]`: host `[A-Za-z0-9.-]+`
  or a bracketed IPv6 literal such as `[::1]`; port 1 to 5 digits, 1-65535, 8883 when absent
  (`host:` with no port is refused); no user info, path, query or fragment;
- `mqtt.ca`, `mqtt.identity`, `twin.ca`, `twin.identity` or a `secretFiles` entry is an empty path;
- a `target` id is empty, over 200 bytes, or holds `/`, `+`, `#` or a control character;
- a `configuration.inputs` topic is empty or holds `+`, `#` or a control character;
- a `configuration.frameInputs` topic is not `output/frames/<tenantConfigId>/<nodeId>/<moduleId>`
  for this module's tenant configuration with valid ids, or is the module's own frame topic
  (a topic given twice is kept once);
- a `configuration.secretFiles` entry does not end in `.json`;
- the twin endpoint is not `https://`. `"twin": null` means no twin, like an absent `twin`.

`config()` and `target()` give the parsed config and the module's identity (cluster, module, node and
tenant configuration ids). `config().configuration.other` holds your module's own configuration fields.

### `get_twin(correlation_id: Option<&str>).await -> Result<ModuleTwin>`

`GET` on `twin.endpoint` over HTTPS, with the `twin.identity` client certificate (one PEM file:
certificate, chain, key) and only the `twin.ca` bundle trusted. Both files are read again on every
call, so rotated certificates are picked up. A correlation id made of letters, digits and `-` is
sent in the `x-newboot-correlation-id` header (others are not sent). The endpoint is requested with
its path (`;params` included) and query string as given. One 12 s deadline covers the
whole request; redirects are not followed; answers above 2 MiB are refused. The answer must hold
exactly one module, this one. The SDK keeps the last twin fetched (here or by a reload) to name
the readings you send.

Returns this module's twin exactly as received, a `ModuleTwin` wrapping a
`serde_json::Map<String, Value>`: `get(key)` reads one field, `variables()` the optional variables
object (by variable id); `variable_ids()`, `variable_name(id)` (its `name`, or the id),
`as_map()` and `into_map()` help further.

Errors: `Error::Twin(TwinError::NotConfigured)` when the module was deployed without a module twin;
`Error::Twin(TwinError::Failed(..))` when a certificate file cannot be read or is corrupt, or on
TLS, timeout (the message carries the cause chain, without the URL), a status other than 200, a body too large or cut short, an answer that is not JSON
(a non-finite number anywhere included), or one that is not this module's.

### `get_secret(name) -> Result<String>`, `secret_names()` and `check_secrets()`

`get_secret` finds `<name>.json` among `configuration.secretFiles`, reads it (again on every call:
a new value replaces the file while the module runs) and parses it as a JSON string.
`secret_names()` lists the declared secrets. `check_secrets()` reads every declared secret once;
call it at start so a module without its secrets stops early.

Errors: `Error::Secret { name, reason }` with `SecretError::NotDeclared`, `Unreadable` or
`NotAString`, naming the first secret that fails. The message names the secret only, never its
value nor the parser's message (which could quote the file).

Each secret your module reads is declared in its description in your Superset catalog: its name
(lowercase letters, digits and hyphens: the `<name>` of its file), a short label and what it is
for. Whoever manages the cluster sets each value on the module's **Secrets** tab in the Newboot
console, which shows that label and purpose. A deploy is refused until every secret the module
uses has a value; a new value replaces the file within about five minutes while the module runs.
Values are write-only: neither the console nor the API reads one back.

### `connect().await -> Result<()>`

Starts the MQTT 5 connection over TLS to `brokerUrl` with `mqtt.identity` and `mqtt.ca`, on the
current Tokio runtime, and returns at once: it does not wait for the connection. Client id:
`<moduleId>-<host name>`, the host name being `HOSTNAME`, or the kernel's host name
(`/proc/sys/kernel/hostname`) when `HOSTNAME` is unset or empty. On every connection it subscribes,
at QoS 1 without retained messages, to `configuration.inputs` and to the module's command topic; a
refused subscription logs `mqtt: subscription refused` and leaves the client not ready. It never
fails because of the certificate files: when they are missing or unreadable, or the connection
drops (a protocol error the MQTT library answers with a DISCONNECT included), it logs
`mqtt: <reason>` to stderr, drops that connection, waits 5 s, reads the files again and opens a new
connection, subscribing again; only `close()` stops it. Readiness is
`is_connected()`.

A second `connect()` while started is a no-op and returns `Ok(())`. A `connect()` racing a
`close()` either starts first and is stopped by it, or fails with `Error::Closed`.

Errors: `Error::Closed` when called after `close()`: create a new client instead.

### `is_connected() -> bool`

True once connected **and** every subscription is granted; false before `connect()`, while
reconnecting and after `close()`. This is what a module's `/readyz` should answer. Health endpoints
are the module's job: the example serves `/healthz`, `/readyz` and `/metrics` on port 8080.

### `send_telemetry(Telemetry) -> Result<bool>`

Publishes `{"name"?, "timestamp", "value", "variableId"}` on
`output/telemetry/<tenantConfigId>/<nodeId>/<moduleId>/v`, QoS 0, not retained.
`Telemetry::new(variable_id, value)`, plus `.with_name(..)` and `.with_timestamp(ms)` (default: now).
Without a name, the reading takes its variable's `name` from the last fetched twin, or has none.
`variableId` should be a key of `variables` in the module twin.

Returns `Ok(true)` when the reading was handed to the connected client, `Ok(false)` when the client
is not connected (before `connect()`, while reconnecting, after `close()`) or its local request
queue is full: nothing is queued while disconnected, so send again on your next round. Either
counts one `enqueue` (see [`metrics()`](#metrics---string-and-flow)), a success for `Ok(true)`
only; a reading refused with `Error::Telemetry` never reaches the MQTT client and is not counted.

Errors: `Error::Telemetry` naming the field:

- `variableId` empty, over 200 bytes, or holding `/`, `+`, `#` or a control character;
- `value` not a boolean, a number finite as a double, a string, or an array of those (no object,
  no nested array);
- `timestamp` above 2^53-1 ms.

### `on_telemetry(handler)`

Adds `handler: Fn(&InputTelemetry)`; several handlers may be added and run in the order they were
added. Each valid message from a linked module carries `topic`, `variable_id`, `value`, and the
sender's `name` and `timestamp` when present. Received messages follow the same payload rules as
sent ones; dropped: retained messages, messages over 8 KiB, non-JSON (including `NaN` and numbers
too large for a double), a missing or invalid `variableId`, a nested `value` (an object, an array of
arrays), a `name` that is not a string, a `timestamp` that is not an integer from 0 to 2^53-1 (an
integral number such as `1.7e12` counts). Handlers run on the connection's task: keep them short.

### `on_frame(handler)`

Adds `handler: Fn(&Frame)`; several handlers run in the order they were added. The SDK subscribes
to each `configuration.frameInputs` topic at QoS 0: a frame missed under load is never resent.
Each valid frame carries `topic`, `module_id` (the sending module), `data` (`bytes::Bytes`, cheap
to clone), and its `content_type`, `frame_id` and `timestamp` (ms) when the sender gave them.
Dropped: retained frames, empty frames, frames over 2 MiB, a content type that is not a plain
`type/subtype`, a `frameId` that is not a valid id, a `timestamp` that is not 1 to 16 digits worth
at most 2^53-1, and either one given twice. Every frame counts one `receive` and one `process`
(a failure when it is dropped or a handler panics). Handlers run on the connection's task: hand
inference or encoding to another task.

### `send_frame(OutputFrame) -> Result<bool>`

Publishes one image frame on `output/frames/<tenantConfigId>/<nodeId>/<moduleId>`, QoS 0, not
retained, for the modules your Superset forwards this module's frames to (their
`configuration.frameInputs`); frames never leave the cluster.
`OutputFrame::new(data, content_type)`, plus `.with_frame_id(id)` and `.with_timestamp(ms)`. The
content type travels as the MQTT v5 content type; `frameId` (when set) and `timestamp` (the capture
time in epoch ms, now when unset) as user properties, which is what `on_frame` reads.

Returns `Ok(true)` when the frame was handed to the connected client. Returns `Ok(false)`, and the
frame is dropped, when the client is not connected (nothing is queued while disconnected), when
`MAX_FRAMES_IN_FLIGHT` (2) frames are not yet written to the connection (a stalled connection
never piles frames up in memory), or when the local request queue is full: send the next one.
Either counts one `enqueue`, a success for `Ok(true)` only.

Errors, before anything is sent and without an `enqueue`: `Error::Frame` naming the rule:

- empty data;
- a content type that is not a plain `type/subtype`;
- a `frameId` that is not a valid id;
- a `timestamp` above 2^53-1 ms;
- a packet (topic, properties and data) larger than 2 MiB, or than the broker announced.

### `send_file(OutputFile) -> Result<Option<FileReceipt>>`

Publishes one file on `output/files/<tenantConfigId>/<nodeId>/<moduleId>/<path>`, QoS 1, not
retained. On a Superset, the broker uploads it as one object to the cluster's Azure Blob sinks,
with its user properties as `mqtt_<name>` metadata; files never leave the cluster over MQTT.
`OutputFile::new(path, data, content_type)`, plus `.with_property(name, value)`.

Returns `Ok(Some(receipt))` when the file was handed to the connected client. The receipt is a
future that resolves to a `FileOutcome`:

- `Accepted`: the broker answered PUBACK success (or "no matching subscribers"). Not a proof that
  the object is stored yet;
- `Refused(FileRefusal)`: `NotAuthorized` (on a Superset, the cluster has no Blob sink or route
  for this module's files), `QuotaExceeded`, `TopicNameInvalid`, `PayloadFormatInvalid` or
  `Other`;
- `Unacknowledged`: no answer within 30 s, or the connection dropped or the client closed first.
  The broker may or may not have taken the file: the SDK never resends it.

Dropping the receipt does not cancel the file. Returns `Ok(None)` when the client is not connected
(nothing is queued while disconnected), when `MAX_FILES_IN_FLIGHT` (4) files still wait for the
broker's answer, or when the local request queue is full: send again later. Either counts one
`enqueue`, a success for `Ok(Some(_))` only.

Errors, before anything is sent and without an `enqueue`: `Error::File` naming the rule:

- empty data;
- `path` not 1 to 16 `/`-separated levels, 512 bytes at most, each a valid id other than `.` and
  `..`;
- a content type that is not a plain `type/subtype` (the broker takes the object's extension from
  it);
- more than 16 properties, a name that is not 1 to 64 ASCII letters, digits or `_` starting with a
  letter, a value that is not 1 to 1024 printable ASCII characters without leading or trailing
  space, or a name given twice (case-insensitive), as Blob metadata requires;
- a packet larger than 2 MiB, or than the maximum packet size the broker announced.

### `on_twin_change(handler)` and the `reload` command

Adds `handler: Fn(&ModuleTwin)`; several handlers run in the order they were added. When the
Superset sends this module `reload` (the module twin changed), the SDK fetches the twin again with
the command's correlation id, calls every handler with it, then answers
`{"result": {"reloaded": true}}`. If the fetch fails, or a handler panics (the handlers after it
are skipped), it answers `{"error": "reload_failed"}` and logs `reload: <reason>`; a payload that
is not an object answers `{"error": "invalid_payload"}`. Reloads run one at a time. The answer goes
to the command's reply topic and holds exactly `correlationId`, `target` and the result or error.
Answers are sent only while connected and subscribed, never queued for later.

A command is answered only when it is addressed to this module (topic, reply topic and target all
match), at most 8 KiB, not retained, issued at most 1 s in the future, valid at most 30 s and not
expired; no answer is sent once it expired.

### `on_command(name, handler) -> Result<()>`

Answers the module's own command `name` with
`handler: Fn(&Command) -> Result<serde_json::Value, CommandError>`, called on a blocking thread with the
`Command`: `payload` (any JSON value, `Null` when absent), `correlation_id` and `expires_at_unix_ms` (no
reply is sent after it, so a slow handler can give up). The Superset relays only the commands the
module's model declares (a DTDL `Command` with its delivery), so declare `name` there too. The command is
accepted, and answered, under the same rules as `reload`:

| The handler | The reply |
| --- | --- |
| returns a JSON value | `{"result": <value>}`, `{}` for `Null` |
| returns `CommandError::new("<code>")`, a code of 1 to 64 ASCII letters, digits, `_` or `-` | `{"error": "<code>"}` |
| returns a `CommandError` with any other text, a result nested more than 64 deep, or panics | `{"error": "command_failed"}` |
| returns a result whose reply is over 8 KiB | `{"error": "result_too_large"}` |

The Superset logs an error code: make codes fixed identifiers (`camera_offline`), never values. A
handler may run more than once for one request (a retry, two pods during a rolling update), so keep
handlers that change something idempotent. At most `MAX_COMMANDS_IN_FLIGHT` (4) handlers run at once: a
command arriving meanwhile is answered `{"error": "busy"}` at once. A slow handler holds its slot even
after the command expired, so keep handlers short. A command without a handler gets no answer.

```rust
use serde_json::json;
use superset_module_sdk::{CommandError, ModuleClient};

fn answer_status(client: &ModuleClient) -> superset_module_sdk::Result<()> {
    let asked = client.clone();
    client.on_command("getStatus", move |_command| {
        if !asked.is_connected() {
            return Err(CommandError::new("not_started"));
        }
        Ok(json!({"state": "running"}))
    })
}
```

Errors: `Error::Command` for `reload`, an invalid name, or a name that already has a handler.

### Handlers that panic

A panicking handler never stops the client: a telemetry handler's panic is logged as
`telemetry handler panicked` (`frame handler panicked` for a frame handler) and the next handler
runs; a twin-change handler's panic answers the
reload `reload_failed`, a command handler's `command_failed`. The SDK logs that a handler panicked, never the panic message, which may
quote values. Rust's default panic hook, however, prints the panic message to stderr: if your
handlers can panic with values in the message, install a quiet hook at start, for example

```rust,no_run
std::panic::set_hook(Box::new(|info| {
    let at = info.location().map(|l| format!(" at {}:{}", l.file(), l.line()));
    eprintln!("panicked{}", at.unwrap_or_default());
}));
```

### `metrics() -> String` and `flow()`

The Newboot console's data-flow view shows whether a deployed module is flowing, idle or failing
from the common module flow metrics; without them the module shows "Activity unknown". `metrics()`
renders them in the Prometheus text format: serve it on `GET /metrics` on port 8080 (the container
port named `http`) with the content type `METRICS_CONTENT_TYPE`
(`text/plain; version=0.0.4; charset=utf-8`), as the example does:

```rust,no_run
use superset_module_sdk::{ModuleClient, METRICS_CONTENT_TYPE};

/// The `/metrics` answer; with axum: `.route("/metrics", get(move || async move { … }))`.
fn metrics(client: &ModuleClient) -> ([(&'static str, &'static str); 1], String) {
    ([("content-type", METRICS_CONTENT_TYPE)], client.metrics())
}
```

There are always 17 series: `newboot_flow_mqtt_connected` (`1` connected and subscribed, `0`
disconnected or reconnecting, `-1` until first observed), and per operation
`newboot_flow_operations_total{operation,outcome}` (outcome `success` or `error`),
`newboot_flow_last_success_timestamp_seconds{operation}` and
`newboot_flow_last_error_timestamp_seconds{operation}` (Unix seconds, `0` before the first). No
other label is ever added. The client records:

| Operation | Counted once per                                                               |
|-----------|--------------------------------------------------------------------------------|
| `receive` | message or frame from a linked module (not a stored one, never a command)      |
| `process` | such message: a success when valid and no handler panicked, else an error      |
| `enqueue` | `send_telemetry` or `send_frame` returning `Ok` (`Ok(true)` a success, `Ok(false)` an error), `send_file` returning `Ok` (`Some` a success) |
| `acquire` | never by the SDK: record it on `flow()` when the module reads its machine      |

An `enqueue` success means the local MQTT client took the reading, not that the broker or the
cloud received it: the contract counts local queue acceptance. `Ok(false)` is an error both when
the client is not connected and when its local request queue (64 requests) is full. Under
backpressure, a stalled connection therefore shows enqueue errors, and the console "Flow errors",
before the drop itself is detected.

The platform's collector scrapes `/metrics` on the container named `module`, port `http` (8080),
every 15 s; the console reads rates over 2 minutes, which handle restarts.

`flow()` gives the client's `Flow`, shared by every clone; record your own reads there, once per
read, after it succeeded or failed:

```rust,no_run
use superset_module_sdk::{FlowOperation, ModuleClient};

/// Reads the machine once (here a file stands in for it) and records the read.
fn read_machine(client: &ModuleClient) -> std::io::Result<String> {
    let reading = std::fs::read_to_string("/dev/my-sensor");
    client.flow().record(FlowOperation::Acquire, reading.is_ok());
    reading
}
```

Counters live in the process and restart from zero when the module restarts.

### `close().await`

Disconnects and stops the connection's task. It returns within about 4 s even if a handler blocks
the task; such a handler finishes in the background. `is_connected()` is false afterwards;
`connect()` then fails with `Error::Closed` (create a new client).

## Security notes

- Certificates and keys are read from the files the Superset mounts, again before every connection
  and every twin fetch: rotated certificates are used without a restart.
- Only the CA bundles named in `module.json` are trusted; the system roots are not.
- Secrets are read on demand and never logged. Error messages name the secret, never its value.
- What a module may publish and read is decided by the broker's per-module access rules, which come
  from the Superset; the SDK only uses the module's own topics and its configured inputs.
- A file's data is never logged nor shown by `Debug`; its path and properties are, so keep secrets
  out of them.
- Run the module as the example's Dockerfile does: non-root user `10001`, read-only root file system.

## Compatibility

| SDK          | `mqtt.mode`  | MQTT | Rust  |
|--------------|--------------|------|-------|
| 0.1.x to 0.4.x | `mutual-tls` | 5  | 1.85+ |

Any other `mqtt.mode` is refused by `from_env()` with `Error::UnsupportedMode`.

**Maximum packet size.** The client announces a maximum packet size of 2 MiB + 1 KiB (2098176
bytes) to the broker on CONNECT, so a Superset broker never sends it more. In this SDK the MQTT
library also checks each incoming packet's size from its header and refuses a bigger one before
reading it. The TypeScript and Python MQTT libraries enforce the limit only after a packet is read,
so those SDKs rely on the broker (trusted, reached over mutual TLS) honouring it.

## Testing

Unit and integration tests for the SDK, the example and the sample (no network: an in-process HTTPS server with a throwaway CA stands in
for the module twin endpoint):

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
cargo audit                                                   # honours .cargo/audit.toml
cargo llvm-cov --package superset-module-sdk --summary-only   # coverage, needs cargo-llvm-cov
```

End-to-end, Docker only: builds the example module, runs it the way a Superset does (uid 10001,
read-only root, no capabilities) against a Mosquitto broker with default-deny access rules and a
module twin server, on an internal Docker network with a throwaway CA, then checks telemetry,
linked inputs, health probes, flow metrics, reloads (including failing and slow twin answers), a
module command's answer and silence for every command the SDK must not answer. It then runs the alarm-monitor sample the same way and checks
its alarms. Everything it creates is labelled and removed on exit.

```sh
e2e/run.sh
```

## Contributing

Issues and pull requests are welcome. Keep changes small, add tests with them, and make sure
`cargo test --workspace`, `cargo clippy --workspace --all-targets -- -D warnings`,
`cargo fmt --all --check`, `cargo audit` and
`e2e/run.sh` pass. The minimum supported Rust version (1.85) is checked in CI.
The API stays aligned with the TypeScript and Python SDKs: propose contract changes for all three.

## License

Apache-2.0: see [LICENSE](LICENSE).
