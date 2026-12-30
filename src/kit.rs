// SPDX-License-Identifier: MIT
//! KitWM IPC client used by the Bwliss workspace bar.

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::Value;

/// Maximum response size this client accepts, excluding the line terminator.
const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
const MAX_WORKSPACE_ID: u32 = 31;
/// Maximum request line accepted from this client.
const MAX_REQUEST_BYTES: usize = 1024;
/// Size of the stack buffer used for each socket read.
const READ_CHUNK_BYTES: usize = 8192;
/// Timeout for one-shot request writes and absolute read deadline.
const IO_TIMEOUT: Duration = Duration::from_secs(5);
/// Absolute read deadline for one [`WorkspaceWatch::next_snapshot`] call.
const WATCH_POLL_TIMEOUT: Duration = Duration::from_millis(500);

/// A Kit instance socket path plus protocol helpers.
///
/// A `Kit` is pinned to one absolute socket path. Reconnecting a watch works
/// on that same path while the same compositor instance is still listening;
/// if Kit restarts its `kit-<pid>.sock` path changes, so callers must obtain
/// the new `KIT_INSTANCE_SIGNATURE` and construct a new `Kit`. Runtime sockets
/// are never scanned.
///
/// Transport timing: `UnixStream::connect` itself has no explicit timeout
/// (std offers none for Unix sockets). Request writes are bounded by a 5 s
/// socket write timeout. After a request is written, reads use one absolute
/// deadline per call (5 s for one-shot calls, 500 ms per `next_snapshot`
/// call); bytes trickling in do not extend the deadline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Kit {
    path: PathBuf,
}

/// Compositor blur parameters reported by Kit's `get blur` IPC.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct KitBlurSettings {
    /// Whether backdrop blur is enabled globally.
    pub enabled: bool,
    /// Dual Kawase down/up pass count (`1..=8`).
    pub passes: u8,
    /// Dual Kawase sample radius offset.
    pub radius: f32,
    /// Whether windows blur only wallpaper.
    pub xray: bool,
    /// Whether Dual Kawase downsamples between passes.
    pub downsample: bool,
    /// Whether layer surfaces blur their backdrop.
    pub layers: bool,
    /// Whether layer surfaces blur only wallpaper.
    pub layer_xray: bool,
    /// Film grain intensity (`0..=1`).
    pub noise: f32,
    /// Monochrome grain when true, RGB grain when false.
    pub noise_mono: bool,
}

impl Default for KitBlurSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            passes: 3,
            radius: 1.0,
            xray: false,
            downsample: true,
            layers: true,
            layer_xray: false,
            noise: 0.0,
            noise_mono: true,
        }
    }
}

/// One client/window exposed by Kit's `all-clients` response.
///
/// Optional fields are defaulted when Kit omits them (or sends `null`) so the
/// dock keeps working across minor Kit variations. `app_id` normalizes Kit's
/// both spellings: `app_id` is preferred, with `appid` as the fallback.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KitClient {
    /// Kit's stable window/client id.
    pub id: u64,
    /// Normalized application id (`app_id`/`appid`), if available.
    pub app_id: Option<String>,
    /// Window title, if non-empty.
    pub title: Option<String>,
    /// Process id of the client, if Kit reported one.
    pub pid: Option<u32>,
    /// Whether Kit considers the window minimized.
    pub minimized: bool,
    /// Whether Kit considers the window focused.
    pub focused: bool,
    /// Whether the window is floating.
    pub floating: bool,
    /// Whether the window is fullscreen.
    pub fullscreen: bool,
    /// Monitor name reported by Kit, if any.
    pub monitor: Option<String>,
    /// Workspace tag indices assigned to this client.
    pub tags: Vec<u32>,
    /// Window x position in logical coordinates (defaults to 0).
    pub x: i32,
    /// Window y position in logical coordinates (defaults to 0).
    pub y: i32,
    /// Window width in logical pixels (defaults to 0).
    pub width: u32,
    /// Window height in logical pixels (defaults to 0).
    pub height: u32,
    /// Compositor stacking index (`0` = bottommost), when reported by Kit.
    pub z_order: Option<u32>,
}

/// One workspace tag exposed by Kit's `all-tags` response.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Workspace {
    /// 1-based tag index from Kit.
    pub id: u32,
    /// Whether this tag is in the monitor's active tag set.
    pub focused: bool,
    /// Whether at least one client is assigned to this tag.
    pub occupied: bool,
}

/// Workspace tags for one output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MonitorWorkspaces {
    /// Output name (for example `eDP-1`).
    pub monitor: String,
    /// Tags in server order.
    pub workspaces: Vec<Workspace>,
}

/// One dock-icon rect in global compositor logical coordinates, as
/// reported to KitWM with `genie targets`. KitWM matches it to a window by
/// case-insensitive `app_id`; the rect is the icon's visible screen rect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenieTarget {
    /// Application id the icon belongs to (KitWM's `appid` spelling).
    pub app_id: String,
    /// Global logical x of the icon's top-left corner.
    pub x: i32,
    /// Global logical y of the icon's top-left corner.
    pub y: i32,
    /// Icon width in logical pixels; must be greater than 0 to be sent.
    pub width: u32,
    /// Icon height in logical pixels; must be greater than 0 to be sent.
    pub height: u32,
}

/// One `watch genie` completion event: a genie flight has landed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenieDone {
    /// Kit's stable client id the flight belonged to.
    pub id: u64,
    /// Application id of the window, as KitWM reported it (may be empty).
    pub app_id: String,
    /// Whether the flight was a restore (`true`) or a minimize (`false`).
    pub restore: bool,
}

/// Streaming `watch all-tags` connection.
///
/// Call [`WorkspaceWatch::next_snapshot`] from a worker thread, never on the
/// UI thread. A read timeout is normal and returns `Ok(None)`; call the method
/// again to keep waiting. A dropped connection or protocol error returns
/// `Err`; drop this value and call [`Kit::watch_workspaces`] to construct a
/// fresh watch (the server sends the current state on every new watch).
///
/// Reconnect on the same pinned socket while Kit is still listening there.
/// After a compositor restart the socket path changes; obtain the new
/// `KIT_INSTANCE_SIGNATURE` and create a new [`Kit`] instead of scanning.
#[derive(Debug)]
pub struct WorkspaceWatch {
    stream: UnixStream,
    /// Unconsumed bytes received from the socket. May contain multiple
    /// coalesced lines and/or a partial line retained across timeouts.
    buffer: Vec<u8>,
}

/// Streaming `watch genie` connection.
///
/// Call [`GenieWatch::next_done`] from a worker thread, never on the UI
/// thread. A read timeout is normal and returns `Ok(None)`; a dropped
/// connection or protocol error returns `Err`, after which the watch is no
/// longer usable: drop it and call [`Kit::watch_genie`] to reconnect on the
/// same pinned socket. Events that arrive before (re)subscribing are not
/// replayed by KitWM, matching its `watch all-tags` behaviour.
#[derive(Debug)]
pub struct GenieWatch {
    stream: UnixStream,
    /// Unconsumed bytes received from the socket; see [`WorkspaceWatch`].
    buffer: Vec<u8>,
}

impl Kit {
    /// Creates a client from an explicit absolute `KIT_INSTANCE_SIGNATURE`.
    ///
    /// Missing, empty, and relative values are rejected. In particular,
    /// `MANGO_INSTANCE_SIGNATURE` is never consulted.
    pub fn from_env() -> io::Result<Self> {
        let raw = std::env::var_os("KIT_INSTANCE_SIGNATURE").ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "KIT_INSTANCE_SIGNATURE is not set; is Kit running?",
            )
        })?;
        if raw.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "KIT_INSTANCE_SIGNATURE is empty",
            ));
        }
        let path = PathBuf::from(raw);
        if !path.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "KIT_INSTANCE_SIGNATURE must be an absolute path",
            ));
        }
        Self::at(path)
    }

    /// Creates a client for a specific socket path (used by fixtures).
    pub fn at(path: PathBuf) -> io::Result<Self> {
        if path.as_os_str().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Kit IPC socket path is empty",
            ));
        }
        if !path.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Kit IPC socket path must be absolute",
            ));
        }
        Ok(Self { path })
    }

    /// The socket path this client talks to.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Reads `get all-tags` and normalizes each monitor tag to
    /// [`MonitorWorkspaces`].
    ///
    /// Performs blocking Unix-socket I/O; call it off the UI thread. Connect
    /// has no explicit timeout, the request write is bounded by a 5 s socket
    /// timeout, and the response read has one absolute 5 s deadline that
    /// trickled bytes cannot extend.
    ///
    /// Tag indexes outside `1..=31` are rejected as invalid responses.
    pub fn workspaces(&self) -> io::Result<Vec<MonitorWorkspaces>> {
        let value = self.request("get all-tags")?;
        check_error(&value)?;
        workspaces_from_value(&value)
    }

    /// Reads `get all-clients` and normalizes each window to [`KitClient`].
    ///
    /// Performs blocking Unix-socket I/O with the same 5 s write timeout and
    /// one absolute 5 s read deadline as the other one-shot requests; call it
    /// off the UI thread. Invalid entries (non-object, missing/non-numeric
    /// `id`, wrong field types, out-of-range geometry) are rejected with
    /// `InvalidData`; optional fields that are absent or `null` take defaults.
    pub fn clients(&self) -> io::Result<Vec<KitClient>> {
        let value = self.request("get all-clients")?;
        check_error(&value)?;
        clients_from_value(&value)
    }

    /// Reads where every window sits on its own workspace, as `[x, y, width, height]` with its
    /// title bar. Unlike the client geometry this also covers workspaces that aren't on screen.
    ///
    /// Performs blocking Unix-socket I/O; call it off the UI thread.
    pub fn window_cells(&self) -> io::Result<std::collections::HashMap<u64, [i32; 4]>> {
        let value = self.request("get all-clients")?;
        check_error(&value)?;
        let clients = value.get("clients").and_then(Value::as_array);
        Ok(clients
            .into_iter()
            .flatten()
            .filter_map(|client| {
                let id = client.get("id")?.as_u64()?;
                let cell = client.get("cell")?.as_array()?;
                let mut out = [0; 4];
                for (index, out) in out.iter_mut().enumerate() {
                    *out = i32::try_from(cell.get(index)?.as_i64()?).ok()?;
                }
                Some((id, out))
            })
            .collect())
    }

    /// Reads Kit's live runtime blur configuration via `get blur`.
    pub fn blur(&self) -> io::Result<KitBlurSettings> {
        let value = self.request("get blur")?;
        check_error(&value)?;
        Ok(blur_settings_from_value(&value))
    }

    /// Focuses client `id` with `dispatch focusid client,<id>`.
    ///
    /// `id` must be greater than 0; 0 is rejected before connecting. Requires
    /// Kit to answer `{"success":true}`.
    ///
    /// Performs blocking Unix-socket I/O; call it off the UI thread.
    pub fn focus_client(&self, id: u64) -> io::Result<()> {
        if id == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "client id must be greater than 0",
            ));
        }
        self.dispatch_success(&format!("dispatch focusid client,{id}"))
    }

    /// Closes client `id` with `dispatch killclient client,<id>`.
    ///
    /// `id` must be greater than 0; 0 is rejected before connecting. Requires
    /// Kit to answer `{"success":true}`.
    ///
    /// Performs blocking Unix-socket I/O; call it off the UI thread.
    pub fn close_client(&self, id: u64) -> io::Result<()> {
        if id == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "client id must be greater than 0",
            ));
        }
        self.dispatch_success(&format!("dispatch killclient client,{id}"))
    }

    /// Switches to workspace `id` with `dispatch view,<id>`.
    ///
    /// `id` must be in `1..=31`; `0` (Kit's show-all request) and values above
    /// 31 are rejected with `InvalidInput` before any connection is opened.
    ///
    /// A successful response only means Kit accepted the dispatch request; it
    /// does not guarantee the active view changed. In particular, Kit accepts
    /// `dispatch view,<id>` for a valid wire id outside the currently
    /// configured workspace/tag count as a no-op and still answers
    /// `{"success":true}`. Confirm the active workspace from a snapshot.
    ///
    /// Performs blocking Unix-socket I/O; call it off the UI thread. Connect
    /// has no explicit timeout, the request write is bounded by a 5 s socket
    /// timeout, and the response read has one absolute 5 s deadline that
    /// trickled bytes cannot extend.
    pub fn view(&self, id: u32) -> io::Result<()> {
        if !(1..=MAX_WORKSPACE_ID).contains(&id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("workspace id {id} must be between 1 and {MAX_WORKSPACE_ID}"),
            ));
        }
        self.dispatch_success(&format!("dispatch view,{id}"))
    }

    /// Asks KitWM to re-run its Python configuration (`reload_config`).
    ///
    /// The Python interpreter reads `~/.config/kit/config.py`, so callers
    /// write updated overrides (and touch config.py) first. Performs blocking
    /// Unix-socket I/O; call it off the UI thread.
    pub fn reload_config(&self) -> io::Result<()> {
        self.dispatch_success("dispatch reload_config")
    }

    /// Sends a raw `dispatch ...` request. The line is bounded and must not
    /// contain control characters; callers use this for allowlisted kitchen
    /// dispatchers not wrapped by a dedicated helper.
    pub fn dispatch(&self, line: &str) -> io::Result<()> {
        if !line.starts_with("dispatch ") || line.contains(['\n', '\r', '\0']) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid Kit dispatch line",
            ));
        }
        self.dispatch_success(line)
    }

    /// Moves client `id` to workspace/tag `tag` with
    /// `dispatch tag,<tag> client,<id>`.
    pub fn move_client_to_tag(&self, id: u64, tag: u32) -> io::Result<()> {
        if id == 0 || !(1..=MAX_WORKSPACE_ID).contains(&tag) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid client id or workspace tag",
            ));
        }
        self.dispatch_success(&format!("dispatch tag,{tag} client,{id}"))
    }

    /// Sends `dispatch focusid client,<id>`.
    pub fn dispatch_focus(&self, id: u64) -> io::Result<()> {
        self.focus_client(id)
    }

    fn dispatch_success(&self, line: &str) -> io::Result<()> {
        let value = self.request(line)?;
        check_error(&value)?;
        check_success(&value, "dispatch")
    }

    /// Publishes dock-icon rects with `genie targets <appid> <x> <y> <w>
    /// <h>;...`, the rects KitWM's genie folds windows into.
    ///
    /// Entries with an empty/whitespace/`;`-containing `app_id` or a zero
    /// size cannot be spelled on the wire and are skipped. The batch is
    /// split into request lines that fit the same size bound as every other
    /// request; an empty (or all-invalid) batch sends nothing, because
    /// KitWM's targets command only upserts and has no way to clear a
    /// previously published rect.
    ///
    /// Performs blocking Unix-socket I/O; call it off the UI thread.
    pub fn genie_targets(&self, targets: &[GenieTarget]) -> io::Result<()> {
        for line in genie_targets_lines(targets) {
            let value = self.request(&line)?;
            check_error(&value)?;
            check_success(&value, "genie targets")?;
        }
        Ok(())
    }

    /// Restores a minimized client through the genie with
    /// `genie restore <id> [x y w h]`.
    ///
    /// `id` must be greater than 0; 0 is rejected before connecting. When
    /// `target` is `Some` with a positive size its rect is sent, so the
    /// window unfolds from exactly that icon; `None` (or a zero size) sends
    /// the bare restore and KitWM falls back to the icon captured when the
    /// window minimized.
    ///
    /// Performs blocking Unix-socket I/O; call it off the UI thread.
    pub fn genie_restore(&self, id: u64, target: Option<&GenieTarget>) -> io::Result<()> {
        if id == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "client id must be greater than 0",
            ));
        }
        let line = match target {
            Some(target) if target.width > 0 && target.height > 0 => format!(
                "genie restore {id} {} {} {} {}",
                target.x, target.y, target.width, target.height
            ),
            _ => format!("genie restore {id}"),
        };
        let value = self.request(&line)?;
        check_error(&value)?;
        check_success(&value, "genie restore")
    }

    /// Opens a `watch genie` stream on this client's pinned socket path.
    ///
    /// Performs blocking Unix-socket I/O; call it off the UI thread. Connect
    /// has no explicit timeout and the subscribe write is bounded by the 5 s
    /// write timeout.
    pub fn watch_genie(&self) -> io::Result<GenieWatch> {
        let mut stream = UnixStream::connect(&self.path)?;
        stream.set_write_timeout(Some(IO_TIMEOUT))?;
        stream.set_read_timeout(Some(WATCH_POLL_TIMEOUT))?;
        write_request(&mut stream, "watch genie")?;
        Ok(GenieWatch {
            stream,
            buffer: Vec::new(),
        })
    }

    /// Opens a `watch all-tags` stream on this client's pinned socket path.
    ///
    /// Performs blocking Unix-socket I/O; call it off the UI thread. Connect
    /// has no explicit timeout and the subscribe write is bounded by the 5 s
    /// write timeout. The initial snapshot is delivered by the first
    /// [`WorkspaceWatch::next_snapshot`] call.
    pub fn watch_workspaces(&self) -> io::Result<WorkspaceWatch> {
        let mut stream = UnixStream::connect(&self.path)?;
        stream.set_write_timeout(Some(IO_TIMEOUT))?;
        stream.set_read_timeout(Some(WATCH_POLL_TIMEOUT))?;
        write_request(&mut stream, "watch all-tags")?;
        Ok(WorkspaceWatch {
            stream,
            buffer: Vec::new(),
        })
    }

    fn request(&self, line: &str) -> io::Result<Value> {
        let mut stream = UnixStream::connect(&self.path)?;
        stream.set_read_timeout(Some(IO_TIMEOUT))?;
        stream.set_write_timeout(Some(IO_TIMEOUT))?;
        write_request(&mut stream, line)?;
        let deadline = Instant::now() + IO_TIMEOUT;
        let response = read_limited_line(&mut stream, MAX_MESSAGE_BYTES, deadline)?;
        parse_json_line(&response)
    }
}

impl WorkspaceWatch {
    /// Waits up to one absolute 500 ms deadline for the next `all-tags`
    /// snapshot.
    ///
    /// * `Ok(Some(snapshot))` — a complete, parsed snapshot line arrived
    ///   (including a coalesced line already buffered from an earlier read).
    /// * `Ok(None)` — the absolute read deadline expired with no complete line
    ///   yet. Any fractional line and any coalesced bytes are retained, so
    ///   calling again continues where this left off. Trickled bytes do not
    ///   extend the deadline.
    /// * `Err(_)` — the server closed/truncated the stream, sent invalid JSON,
    ///   or sent an error object. The watch is no longer usable; drop it and
    ///   call [`Kit::watch_workspaces`] to reconnect on the same pinned socket,
    ///   which receives the current state as its initial snapshot. If Kit
    ///   restarted at a new socket path, obtain the new
    ///   `KIT_INSTANCE_SIGNATURE` and construct a new [`Kit`]; never scan.
    ///
    /// This performs blocking Unix-socket I/O for at most the 500 ms read
    /// deadline; call it off the UI thread.
    pub fn next_snapshot(&mut self) -> io::Result<Option<Vec<MonitorWorkspaces>>> {
        let deadline = Instant::now() + WATCH_POLL_TIMEOUT;
        let mut chunk = [0_u8; READ_CHUNK_BYTES];
        loop {
            if let Some(newline) = self.buffer.iter().position(|&byte| byte == b'\n') {
                if newline > MAX_MESSAGE_BYTES {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Kit IPC watch message exceeds {MAX_MESSAGE_BYTES} bytes"),
                    ));
                }
                let remainder = self.buffer.split_off(newline + 1);
                let line = std::mem::replace(&mut self.buffer, remainder);
                let value = parse_json_line(&line[..newline])?;
                check_error(&value)?;
                return workspaces_from_value(&value).map(Some);
            }
            if self.buffer.len() > MAX_MESSAGE_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Kit IPC watch message exceeds {MAX_MESSAGE_BYTES} bytes"),
                ));
            }
            let Some(remaining) = deadline_remaining(deadline) else {
                return Ok(None);
            };
            self.stream.set_read_timeout(Some(remaining))?;
            match self.stream.read(&mut chunk) {
                Ok(0) => {
                    let message = if self.buffer.is_empty() {
                        "Kit IPC watch connection closed"
                    } else {
                        "truncated response from Kit IPC watch"
                    };
                    return Err(io::Error::new(io::ErrorKind::UnexpectedEof, message));
                }
                Ok(read) => self.buffer.extend_from_slice(&chunk[..read]),
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err)
                    if err.kind() == io::ErrorKind::WouldBlock
                        || err.kind() == io::ErrorKind::TimedOut =>
                {
                    return Ok(None);
                }
                Err(err) => return Err(err),
            }
        }
    }
}

impl GenieWatch {
    /// Waits up to one absolute 500 ms deadline for the next genie
    /// completion event.
    ///
    /// * `Ok(Some(done))` — a `{"event":"done",...}` line arrived.
    /// * `Ok(None)` — the deadline expired with no completion yet. Lines
    ///   that are not completions are consumed and skipped; a partial line
    ///   is retained, so calling again continues where this left off.
    /// * `Err(_)` — the server closed/truncated the stream, sent invalid
    ///   JSON, or sent an error object. The watch is no longer usable;
    ///   drop it and call [`Kit::watch_genie`] to reconnect.
    ///
    /// This performs blocking Unix-socket I/O for at most the 500 ms read
    /// deadline; call it off the UI thread.
    pub fn next_done(&mut self) -> io::Result<Option<GenieDone>> {
        let deadline = Instant::now() + WATCH_POLL_TIMEOUT;
        let mut chunk = [0_u8; READ_CHUNK_BYTES];
        loop {
            while let Some(newline) = self.buffer.iter().position(|&byte| byte == b'\n') {
                if newline > MAX_MESSAGE_BYTES {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Kit IPC watch message exceeds {MAX_MESSAGE_BYTES} bytes"),
                    ));
                }
                let remainder = self.buffer.split_off(newline + 1);
                let line = std::mem::replace(&mut self.buffer, remainder);
                // KitWM fans plain `changed` ping lines out to every event
                // subscriber alongside genie completions, so a line that
                // is not JSON is skipped, not fatal; only a `done` object
                // with malformed fields is a protocol error.
                let Ok(value) = serde_json::from_slice::<Value>(&line[..newline]) else {
                    continue;
                };
                check_error(&value)?;
                if let Some(done) = genie_done_from_value(&value)? {
                    return Ok(Some(done));
                }
            }
            if self.buffer.len() > MAX_MESSAGE_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Kit IPC watch message exceeds {MAX_MESSAGE_BYTES} bytes"),
                ));
            }
            let Some(remaining) = deadline_remaining(deadline) else {
                return Ok(None);
            };
            self.stream.set_read_timeout(Some(remaining))?;
            match self.stream.read(&mut chunk) {
                Ok(0) => {
                    let message = if self.buffer.is_empty() {
                        "Kit IPC watch connection closed"
                    } else {
                        "truncated response from Kit IPC watch"
                    };
                    return Err(io::Error::new(io::ErrorKind::UnexpectedEof, message));
                }
                Ok(read) => self.buffer.extend_from_slice(&chunk[..read]),
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err)
                    if err.kind() == io::ErrorKind::WouldBlock
                        || err.kind() == io::ErrorKind::TimedOut =>
                {
                    return Ok(None);
                }
                Err(err) => return Err(err),
            }
        }
    }
}

fn check_success(value: &Value, what: &str) -> io::Result<()> {
    if value.get("success").and_then(Value::as_bool) == Some(true) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected {what} response from Kit IPC"),
        ))
    }
}

/// Spells genie target batches as `genie targets ...` request lines, each
/// short enough for [`write_request`]'s bound. Entries that cannot be
/// spelled (empty or separator-bearing app id, zero size) are dropped.
fn genie_targets_lines(targets: &[GenieTarget]) -> Vec<String> {
    const PREFIX: &str = "genie targets ";
    let mut lines = Vec::new();
    let mut line = PREFIX.to_owned();
    let mut entries_on_line = 0_usize;
    for target in targets {
        let app_id = target.app_id.trim();
        if app_id.is_empty()
            || app_id.len() > 256
            || app_id
                .chars()
                .any(|ch| ch == ';' || ch.is_whitespace() || ch.is_control())
            || target.width == 0
            || target.height == 0
        {
            continue;
        }
        let entry = format!(
            "{app_id} {} {} {} {}",
            target.x, target.y, target.width, target.height
        );
        let separator = if entries_on_line > 0 { 1 } else { 0 };
        if entries_on_line > 0 && line.len() + separator + entry.len() > MAX_REQUEST_BYTES {
            lines.push(std::mem::replace(&mut line, PREFIX.to_owned()));
            entries_on_line = 0;
        }
        if line.len() + entry.len() > MAX_REQUEST_BYTES {
            // A single entry that cannot fit the request bound alone is
            // dropped rather than sent truncated.
            continue;
        }
        if entries_on_line > 0 {
            line.push(';');
        }
        line.push_str(&entry);
        entries_on_line += 1;
    }
    if entries_on_line > 0 {
        lines.push(line);
    }
    lines
}

fn genie_done_from_value(value: &Value) -> io::Result<Option<GenieDone>> {
    let Some(entry) = value.as_object() else {
        return Ok(None);
    };
    match entry.get("event") {
        Some(Value::String(event)) if event == "done" => {}
        _ => return Ok(None),
    }
    let id = entry
        .get("id")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_genie_response("done event is missing a numeric id"))?;
    let mut app_id = String::new();
    for key in ["appid", "app_id"] {
        match entry.get(key) {
            None | Some(Value::Null) => {}
            Some(Value::String(text)) => {
                app_id = text.trim().to_owned();
                break;
            }
            Some(_) => {
                return Err(invalid_genie_response(
                    "done event has a non-string appid/app_id",
                ));
            }
        }
    }
    let restore = match entry.get("restore") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => {
            return Err(invalid_genie_response(
                "done event has a non-boolean restore",
            ));
        }
    };
    Ok(Some(GenieDone {
        id,
        app_id,
        restore,
    }))
}

fn invalid_genie_response(message: &'static str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("invalid Kit watch genie response: {message}"),
    )
}

fn write_request(stream: &mut UnixStream, line: &str) -> io::Result<()> {
    if line.len() > MAX_REQUEST_BYTES || line.contains('\n') || line.contains('\r') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid Kit IPC request line",
        ));
    }
    stream.write_all(line.as_bytes())?;
    stream.write_all(b"\n")?;
    stream.flush()
}

fn deadline_remaining(deadline: Instant) -> Option<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    (!remaining.is_zero()).then_some(remaining)
}

fn read_limited_line(
    stream: &mut UnixStream,
    limit: usize,
    deadline: Instant,
) -> io::Result<Vec<u8>> {
    let mut line = Vec::new();
    let mut chunk = [0_u8; READ_CHUNK_BYTES];
    loop {
        let Some(remaining) = deadline_remaining(deadline) else {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Kit IPC response read deadline exceeded",
            ));
        };
        stream.set_read_timeout(Some(remaining))?;
        match stream.read(&mut chunk) {
            Ok(0) => {
                let message = if line.is_empty() {
                    "Kit IPC connection closed before response"
                } else {
                    "truncated response from Kit IPC"
                };
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, message));
            }
            Ok(read) => {
                let bytes = &chunk[..read];
                if let Some(newline) = bytes.iter().position(|&byte| byte == b'\n') {
                    if line.len() + newline > limit {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("Kit IPC response exceeds {limit} bytes"),
                        ));
                    }
                    line.extend_from_slice(&bytes[..newline]);
                    return Ok(line);
                }
                if line.len() + read > limit {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Kit IPC response exceeds {limit} bytes"),
                    ));
                }
                line.extend_from_slice(bytes);
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err)
                if err.kind() == io::ErrorKind::WouldBlock
                    || err.kind() == io::ErrorKind::TimedOut =>
            {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Kit IPC response read deadline exceeded",
                ));
            }
            Err(err) => return Err(err),
        }
    }
}

fn parse_json_line(line: &[u8]) -> io::Result<Value> {
    serde_json::from_slice(line).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid JSON from Kit IPC: {err}"),
        )
    })
}

fn check_error(value: &Value) -> io::Result<()> {
    match value.get("error") {
        None | Some(Value::Null) | Some(Value::Bool(false)) => Ok(()),
        Some(error) => {
            let message = error
                .as_str()
                .map_or_else(|| error.to_string(), str::to_owned);
            Err(io::Error::other(format!("Kit IPC error: {message}")))
        }
    }
}

fn workspaces_from_value(value: &Value) -> io::Result<Vec<MonitorWorkspaces>> {
    let entry = value
        .as_object()
        .ok_or_else(|| invalid_response("expected a JSON object"))?;
    let all_tags = entry
        .get("all_tags")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid_response("missing all_tags array"))?;
    let mut monitors = Vec::with_capacity(all_tags.len());
    for monitor_entry in all_tags {
        let monitor_entry = monitor_entry
            .as_object()
            .ok_or_else(|| invalid_response("monitor entry is not an object"))?;
        let monitor = monitor_entry
            .get("monitor")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_response("monitor entry is missing a name"))?
            .to_owned();
        let tags = monitor_entry
            .get("tags")
            .and_then(Value::as_array)
            .ok_or_else(|| invalid_response("monitor entry is missing tags"))?;
        let mut workspaces = Vec::with_capacity(tags.len());
        for tag in tags {
            let tag = tag
                .as_object()
                .ok_or_else(|| invalid_response("tag entry is not an object"))?;
            let index = tag
                .get("index")
                .and_then(Value::as_u64)
                .ok_or_else(|| invalid_response("tag entry is missing a numeric index"))?;
            let id = u32::try_from(index)
                .ok()
                .filter(|id| (1..=MAX_WORKSPACE_ID).contains(id))
                .ok_or_else(|| invalid_response("tag index is out of range"))?;
            let focused = tag
                .get("is_active")
                .and_then(Value::as_bool)
                .ok_or_else(|| invalid_response("tag entry is missing is_active"))?;
            let client_count = tag
                .get("client_count")
                .and_then(Value::as_u64)
                .ok_or_else(|| invalid_response("tag entry is missing numeric client_count"))?;
            workspaces.push(Workspace {
                id,
                focused,
                occupied: client_count > 0,
            });
        }
        monitors.push(MonitorWorkspaces {
            monitor,
            workspaces,
        });
    }
    Ok(monitors)
}

fn clients_from_value(value: &Value) -> io::Result<Vec<KitClient>> {
    let entry = value
        .as_object()
        .ok_or_else(|| invalid_client_response("expected a JSON object"))?;
    let clients = entry
        .get("clients")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid_client_response("missing clients array"))?;
    let mut out = Vec::with_capacity(clients.len());
    for client in clients {
        out.push(client_from_value(client)?);
    }
    Ok(out)
}

fn client_from_value(value: &Value) -> io::Result<KitClient> {
    let entry = value
        .as_object()
        .ok_or_else(|| invalid_client_response("client entry is not an object"))?;
    let id = entry
        .get("id")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_client_response("client entry is missing a numeric id"))?;

    let mut app_id = None;
    for key in ["app_id", "appid"] {
        match entry.get(key) {
            None | Some(Value::Null) => {}
            Some(Value::String(text)) => {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    app_id = Some(trimmed.to_owned());
                    break;
                }
            }
            Some(_) => {
                return Err(invalid_client_response(
                    "client entry has a non-string app_id/appid",
                ));
            }
        }
    }

    let title = optional_client_string(entry, "title", "title")?;

    let pid = match entry.get("pid") {
        None | Some(Value::Null) => None,
        Some(value) => {
            let raw = value
                .as_u64()
                .ok_or_else(|| invalid_client_response("client entry has a non-numeric pid"))?;
            Some(
                u32::try_from(raw)
                    .map_err(|_| invalid_client_response("client entry has an out-of-range pid"))?,
            )
        }
    };

    let minimized = optional_client_bool(entry, &["minimized", "is_minimized"], "minimized")?;
    let focused = optional_client_bool(entry, &["focused", "is_focused"], "focused")?;
    let floating = optional_client_bool(entry, &["floating", "is_floating"], "floating")?;
    let fullscreen = optional_client_bool(entry, &["fullscreen", "is_fullscreen"], "fullscreen")?;
    let monitor = optional_client_string(entry, "monitor", "monitor")?;
    let tags = match entry.get("tags") {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|item| item.as_u64().and_then(|v| u32::try_from(v).ok()))
            .collect(),
        _ => Vec::new(),
    };

    let x = optional_client_i32(entry, "x")?;
    let y = optional_client_i32(entry, "y")?;
    let width = optional_client_u32(entry, "width")?;
    let height = optional_client_u32(entry, "height")?;
    let z_order = entry
        .get("z_order")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok());

    Ok(KitClient {
        id,
        app_id,
        title,
        pid,
        minimized,
        focused,
        floating,
        fullscreen,
        monitor,
        tags,
        x,
        y,
        width,
        height,
        z_order,
    })
}

fn blur_settings_from_value(value: &Value) -> KitBlurSettings {
    let mut out = KitBlurSettings::default();
    if let Some(v) = value.get("enabled").and_then(Value::as_bool) {
        out.enabled = v;
    }
    if let Some(v) = value.get("passes").and_then(Value::as_u64) {
        out.passes = (v as u8).clamp(1, 8);
    }
    if let Some(v) = value.get("radius").and_then(Value::as_f64) {
        if v.is_finite() {
            out.radius = (v as f32).clamp(0.5, 64.0);
        }
    }
    if let Some(v) = value.get("xray").and_then(Value::as_bool) {
        out.xray = v;
    }
    if let Some(v) = value.get("downsample").and_then(Value::as_bool) {
        out.downsample = v;
    }
    if let Some(v) = value.get("layers").and_then(Value::as_bool) {
        out.layers = v;
    }
    if let Some(v) = value.get("layer_xray").and_then(Value::as_bool) {
        out.layer_xray = v;
    }
    if let Some(v) = value.get("noise").and_then(Value::as_f64) {
        if v.is_finite() {
            out.noise = (v as f32).clamp(0.0, 1.0);
        }
    }
    if let Some(v) = value.get("noise_mono").and_then(Value::as_bool) {
        out.noise_mono = v;
    }
    out
}

fn optional_client_string(
    entry: &serde_json::Map<String, Value>,
    key: &str,
    label: &'static str,
) -> io::Result<Option<String>> {
    match entry.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            Ok((!trimmed.is_empty()).then(|| trimmed.to_owned()))
        }
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid Kit all-clients response: client entry has a non-string {label}"),
        )),
    }
}

fn optional_client_bool(
    entry: &serde_json::Map<String, Value>,
    keys: &[&str],
    label: &'static str,
) -> io::Result<bool> {
    for key in keys {
        match entry.get(*key) {
            None | Some(Value::Null) => {}
            Some(Value::Bool(value)) => return Ok(*value),
            Some(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "invalid Kit all-clients response: client entry has a non-boolean {label}"
                    ),
                ));
            }
        }
    }
    Ok(false)
}

fn optional_client_i32(entry: &serde_json::Map<String, Value>, key: &str) -> io::Result<i32> {
    let Some(value) = entry.get(key) else {
        return Ok(0);
    };
    if value.is_null() {
        return Ok(0);
    }
    let raw = value
        .as_i64()
        .ok_or_else(|| invalid_client_response("client entry has a non-integer coordinate"))?;
    i32::try_from(raw)
        .map_err(|_| invalid_client_response("client entry has an out-of-range coordinate"))
}

fn optional_client_u32(entry: &serde_json::Map<String, Value>, key: &str) -> io::Result<u32> {
    let Some(value) = entry.get(key) else {
        return Ok(0);
    };
    if value.is_null() {
        return Ok(0);
    }
    let raw = value
        .as_u64()
        .ok_or_else(|| invalid_client_response("client entry has an invalid window size"))?;
    u32::try_from(raw)
        .map_err(|_| invalid_client_response("client entry has an out-of-range window size"))
}

fn invalid_client_response(message: &'static str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("invalid Kit all-clients response: {message}"),
    )
}

fn invalid_response(message: &'static str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("invalid Kit all-tags response: {message}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    use std::net::Shutdown;
    use std::os::unix::net::UnixListener;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::mpsc::{self, Receiver};
    use std::sync::{Arc, Mutex};
    use std::thread::{self, JoinHandle};
    use std::time::Instant;

    static SOCKET_SEQ: AtomicU64 = AtomicU64::new(0);
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn socket_path() -> PathBuf {
        let seq = SOCKET_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "bwliss-kit-fixture-{}-{}.sock",
            std::process::id(),
            seq
        ));
        let _ = std::fs::remove_file(&path);
        path
    }

    struct FixtureServer {
        path: PathBuf,
        stop: Arc<AtomicBool>,
        join: Option<JoinHandle<()>>,
    }

    impl FixtureServer {
        fn spawn<F>(mut handler: F) -> Self
        where
            F: FnMut(UnixStream) + Send + 'static,
        {
            let path = socket_path();
            let listener = UnixListener::bind(&path).unwrap();
            listener.set_nonblocking(true).unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let stop_thread = Arc::clone(&stop);
            let join = thread::spawn(move || {
                while !stop_thread.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                            handler(stream);
                        }
                        Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
            });
            Self {
                path,
                stop,
                join: Some(join),
            }
        }

        fn path(&self) -> PathBuf {
            self.path.clone()
        }

        fn finish(mut self) {
            self.shutdown();
        }

        fn shutdown(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(join) = self.join.take() {
                if thread::panicking() {
                    let _ = join.join();
                } else {
                    join.join().expect("fixture server handler panicked");
                }
            }
            let _ = std::fs::remove_file(&self.path);
        }
    }

    impl Drop for FixtureServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(join) = self.join.take() {
                let _ = join.join();
            }
            let _ = std::fs::remove_file(&self.path);
        }
    }

    fn read_request_line(stream: &mut UnixStream) -> String {
        let mut buffer = Vec::new();
        let mut byte = [0_u8; 1];
        loop {
            match stream.read(&mut byte) {
                Ok(0) => panic!("client closed before terminating request with newline"),
                Ok(_) => {
                    if byte[0] == b'\n' {
                        break;
                    }
                    buffer.push(byte[0]);
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => panic!("fixture read failed: {err}"),
            }
        }
        String::from_utf8(buffer).unwrap()
    }

    fn write_response_line(stream: &mut UnixStream, body: &str) {
        stream.write_all(body.as_bytes()).unwrap();
        stream.write_all(b"\n").unwrap();
        stream.flush().unwrap();
    }

    fn reply_once<F>(mut handler: F) -> (FixtureServer, Receiver<String>)
    where
        F: FnMut() -> String + Send + 'static,
    {
        let (tx, rx) = mpsc::channel();
        let server = FixtureServer::spawn(move |mut stream| {
            let request = read_request_line(&mut stream);
            let _ = tx.send(request);
            let response = handler();
            write_response_line(&mut stream, &response);
        });
        (server, rx)
    }

    const MULTI_OUTPUT: &str = concat!(
        r#"{"all_tags":["#,
        r#"{"monitor":"eDP-1","tags":["#,
        r#"{"index":1,"is_active":true,"is_urgent":false,"client_count":2,"layout":"dwindle"},"#,
        r#"{"index":2,"is_active":false,"is_urgent":false,"client_count":0,"layout":"dwindle"}"#,
        r#"]},"#,
        r#"{"monitor":"HDMI-A-1","tags":["#,
        r#"{"index":1,"is_active":false,"is_urgent":true,"client_count":1,"layout":"grid"},"#,
        r#"{"index":3,"is_active":true,"is_urgent":false,"client_count":0,"layout":"grid"}"#,
        r#"]}"#,
        r#"],"tags":[]}"#
    );

    #[test]
    fn workspaces_normalizes_multi_output_tags_and_frames_request() {
        let (server, requests) = reply_once(|| MULTI_OUTPUT.to_string());
        let kit = Kit::at(server.path()).unwrap();
        let snapshot = kit.workspaces().unwrap();
        assert_eq!(
            snapshot,
            vec![
                MonitorWorkspaces {
                    monitor: "eDP-1".into(),
                    workspaces: vec![
                        Workspace {
                            id: 1,
                            focused: true,
                            occupied: true,
                        },
                        Workspace {
                            id: 2,
                            focused: false,
                            occupied: false,
                        },
                    ],
                },
                MonitorWorkspaces {
                    monitor: "HDMI-A-1".into(),
                    workspaces: vec![
                        Workspace {
                            id: 1,
                            focused: false,
                            occupied: true,
                        },
                        Workspace {
                            id: 3,
                            focused: true,
                            occupied: false,
                        },
                    ],
                },
            ]
        );
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "get all-tags"
        );
        server.finish();
    }

    #[test]
    fn workspaces_accepts_fragmented_response_line() {
        let (tx, requests) = mpsc::channel();
        let server = FixtureServer::spawn(move |mut stream| {
            let request = read_request_line(&mut stream);
            let _ = tx.send(request);
            let fragments = [
                r#"{"all_tags":[{"monitor":"eDP-1","#,
                r#""tags":[{"index":1,"is_active":true,"#,
                r#""is_urgent":false,"client_count":0,"layout":"dwindle"}]}]}"#,
            ];
            for fragment in fragments {
                stream.write_all(fragment.as_bytes()).unwrap();
                stream.flush().unwrap();
                thread::sleep(Duration::from_millis(20));
            }
            stream.write_all(b"\n").unwrap();
            stream.flush().unwrap();
        });
        let kit = Kit::at(server.path()).unwrap();
        let snapshot = kit.workspaces().unwrap();
        assert_eq!(
            snapshot,
            vec![MonitorWorkspaces {
                monitor: "eDP-1".into(),
                workspaces: vec![Workspace {
                    id: 1,
                    focused: true,
                    occupied: false,
                }],
            }]
        );
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "get all-tags"
        );
        server.finish();
    }

    #[test]
    fn snapshot_rejects_out_of_range_tag_indexes() {
        for index in [0_u32, 32_u32] {
            let body = format!(
                r#"{{"all_tags":[{{"monitor":"eDP-1","tags":[{{"index":{index},"is_active":true,"is_urgent":false,"client_count":0,"layout":"dwindle"}}]}}]}}"#
            );
            let (server, _requests) = reply_once(move || body.clone());
            let kit = Kit::at(server.path()).unwrap();
            let err = kit.workspaces().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert!(err.to_string().contains("out of range"), "{err}");
            server.finish();
        }
    }

    #[test]
    fn reload_config_dispatches_reload() {
        let (server, requests) = reply_once(|| r#"{"success":true}"#.to_string());
        let kit = Kit::at(server.path()).unwrap();
        kit.reload_config().unwrap();
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "dispatch reload_config"
        );
        server.finish();
    }

    #[test]
    fn view_dispatches_exact_workspace_id() {
        let (server, requests) = reply_once(|| r#"{"success":true}"#.to_string());
        let kit = Kit::at(server.path()).unwrap();
        kit.view(7).unwrap();
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "dispatch view,7"
        );
        server.finish();
    }

    #[test]
    fn view_rejects_out_of_range_before_connecting() {
        let missing = socket_path();
        let kit = Kit::at(missing).unwrap();
        for id in [0_u32, 32_u32, u32::MAX] {
            let err = kit.view(id).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "id {id}");
            assert!(err.to_string().contains("between 1 and 31"), "{err}");
        }
    }

    #[test]
    fn one_shot_read_deadline_is_not_reset_by_trickles() {
        let (mut writer, mut reader) = UnixStream::pair().unwrap();
        let writer = thread::spawn(move || {
            for byte in b"{\"all_tags\":[]}" {
                if writer.write_all(&[*byte]).is_err() {
                    break;
                }
                let _ = writer.flush();
                thread::sleep(Duration::from_millis(30));
            }
        });
        let deadline = Instant::now() + Duration::from_millis(120);
        let started = Instant::now();
        let err = read_limited_line(&mut reader, MAX_MESSAGE_BYTES, deadline).unwrap_err();
        let elapsed = started.elapsed();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(elapsed >= Duration::from_millis(100), "{elapsed:?}");
        assert!(
            elapsed < Duration::from_millis(300),
            "deadline reset by trickled bytes: {elapsed:?}"
        );
        drop(reader);
        writer.join().unwrap();
    }

    #[test]
    fn error_responses_are_not_treated_as_success() {
        let (server, requests) =
            reply_once(|| r#"{"error":"compositor did not answer"}"#.to_string());
        let kit = Kit::at(server.path()).unwrap();
        let err = kit.workspaces().unwrap_err();
        assert!(
            err.to_string().contains("compositor did not answer"),
            "{err}"
        );
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "get all-tags"
        );
        server.finish();

        let (server, requests) = reply_once(|| r#"{"error":"unknown function"}"#.to_string());
        let kit = Kit::at(server.path()).unwrap();
        let err = kit.view(2).unwrap_err();
        assert!(err.to_string().contains("unknown function"), "{err}");
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "dispatch view,2"
        );
        server.finish();
    }

    #[test]
    fn truncated_response_is_rejected() {
        let (tx, requests) = mpsc::channel();
        let server = FixtureServer::spawn(move |mut stream| {
            let request = read_request_line(&mut stream);
            let _ = tx.send(request);
            let partial = br#"{"all_tags":[{"monitor":"eDP-1","tags":["#;
            stream.write_all(partial).unwrap();
            stream.flush().unwrap();
            let _ = stream.shutdown(Shutdown::Both);
        });
        let kit = Kit::at(server.path()).unwrap();
        let err = kit.workspaces().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert!(err.to_string().contains("truncated"), "{err}");
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "get all-tags"
        );
        server.finish();
    }

    #[test]
    fn oversized_response_is_rejected() {
        let (tx, requests) = mpsc::channel();
        let server = FixtureServer::spawn(move |mut stream| {
            let request = read_request_line(&mut stream);
            let _ = tx.send(request);
            let payload = vec![b'x'; MAX_MESSAGE_BYTES + 16];
            let _ = stream.write_all(&payload);
            let _ = stream.flush();
        });
        let kit = Kit::at(server.path()).unwrap();
        let err = kit.workspaces().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("exceeds"), "{err}");
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "get all-tags"
        );
        server.finish();
    }

    #[allow(unused_unsafe)]
    fn env_set(key: &str, value: impl AsRef<std::ffi::OsStr>) {
        // SAFETY: environment access in these tests is serialized by ENV_LOCK.
        unsafe { std::env::set_var(key, value) }
    }

    #[allow(unused_unsafe)]
    fn env_remove(key: &str) {
        // SAFETY: environment access in these tests is serialized by ENV_LOCK.
        unsafe { std::env::remove_var(key) }
    }

    struct EnvRestore {
        kit: Option<OsString>,
        mango: Option<OsString>,
    }

    impl EnvRestore {
        fn capture() -> Self {
            Self {
                kit: std::env::var_os("KIT_INSTANCE_SIGNATURE"),
                mango: std::env::var_os("MANGO_INSTANCE_SIGNATURE"),
            }
        }
    }

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            match &self.kit {
                Some(value) => env_set("KIT_INSTANCE_SIGNATURE", value),
                None => env_remove("KIT_INSTANCE_SIGNATURE"),
            }
            match &self.mango {
                Some(value) => env_set("MANGO_INSTANCE_SIGNATURE", value),
                None => env_remove("MANGO_INSTANCE_SIGNATURE"),
            }
        }
    }

    #[test]
    fn from_env_requires_kit_socket_and_never_falls_back() {
        let _env_guard = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let _restore = EnvRestore::capture();

        let (mango_server, mango_requests) =
            reply_once(|| r#"{"all_tags":[{"monitor":"from-mango","tags":[]}]}"#.to_string());
        let (kit_server, kit_requests) = reply_once(|| {
            r#"{"all_tags":[{"monitor":"from-kit","tags":[{"index":1,"is_active":true,"is_urgent":false,"client_count":0,"layout":"dwindle"}]}]}"#.to_string()
        });

        env_remove("KIT_INSTANCE_SIGNATURE");
        env_set("MANGO_INSTANCE_SIGNATURE", mango_server.path());
        let err = Kit::from_env().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        assert!(err.to_string().contains("KIT_INSTANCE_SIGNATURE"), "{err}");

        env_set("KIT_INSTANCE_SIGNATURE", "relative-kit.sock");
        let err = Kit::from_env().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("absolute"), "{err}");

        env_set("KIT_INSTANCE_SIGNATURE", kit_server.path());
        env_set("MANGO_INSTANCE_SIGNATURE", mango_server.path());
        let kit = Kit::from_env().unwrap();
        let snapshot = kit.workspaces().unwrap();
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].monitor, "from-kit");
        assert_eq!(
            kit_requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "get all-tags"
        );
        assert!(
            mango_requests
                .recv_timeout(Duration::from_millis(100))
                .is_err(),
            "from_env must never contact MANGO_INSTANCE_SIGNATURE"
        );
        assert_eq!(kit.path(), kit_server.path().as_path());

        assert_eq!(
            Kit::at(PathBuf::from("relative-fixture.sock"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );

        kit_server.finish();
        mango_server.finish();
    }

    #[test]
    fn watch_parses_coalesced_lines() {
        const SNAPSHOT_ONE: &str = r#"{"all_tags":[{"monitor":"eDP-1","tags":[{"index":1,"is_active":true,"is_urgent":false,"client_count":0,"layout":"dwindle"}]}]}"#;
        const SNAPSHOT_TWO: &str = r#"{"all_tags":[{"monitor":"eDP-1","tags":[{"index":2,"is_active":true,"is_urgent":false,"client_count":1,"layout":"dwindle"}]}]}"#;
        let (request_tx, requests) = mpsc::channel();
        let (gate_tx, gate_rx) = mpsc::channel();
        let server = FixtureServer::spawn(move |mut stream| {
            let request = read_request_line(&mut stream);
            let _ = request_tx.send(request);
            let both = format!("{SNAPSHOT_ONE}\n{SNAPSHOT_TWO}\n");
            stream.write_all(both.as_bytes()).unwrap();
            stream.flush().unwrap();
            gate_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        });

        let kit = Kit::at(server.path()).unwrap();
        let mut watch = kit.watch_workspaces().unwrap();
        let first = watch
            .next_snapshot()
            .unwrap()
            .expect("first coalesced line");
        let second = watch
            .next_snapshot()
            .unwrap()
            .expect("second coalesced line");
        assert_eq!(
            first,
            vec![MonitorWorkspaces {
                monitor: "eDP-1".into(),
                workspaces: vec![Workspace {
                    id: 1,
                    focused: true,
                    occupied: false,
                }],
            }]
        );
        assert_eq!(
            second,
            vec![MonitorWorkspaces {
                monitor: "eDP-1".into(),
                workspaces: vec![Workspace {
                    id: 2,
                    focused: true,
                    occupied: true,
                }],
            }]
        );
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "watch all-tags"
        );
        gate_tx.send(()).unwrap();
        drop(watch);
        server.finish();
    }

    #[test]
    fn watch_deadline_is_absolute_and_preserves_partial_line() {
        let full = r#"{"all_tags":[{"monitor":"eDP-1","tags":[{"index":1,"is_active":true,"is_urgent":false,"client_count":0,"layout":"dwindle"}]}]}"#;
        let (prefix, rest) = full.split_at(6);
        let prefix = prefix.as_bytes().to_vec();
        let rest = rest.as_bytes().to_vec();
        let (request_tx, requests) = mpsc::channel();
        let (gate_tx, gate_rx) = mpsc::channel();
        let server = FixtureServer::spawn(move |mut stream| {
            let request = read_request_line(&mut stream);
            let _ = request_tx.send(request);
            for &byte in &prefix {
                stream.write_all(&[byte]).unwrap();
                stream.flush().unwrap();
                thread::sleep(Duration::from_millis(60));
            }
            gate_rx.recv_timeout(Duration::from_secs(2)).unwrap();
            stream.write_all(&rest).unwrap();
            stream.write_all(b"\n").unwrap();
            stream.flush().unwrap();
            let mut byte = [0_u8; 1];
            let _ = stream.read(&mut byte);
        });

        let kit = Kit::at(server.path()).unwrap();
        let mut watch = kit.watch_workspaces().unwrap();
        let started = Instant::now();
        assert_eq!(watch.next_snapshot().unwrap(), None);
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_millis(400), "{elapsed:?}");
        assert!(
            elapsed < Duration::from_millis(750),
            "watch deadline reset by trickled bytes: {elapsed:?}"
        );
        gate_tx.send(()).unwrap();
        let snapshot = watch
            .next_snapshot()
            .unwrap()
            .expect("partial line completed after timeout");
        assert_eq!(
            snapshot,
            vec![MonitorWorkspaces {
                monitor: "eDP-1".into(),
                workspaces: vec![Workspace {
                    id: 1,
                    focused: true,
                    occupied: false,
                }],
            }]
        );
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "watch all-tags"
        );
        drop(watch);
        server.finish();
    }

    #[test]
    fn watch_times_out_and_reconnects_with_fresh_watch() {
        let (request_tx, requests) = mpsc::channel();
        let (gate_tx, gate_rx) = mpsc::channel();
        let mut connection = 0_u8;
        let snapshot_one = r#"{"all_tags":[{"monitor":"eDP-1","tags":[{"index":1,"is_active":true,"is_urgent":false,"client_count":0,"layout":"dwindle"},{"index":2,"is_active":false,"is_urgent":false,"client_count":1,"layout":"dwindle"}]}]}"#;
        let snapshot_two = r#"{"all_tags":[{"monitor":"eDP-1","tags":[{"index":2,"is_active":true,"is_urgent":false,"client_count":1,"layout":"dwindle"}]}]}"#;

        let server = FixtureServer::spawn(move |mut stream| {
            let request = read_request_line(&mut stream);
            let _ = request_tx.send(request);
            connection += 1;
            if connection == 1 {
                // Hold the first watch idle past the client's poll timeout.
                gate_rx.recv_timeout(Duration::from_secs(2)).unwrap();
                write_response_line(&mut stream, snapshot_one);
                // Returning drops the connection so the next read observes EOF.
            } else {
                write_response_line(&mut stream, snapshot_two);
            }
        });

        let kit = Kit::at(server.path()).unwrap();
        let mut watch = kit.watch_workspaces().unwrap();

        let started = Instant::now();
        assert_eq!(watch.next_snapshot().unwrap(), None);
        assert!(started.elapsed() >= Duration::from_millis(400));

        gate_tx.send(()).unwrap();
        let first = watch
            .next_snapshot()
            .unwrap()
            .expect("initial snapshot after timeout");
        assert_eq!(
            first,
            vec![MonitorWorkspaces {
                monitor: "eDP-1".into(),
                workspaces: vec![
                    Workspace {
                        id: 1,
                        focused: true,
                        occupied: false,
                    },
                    Workspace {
                        id: 2,
                        focused: false,
                        occupied: true,
                    },
                ],
            }]
        );

        let err = watch.next_snapshot().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        drop(watch);

        // Reconnect by constructing a fresh watch; the server sends a fresh
        // initial snapshot on the new subscription.
        let mut fresh = kit.watch_workspaces().unwrap();
        let second = fresh
            .next_snapshot()
            .unwrap()
            .expect("fresh watch initial snapshot");
        assert_eq!(
            second,
            vec![MonitorWorkspaces {
                monitor: "eDP-1".into(),
                workspaces: vec![Workspace {
                    id: 2,
                    focused: true,
                    occupied: true,
                }],
            }]
        );

        let first_request = requests.recv_timeout(Duration::from_secs(2)).unwrap();
        let second_request = requests.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(first_request, "watch all-tags");
        assert_eq!(second_request, "watch all-tags");
        drop(fresh);
        server.finish();
    }

    #[test]
    fn clients_normalizes_fields_aliases_and_defaults() {
        let body = concat!(
            r#"{"clients":["#,
            r#"{"id":7,"title":"Terminal","app_id":"org.foo.Term","appid":"ignored","pid":1234,"minimized":true,"focused":false,"floating":true,"x":10,"y":-20,"width":800,"height":600},"#,
            r#"{"id":8,"title":null,"appid":"zen","is_minimized":true,"is_focused":true,"is_floating":true},"#,
            r#"{"id":9}"#,
            r#"]}"#,
        );
        let (server, requests) = reply_once(move || body.to_string());
        let kit = Kit::at(server.path()).unwrap();
        let clients = kit.clients().unwrap();
        assert_eq!(
            clients,
            vec![
                KitClient {
                    id: 7,
                    app_id: Some("org.foo.Term".into()),
                    title: Some("Terminal".into()),
                    pid: Some(1234),
                    minimized: true,
                    focused: false,
                    floating: true,
                    fullscreen: false,
                    monitor: None,
                    tags: Vec::new(),
                    x: 10,
                    y: -20,
                    width: 800,
                    height: 600,
                    z_order: None,
                },
                KitClient {
                    id: 8,
                    app_id: Some("zen".into()),
                    title: None,
                    pid: None,
                    minimized: true,
                    focused: true,
                    floating: true,
                    fullscreen: false,
                    monitor: None,
                    tags: Vec::new(),
                    x: 0,
                    y: 0,
                    width: 0,
                    height: 0,
                    z_order: None,
                },
                KitClient {
                    id: 9,
                    app_id: None,
                    title: None,
                    pid: None,
                    minimized: false,
                    focused: false,
                    floating: false,
                    fullscreen: false,
                    monitor: None,
                    tags: Vec::new(),
                    x: 0,
                    y: 0,
                    width: 0,
                    height: 0,
                    z_order: None,
                },
            ]
        );
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "get all-clients"
        );
        server.finish();
    }

    #[test]
    fn clients_rejects_malformed_responses() {
        let bodies = [
            r#"[]"#,
            r#"{}"#,
            r#"{"clients":{}}"#,
            r#"{"clients":[42]}"#,
            r#"{"clients":[{"title":"missing id"}]}"#,
            r#"{"clients":[{"id":-1}]}"#,
            r#"{"clients":[{"id":1,"app_id":5}]}"#,
            r#"{"clients":[{"id":1,"focused":"yes"}]}"#,
            r#"{"clients":[{"id":1,"pid":-4}]}"#,
            r#"{"clients":[{"id":1,"x":1.5}]}"#,
            r#"{"clients":[{"id":1,"width":-2}]}"#,
        ];
        for body in bodies {
            let body = body.to_string();
            let (server, requests) = reply_once(move || body.clone());
            let kit = Kit::at(server.path()).unwrap();
            let err = kit.clients().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
            assert_eq!(
                requests.recv_timeout(Duration::from_secs(2)).unwrap(),
                "get all-clients"
            );
            server.finish();
        }
    }

    #[test]
    fn clients_reports_kit_errors_and_truncation() {
        let (server, requests) = reply_once(|| r#"{"error":"clients unavailable"}"#.to_string());
        let kit = Kit::at(server.path()).unwrap();
        let err = kit.clients().unwrap_err();
        assert!(err.to_string().contains("clients unavailable"), "{err}");
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "get all-clients"
        );
        server.finish();

        let (tx, requests) = mpsc::channel();
        let server = FixtureServer::spawn(move |mut stream| {
            let request = read_request_line(&mut stream);
            let _ = tx.send(request);
            stream.write_all(br#"{"clients":[{"id":1,"#).unwrap();
            stream.flush().unwrap();
            let _ = stream.shutdown(Shutdown::Both);
        });
        let kit = Kit::at(server.path()).unwrap();
        let err = kit.clients().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert!(err.to_string().contains("truncated"), "{err}");
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "get all-clients"
        );
        server.finish();
    }

    #[test]
    fn focus_and_close_dispatch_target_client_id() {
        let (server, requests) = reply_once(|| r#"{"success":true}"#.to_string());
        let kit = Kit::at(server.path()).unwrap();
        kit.focus_client(42).unwrap();
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "dispatch focusid client,42"
        );
        server.finish();

        let (server, requests) = reply_once(|| r#"{"success":true}"#.to_string());
        let kit = Kit::at(server.path()).unwrap();
        kit.close_client(9).unwrap();
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "dispatch killclient client,9"
        );
        server.finish();
    }

    #[test]
    fn focus_and_close_require_success_and_validate_id_before_connecting() {
        let missing = socket_path();
        let kit = Kit::at(missing).unwrap();
        for err in [
            kit.focus_client(0).unwrap_err(),
            kit.close_client(0).unwrap_err(),
        ] {
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
            assert!(err.to_string().contains("greater than 0"), "{err}");
        }

        for body in [r#"{"success":false}"#, r#"{}"#] {
            let body = body.to_string();
            let (server, requests) = reply_once(move || body.clone());
            let kit = Kit::at(server.path()).unwrap();
            let err = kit.focus_client(3).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
            assert_eq!(
                requests.recv_timeout(Duration::from_secs(2)).unwrap(),
                "dispatch focusid client,3"
            );
            server.finish();
        }

        let (server, requests) = reply_once(|| r#"{"error":"no client found"}"#.to_string());
        let kit = Kit::at(server.path()).unwrap();
        let err = kit.focus_client(99).unwrap_err();
        assert!(err.to_string().contains("no client found"), "{err}");
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "dispatch focusid client,99"
        );
        server.finish();
    }

    fn genie_target(app_id: &str, x: i32, y: i32, width: u32, height: u32) -> GenieTarget {
        GenieTarget {
            app_id: app_id.to_owned(),
            x,
            y,
            width,
            height,
        }
    }

    #[test]
    fn genie_targets_lines_skip_unspellable_entries_and_chunk() {
        let lines = genie_targets_lines(&[
            genie_target("zen", 10, 20, 30, 40),
            genie_target("", 0, 0, 10, 10),
            genie_target("has space", 0, 0, 10, 10),
            genie_target("semi;colon", 0, 0, 10, 10),
            genie_target("zero-width", 0, 0, 0, 10),
            genie_target("org.other.App", -5, 700, 46, 46),
        ]);
        assert_eq!(
            lines,
            vec!["genie targets zen 10 20 30 40;org.other.App -5 700 46 46"]
        );
        assert!(genie_targets_lines(&[]).is_empty());
        assert!(genie_targets_lines(&[genie_target("", 0, 0, 0, 0)]).is_empty());

        let many: Vec<GenieTarget> = (0..80)
            .map(|index| {
                genie_target(
                    &format!("app-{index}-with-a-long-id"),
                    100 + index,
                    700,
                    46,
                    46,
                )
            })
            .collect();
        let lines = genie_targets_lines(&many);
        assert!(lines.len() > 1, "expected chunking, got {lines:?}");
        for line in &lines {
            assert!(line.len() <= MAX_REQUEST_BYTES, "{line}");
            assert!(line.starts_with("genie targets "), "{line}");
        }
        let entries: usize = lines
            .iter()
            .map(|line| {
                line.strip_prefix("genie targets ")
                    .unwrap()
                    .split(';')
                    .count()
            })
            .sum();
        assert_eq!(entries, many.len());
    }

    #[test]
    fn genie_targets_sends_spelled_batch_and_requires_success() {
        let (tx, requests) = mpsc::channel();
        let server = FixtureServer::spawn(move |mut stream| {
            let request = read_request_line(&mut stream);
            let _ = tx.send(request);
            write_response_line(&mut stream, r#"{"success":true}"#);
        });
        let kit = Kit::at(server.path()).unwrap();
        kit.genie_targets(&[
            genie_target("zen", 10, 20, 30, 40),
            genie_target("bad id", 0, 0, 1, 1),
        ])
        .unwrap();
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "genie targets zen 10 20 30 40"
        );
        // An all-invalid batch sends nothing at all.
        kit.genie_targets(&[genie_target("", 0, 0, 0, 0)]).unwrap();
        assert!(requests.recv_timeout(Duration::from_millis(150)).is_err());
        server.finish();

        let (server, requests) =
            reply_once(|| r#"{"error":"genie targets unavailable"}"#.to_string());
        let kit = Kit::at(server.path()).unwrap();
        let err = kit
            .genie_targets(&[genie_target("zen", 1, 2, 3, 4)])
            .unwrap_err();
        assert!(
            err.to_string().contains("genie targets unavailable"),
            "{err}"
        );
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "genie targets zen 1 2 3 4"
        );
        server.finish();
    }

    #[test]
    fn genie_restore_targeted_and_bare_lines() {
        let (server, requests) = reply_once(|| r#"{"success":true}"#.to_string());
        let kit = Kit::at(server.path()).unwrap();
        kit.genie_restore(5, Some(&genie_target("zen", 100, 700, 46, 46)))
            .unwrap();
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "genie restore 5 100 700 46 46"
        );
        server.finish();

        let (server, requests) = reply_once(|| r#"{"success":true}"#.to_string());
        let kit = Kit::at(server.path()).unwrap();
        kit.genie_restore(6, None).unwrap();
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "genie restore 6"
        );
        server.finish();

        // A zero-size rect degrades to the bare restore.
        let (server, requests) = reply_once(|| r#"{"success":true}"#.to_string());
        let kit = Kit::at(server.path()).unwrap();
        kit.genie_restore(7, Some(&genie_target("zen", 0, 0, 0, 0)))
            .unwrap();
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "genie restore 7"
        );
        server.finish();
    }

    #[test]
    fn genie_restore_rejects_zero_id_before_connecting() {
        let missing = socket_path();
        let kit = Kit::at(missing).unwrap();
        let err = kit.genie_restore(0, None).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("greater than 0"), "{err}");
    }

    #[test]
    fn watch_genie_skips_non_done_events_and_reports_done() {
        let (request_tx, requests) = mpsc::channel();
        let (gate_tx, gate_rx) = mpsc::channel();
        let server = FixtureServer::spawn(move |mut stream| {
            let request = read_request_line(&mut stream);
            let _ = request_tx.send(request);
            stream
                .write_all(
                    b"changed\n{\"event\":\"started\",\"id\":42}\nchanged\n{\"event\":\"done\",\"id\":42,\"appid\":\"zen\",\"restore\":true}\nchanged\n{\"event\":\"done\",\"id\":43,\"appid\":\"org.other\",\"restore\":false}\n",
                )
                .unwrap();
            stream.flush().unwrap();
            gate_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        });

        let kit = Kit::at(server.path()).unwrap();
        let mut watch = kit.watch_genie().unwrap();
        assert_eq!(
            watch.next_done().unwrap(),
            Some(GenieDone {
                id: 42,
                app_id: "zen".into(),
                restore: true,
            })
        );
        // The second completion was coalesced in the same read.
        assert_eq!(
            watch.next_done().unwrap(),
            Some(GenieDone {
                id: 43,
                app_id: "org.other".into(),
                restore: false,
            })
        );
        // Nothing left: the absolute deadline expires cleanly.
        assert_eq!(watch.next_done().unwrap(), None);
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(2)).unwrap(),
            "watch genie"
        );
        gate_tx.send(()).unwrap();
        drop(watch);
        server.finish();
    }

    #[test]
    fn watch_genie_rejects_error_objects_and_malformed_done() {
        let (gate_tx, gate_rx) = mpsc::channel();
        let server = FixtureServer::spawn(move |mut stream| {
            let _request = read_request_line(&mut stream);
            write_response_line(&mut stream, r#"{"error":"genie watch unavailable"}"#);
            gate_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        });
        let kit = Kit::at(server.path()).unwrap();
        let mut watch = kit.watch_genie().unwrap();
        let err = watch.next_done().unwrap_err();
        assert!(err.to_string().contains("genie watch unavailable"), "{err}");
        gate_tx.send(()).unwrap();
        drop(watch);
        server.finish();

        let (gate_tx, gate_rx) = mpsc::channel();
        let server = FixtureServer::spawn(move |mut stream| {
            let _request = read_request_line(&mut stream);
            write_response_line(&mut stream, r#"{"event":"done","appid":"zen"}"#);
            gate_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        });
        let kit = Kit::at(server.path()).unwrap();
        let mut watch = kit.watch_genie().unwrap();
        let err = watch.next_done().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
        gate_tx.send(()).unwrap();
        drop(watch);
        server.finish();
    }

    #[test]
    fn blur_parses_live_fields_and_defaults_missing_noise() {
        let server = FixtureServer::spawn(|mut stream| {
            let req = read_request_line(&mut stream);
            assert_eq!(req, "get blur");
            write_response_line(
                &mut stream,
                r#"{"enabled":true,"passes":4,"radius":2.5,"xray":false,"downsample":true,"layers":false,"layer_xray":false,"noise":0.06,"noise_mono":false}"#,
            );
        });
        let kit = Kit::at(server.path()).unwrap();
        let live = kit.blur().unwrap();
        server.finish();
        assert_eq!(
            live,
            KitBlurSettings {
                enabled: true,
                passes: 4,
                radius: 2.5,
                xray: false,
                downsample: true,
                layers: false,
                layer_xray: false,
                noise: 0.06,
                noise_mono: false,
            }
        );

        let fallback = blur_settings_from_value(&serde_json::json!({
            "enabled": false,
            "passes": 99,
            "radius": 0.1
        }));
        assert!(!fallback.enabled);
        assert_eq!(fallback.passes, 8);
        assert_eq!(fallback.radius, 0.5);
        assert_eq!(fallback.noise, 0.0);
        assert!(fallback.noise_mono);
        assert!(fallback.layers);
    }
}
