// SPDX-License-Identifier: MIT
//! Private Unix-datagram IPC for Bwliss.

use std::env;
use std::ffi::{OsStr, OsString};
use std::fs::{self, OpenOptions};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::UnixDatagram;
use std::path::{Path, PathBuf};

const MAX_DATAGRAM: usize = 4096;
const MAX_MESSAGES_PER_DRAIN: usize = 256;
const MAX_PAGE_LEN: usize = 64;
const MAX_QUERY_LEN: usize = 256;
const MAX_SOCKET_PATH: usize = 107;
const RUNTIME_SUBDIR: &str = "bwliss";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    SettingsToggle,
    SettingsOpen,
    SettingsClose,
    SettingsShow(String),
    LauncherToggle,
    LauncherOpen,
    LauncherClose,
    LauncherClipboard,
    EmojiToggle,
    EmojiOpen,
    EmojiOpenTab(String),
    EmojiClose,
    WallpaperNext,
    WallpaperPrev,
    Screenshot,
    ScreenshotText,
    ScreenshotColor,
    ScreenshotRecord,
    FilesOpen,
    FilesClose,
    OverviewToggle,
    OverviewClose,
    SessionToggle,
    SessionOpen,
    SessionClose,
    SwitcherNext,
    SwitcherPrev,
    Lock,
    Unlock,
    ClockOpen(String),
    ClockClose,
    ClockToggle,
    NotificationsToggle,
    NotificationsOpen,
    NotificationsClose,
    ControlCentreOpen,
    /// Opens the control centre in its layout editor.
    ControlCentreStudio,
    /// Opens the launcher with this text already typed.
    LauncherQuery(String),
    OnboardingOpen,
}

impl Command {
    /// Encode a command into its canonical single-datagram representation.
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        match self {
            Command::SettingsToggle => Ok(b"settings toggle".to_vec()),
            Command::SettingsOpen => Ok(b"settings open".to_vec()),
            Command::SettingsClose => Ok(b"settings close".to_vec()),
            Command::SettingsShow(page) => {
                let bytes = page.as_bytes();
                if !valid_page(bytes) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid settings page name",
                    ));
                }
                let mut out = b"settings show ".to_vec();
                out.extend_from_slice(bytes);
                Ok(out)
            }
            Command::LauncherToggle => Ok(b"launcher toggle".to_vec()),
            Command::LauncherOpen => Ok(b"launcher open".to_vec()),
            Command::LauncherClose => Ok(b"launcher close".to_vec()),
            Command::LauncherClipboard => Ok(b"launcher clipboard".to_vec()),
            Command::EmojiToggle => Ok(b"emoji toggle".to_vec()),
            Command::EmojiOpen => Ok(b"emoji open".to_vec()),
            Command::EmojiOpenTab(tab) => {
                let bytes = tab.as_bytes();
                if !valid_page(bytes) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid emoji tab name",
                    ));
                }
                let mut out = b"emoji open ".to_vec();
                out.extend_from_slice(bytes);
                Ok(out)
            }
            Command::EmojiClose => Ok(b"emoji close".to_vec()),
            Command::WallpaperNext => Ok(b"wallpaper next".to_vec()),
            Command::WallpaperPrev => Ok(b"wallpaper prev".to_vec()),
            Command::Screenshot => Ok(b"screenshot".to_vec()),
            Command::ScreenshotText => Ok(b"screenshot text".to_vec()),
            Command::ScreenshotColor => Ok(b"screenshot color".to_vec()),
            Command::ScreenshotRecord => Ok(b"screenshot record".to_vec()),
            Command::FilesOpen => Ok(b"files open".to_vec()),
            Command::FilesClose => Ok(b"files close".to_vec()),
            Command::OverviewToggle => Ok(b"overview toggle".to_vec()),
            Command::OverviewClose => Ok(b"overview close".to_vec()),
            Command::SessionToggle => Ok(b"session toggle".to_vec()),
            Command::SessionOpen => Ok(b"session open".to_vec()),
            Command::SessionClose => Ok(b"session close".to_vec()),
            Command::SwitcherNext => Ok(b"switcher next".to_vec()),
            Command::SwitcherPrev => Ok(b"switcher prev".to_vec()),
            Command::Lock => Ok(b"lock".to_vec()),
            Command::Unlock => Ok(b"unlock".to_vec()),
            Command::ClockClose => Ok(b"clock close".to_vec()),
            Command::ClockToggle => Ok(b"clock toggle".to_vec()),
            Command::NotificationsToggle => Ok(b"notifications toggle".to_vec()),
            Command::NotificationsOpen => Ok(b"notifications open".to_vec()),
            Command::NotificationsClose => Ok(b"notifications close".to_vec()),
            Command::ControlCentreOpen => Ok(b"control-centre open".to_vec()),
            Command::ControlCentreStudio => Ok(b"control-centre studio".to_vec()),
            Command::OnboardingOpen => Ok(b"onboarding open".to_vec()),
            Command::LauncherQuery(query) => {
                if !valid_query(query) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid launcher query",
                    ));
                }
                Ok(format!("launcher query {query}").into_bytes())
            }
            Command::ClockOpen(tab) => {
                let bytes = tab.as_bytes();
                if !valid_page(bytes) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid clock tab name",
                    ));
                }
                let mut out = b"clock open ".to_vec();
                out.extend_from_slice(bytes);
                Ok(out)
            }
        }
    }
}

/// Parse a datagram as one exact canonical command. Anything else is rejected.
pub fn parse_command(bytes: &[u8]) -> Option<Command> {
    match bytes {
        b"settings toggle" => Some(Command::SettingsToggle),
        b"settings open" => Some(Command::SettingsOpen),
        b"settings close" => Some(Command::SettingsClose),
        b"launcher toggle" => Some(Command::LauncherToggle),
        b"launcher open" => Some(Command::LauncherOpen),
        b"launcher close" => Some(Command::LauncherClose),
        b"launcher clipboard" => Some(Command::LauncherClipboard),
        b"emoji toggle" => Some(Command::EmojiToggle),
        b"emoji open" => Some(Command::EmojiOpen),
        b"emoji close" => Some(Command::EmojiClose),
        b"wallpaper next" => Some(Command::WallpaperNext),
        b"wallpaper prev" => Some(Command::WallpaperPrev),
        b"screenshot" => Some(Command::Screenshot),
        b"screenshot text" => Some(Command::ScreenshotText),
        b"screenshot color" => Some(Command::ScreenshotColor),
        b"screenshot record" => Some(Command::ScreenshotRecord),
        b"files open" => Some(Command::FilesOpen),
        b"files close" => Some(Command::FilesClose),
        b"overview toggle" => Some(Command::OverviewToggle),
        b"overview close" => Some(Command::OverviewClose),
        b"session toggle" => Some(Command::SessionToggle),
        b"session open" => Some(Command::SessionOpen),
        b"session close" => Some(Command::SessionClose),
        b"switcher next" => Some(Command::SwitcherNext),
        b"switcher prev" => Some(Command::SwitcherPrev),
        b"lock" => Some(Command::Lock),
        b"unlock" => Some(Command::Unlock),
        b"clock close" => Some(Command::ClockClose),
        b"clock toggle" => Some(Command::ClockToggle),
        b"notifications toggle" => Some(Command::NotificationsToggle),
        b"notifications open" => Some(Command::NotificationsOpen),
        b"notifications close" => Some(Command::NotificationsClose),
        b"control-centre open" => Some(Command::ControlCentreOpen),
        b"control-centre studio" => Some(Command::ControlCentreStudio),
        b"onboarding open" => Some(Command::OnboardingOpen),
        _ => {
            if let Some(query) = bytes.strip_prefix(b"launcher query ") {
                let query = std::str::from_utf8(query).ok()?;
                return valid_query(query).then(|| Command::LauncherQuery(query.to_owned()));
            }
            if let Some(tab) = bytes.strip_prefix(b"clock open ") {
                if !valid_page(tab) {
                    return None;
                }
                let tab = std::str::from_utf8(tab).ok()?;
                return Some(Command::ClockOpen(tab.to_owned()));
            }
            if let Some(tab) = bytes.strip_prefix(b"emoji open ") {
                if !valid_page(tab) {
                    return None;
                }
                let tab = std::str::from_utf8(tab).ok()?;
                return Some(Command::EmojiOpenTab(tab.to_owned()));
            }
            let page = bytes.strip_prefix(b"settings show ")?;
            if !valid_page(page) {
                return None;
            }
            let page = std::str::from_utf8(page).ok()?;
            Some(Command::SettingsShow(page.to_owned()))
        }
    }
}

fn valid_query(query: &str) -> bool {
    !query.is_empty() && query.len() <= MAX_QUERY_LEN && !query.chars().any(char::is_control)
}

fn valid_page(bytes: &[u8]) -> bool {
    if bytes.is_empty() || bytes.len() > MAX_PAGE_LEN {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-' || *b == b'_')
}

pub struct Server {
    socket: UnixDatagram,
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl Server {
    pub fn bind_files() -> io::Result<Self> {
        Self::bind_in(&runtime_dir()?, &files_display())
    }

    /// Bind the socket of one shell part, for when the parts run separately.
    pub fn bind_part(part: &str) -> io::Result<Self> {
        Self::bind_in(&runtime_dir()?, &part_display(part))
    }

    /// Bind the display-specific IPC socket for this process's runtime dir.
    pub fn bind() -> io::Result<Self> {
        let runtime = runtime_dir()?;
        let display = display_name();
        Self::bind_in(&runtime, &display)
    }

    /// Receive all currently queued valid commands without blocking, up to a
    /// bounded number of datagrams. Invalid and empty datagrams count toward
    /// the bound so a flood cannot keep this call spinning.
    pub fn drain(&self) -> io::Result<Vec<Command>> {
        self.drain_with_limit(MAX_MESSAGES_PER_DRAIN)
    }

    fn drain_with_limit(&self, limit: usize) -> io::Result<Vec<Command>> {
        let mut commands = Vec::new();
        let mut buf = [0u8; MAX_DATAGRAM];
        let mut processed = 0usize;

        while processed < limit {
            match self.socket.recv_from(&mut buf) {
                Ok((len, _addr)) => {
                    processed += 1;
                    if len == 0 {
                        continue;
                    }
                    if let Some(command) = parse_command(&buf[..len]) {
                        commands.push(command);
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
        Ok(commands)
    }

    /// A second handle to the socket, for an event loop to wait on.
    pub fn try_clone_socket(&self) -> io::Result<UnixDatagram> {
        self.socket.try_clone()
    }

    /// The socket path this server is bound to.
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn bind_in(runtime: &Path, display: &OsStr) -> io::Result<Self> {
        validate_runtime_dir(runtime)?;
        let uid = effective_uid()?;
        ensure_private_dir(runtime, uid)?;
        let path = socket_path_in(runtime, display)?;
        let lock_path = path.with_extension("lock");
        let _guard = acquire_guard(&lock_path)?;

        for _ in 0..2 {
            match UnixDatagram::bind(&path) {
                Ok(socket) => {
                    let result = finish_bind(socket, &path);
                    return match result {
                        Ok(server) => Ok(server),
                        Err(err) => {
                            let _ = fs::remove_file(&path);
                            Err(err)
                        }
                    };
                }
                Err(err)
                    if matches!(
                        err.kind(),
                        io::ErrorKind::AlreadyExists | io::ErrorKind::AddrInUse
                    ) =>
                {
                    clear_existing_socket(&path, uid)?;
                }
                Err(err) => return Err(err),
            }
        }

        Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "another Bwliss instance owns the IPC socket",
        ))
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Only remove the path if it is still the socket we bound. If another
        // instance replaced it (or it is gone), leave it alone.
        if let Ok(md) = fs::symlink_metadata(&self.path) {
            if md.file_type().is_socket() && md.dev() == self.dev && md.ino() == self.ino {
                let _ = fs::remove_file(&self.path);
            }
        }
    }
}

fn finish_bind(socket: UnixDatagram, path: &Path) -> io::Result<Server> {
    socket.set_nonblocking(true)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    let md = fs::symlink_metadata(path)?;
    if !md.file_type().is_socket() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "IPC path is not a socket",
        ));
    }
    Ok(Server {
        socket,
        path: path.to_path_buf(),
        dev: md.dev(),
        ino: md.ino(),
    })
}

fn clear_existing_socket(path: &Path, uid: u32) -> io::Result<()> {
    let md = match fs::symlink_metadata(path) {
        Ok(md) => md,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };

    if !md.file_type().is_socket() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "IPC path exists and is not a socket; refusing to remove it",
        ));
    }
    if md.uid() != uid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "IPC socket is owned by another user; refusing to remove it",
        ));
    }

    if socket_is_live(path)? {
        return Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "another Bwliss instance owns the IPC socket",
        ));
    }

    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

/// Probe a datagram socket without speaking the command protocol. A zero-byte
/// datagram is ignored by a live server; a stale pathname returns ECONNREFUSED.
fn socket_is_live(path: &Path) -> io::Result<bool> {
    let probe = UnixDatagram::unbound()?;
    probe.set_nonblocking(true)?;

    match probe.connect(path) {
        Ok(()) => {}
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
            ) =>
        {
            return Ok(false)
        }
        // Cannot prove it is stale, so keep it.
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => return Ok(true),
        Err(err) => return Err(err),
    }

    match probe.send(&[]) {
        Ok(_) => Ok(true),
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
            ) =>
        {
            Ok(false)
        }
        Err(err) if err.kind() == io::ErrorKind::WouldBlock => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => Ok(true),
        Err(err) => Err(err),
    }
}

fn acquire_guard(lock_path: &Path) -> io::Result<fs::File> {
    use std::fs::TryLockError;

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(lock_path)?;

    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "another Bwliss instance is binding the IPC socket",
        )),
        Err(TryLockError::Error(err)) => Err(err),
    }
}

fn validate_runtime_dir(runtime: &Path) -> io::Result<()> {
    if !runtime.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "XDG_RUNTIME_DIR must be an absolute path",
        ));
    }
    let md = fs::symlink_metadata(runtime)?;
    if !md.file_type().is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "XDG_RUNTIME_DIR must be a real directory",
        ));
    }
    let uid = effective_uid()?;
    if md.uid() != uid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "XDG_RUNTIME_DIR is owned by another user",
        ));
    }
    // The runtime dir is per-user; refuse group/world writable directories.
    if md.mode() & 0o022 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "XDG_RUNTIME_DIR is writable by other users",
        ));
    }
    Ok(())
}

fn ensure_private_dir(runtime: &Path, uid: u32) -> io::Result<PathBuf> {
    let dir = runtime.join(RUNTIME_SUBDIR);
    match fs::DirBuilder::new().mode(0o700).create(&dir) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err),
    }
    validate_private_dir(runtime, uid)?;
    Ok(dir)
}

fn validate_private_dir(runtime: &Path, uid: u32) -> io::Result<PathBuf> {
    let dir = runtime.join(RUNTIME_SUBDIR);
    let md = fs::symlink_metadata(&dir)?;
    if !md.file_type().is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "runtime IPC path is not a private directory",
        ));
    }
    if md.uid() != uid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "runtime IPC directory is owned by another user",
        ));
    }
    if md.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "runtime IPC directory must not be accessible by other users",
        ));
    }
    Ok(dir)
}

fn effective_uid() -> io::Result<u32> {
    let status = fs::read_to_string("/proc/self/status")?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("Uid:") {
            let mut fields = rest.split_whitespace();
            let _real = fields.next();
            if let Some(effective) = fields.next() {
                return effective.parse::<u32>().map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "could not parse effective uid")
                });
            }
        }
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "could not determine effective uid",
    ))
}

fn runtime_dir() -> io::Result<PathBuf> {
    let value = env::var_os("XDG_RUNTIME_DIR")
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "XDG_RUNTIME_DIR is not set; cannot locate Bwliss IPC",
            )
        })?;
    let path = PathBuf::from(value);
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "XDG_RUNTIME_DIR must be an absolute path",
        ));
    }
    Ok(path)
}

fn display_name() -> OsString {
    env::var_os("WAYLAND_DISPLAY")
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| OsString::from("wayland-0"))
}

/// Path of the socket for this user and display.
pub fn socket_path() -> io::Result<PathBuf> {
    let runtime = runtime_dir()?;
    validate_runtime_dir(&runtime)?;
    socket_path_in(&runtime, &display_name())
}

fn socket_path_in(runtime: &Path, display: &OsStr) -> io::Result<PathBuf> {
    let runtime = normalize_absolute(runtime)?;
    let identity = display_identity(&runtime, display)?;
    let directory = runtime.join(RUNTIME_SUBDIR);
    let mut path = directory.join(socket_file_name(&identity));
    if path.as_os_str().as_bytes().len() > MAX_SOCKET_PATH {
        // Unix domain sockets cap the absolute path at 107 bytes. Long
        // private runtime directories still need working IPC for Files and
        // the shell, so fall back to a short hashed name in the same
        // namespace-preserving way as non-basename displays.
        let identity_bytes = match &identity {
            DisplayIdentity::Normal(bytes) | DisplayIdentity::Hashed(bytes) => bytes,
        };
        let mut hash: u64 = 0xcbf29ce484222325;
        for &b in identity_bytes {
            hash ^= u64::from(b);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        path = directory.join(format!("s-{hash:016x}.sock"));
    }
    if path.as_os_str().as_bytes().len() > MAX_SOCKET_PATH {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Bwliss IPC socket path is too long",
        ));
    }
    Ok(path)
}

enum DisplayIdentity {
    /// A simple basename directly inside this runtime directory.
    Normal(Vec<u8>),
    /// Any other path, identified by its normalized absolute path.
    Hashed(Vec<u8>),
}

fn display_identity(runtime: &Path, display: &OsStr) -> io::Result<DisplayIdentity> {
    let bytes = display.as_bytes();
    if bytes.is_empty() || bytes.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "WAYLAND_DISPLAY is not a valid path",
        ));
    }
    let display_path = Path::new(display);
    let joined = if display_path.is_absolute() {
        display_path.to_path_buf()
    } else {
        runtime.join(display_path)
    };
    let normalized = normalize_absolute(&joined)?;
    let normalized_bytes = normalized.as_os_str().as_bytes();
    if normalized_bytes.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "WAYLAND_DISPLAY resolved to an invalid path",
        ));
    }

    if normalized.parent() == Some(runtime) {
        if let Some(base) = normalized.file_name() {
            let base = base.as_bytes();
            if is_simple_name(base) {
                return Ok(DisplayIdentity::Normal(base.to_vec()));
            }
        }
    }
    Ok(DisplayIdentity::Hashed(normalized_bytes.to_vec()))
}

fn is_simple_name(bytes: &[u8]) -> bool {
    !bytes.is_empty()
        && bytes.len() <= 48
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'.' | b'-' | b'_'))
}

fn normalize_absolute(path: &Path) -> io::Result<PathBuf> {
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path must be absolute",
        ));
    }
    let mut out = PathBuf::from("/");
    for component in path.components() {
        match component {
            std::path::Component::RootDir | std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            std::path::Component::Normal(part) => out.push(part),
            std::path::Component::Prefix(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "unsupported path prefix",
                ));
            }
        }
    }
    if out.as_os_str().as_bytes().contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path contains a NUL byte",
        ));
    }
    Ok(out)
}

fn socket_file_name(identity: &DisplayIdentity) -> OsString {
    use std::os::unix::ffi::OsStringExt;

    match identity {
        DisplayIdentity::Normal(base) => {
            let mut name = b"n-".to_vec();
            name.extend_from_slice(base);
            name.extend_from_slice(b".sock");
            OsString::from_vec(name)
        }
        DisplayIdentity::Hashed(identity_bytes) => {
            let mut hash: u64 = 0xcbf29ce484222325;
            for &b in identity_bytes {
                hash ^= u64::from(b);
                hash = hash.wrapping_mul(0x100000001b3);
            }
            OsString::from(format!("h-{hash:016x}.sock"))
        }
    }
}

fn send_to_path(path: &Path, command: &Command) -> io::Result<()> {
    let wire = command.encode()?;
    let socket = UnixDatagram::unbound()?;
    socket.connect(path)?;
    let sent = socket.send(&wire)?;
    if sent != wire.len() {
        return Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "IPC datagram was not sent completely",
        ));
    }
    Ok(())
}

/// Send one command to the running Bwliss instance for this display.
pub fn send(command: &Command) -> io::Result<()> {
    let runtime = runtime_dir()?;
    send_to_display(&runtime, &display_name(), command)
}

fn files_display() -> std::ffi::OsString {
    let mut name = display_name();
    name.push(".bwliss-files");
    name
}

fn part_display(part: &str) -> OsString {
    let mut name = display_name();
    name.push(".part-");
    name.push(part);
    name
}

/// Send one command straight to a separately running shell part.
pub fn send_part(part: &str, command: &Command) -> io::Result<()> {
    send_to_display(&runtime_dir()?, &part_display(part), command)
}

/// A private file next to this display's socket that shell parts share.
pub fn shared_file(name: &str) -> io::Result<PathBuf> {
    Ok(socket_path()?.with_extension(name))
}

pub fn send_files(command: &Command) -> io::Result<()> {
    send_to_display(&runtime_dir()?, &files_display(), command)
}

fn send_to_display(runtime: &Path, display: &OsStr, command: &Command) -> io::Result<()> {
    validate_runtime_dir(runtime)?;
    let uid = effective_uid()?;
    validate_private_dir(runtime, uid)?;
    let path = socket_path_in(runtime, display)?;
    send_to_path(&path, command)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_DIR: AtomicU64 = AtomicU64::new(0);

    struct TempRuntime {
        path: PathBuf,
    }

    impl TempRuntime {
        fn new() -> Self {
            let seq = TEST_DIR.fetch_add(1, Ordering::Relaxed);
            let path =
                env::temp_dir().join(format!("bwliss-ipc-test-{}-{}", std::process::id(), seq));
            let _ = fs::remove_dir_all(&path);
            fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TempRuntime {
        fn drop(&mut self) {
            // Make sure a test that tightened permissions can still clean up.
            if let Ok(md) = fs::metadata(&self.path) {
                if md.is_dir() {
                    let _ = fs::set_permissions(&self.path, fs::Permissions::from_mode(0o700));
                }
            }
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn send_in(runtime: &Path, display: &OsStr, command: &Command) -> io::Result<()> {
        let path = socket_path_in(runtime, display)?;
        send_to_path(&path, command)
    }

    #[test]
    fn roundtrip_all_commands() {
        let rt = TempRuntime::new();
        let display = OsStr::new("wayland-test");
        let server = Server::bind_in(&rt.path, display).unwrap();

        let sent = [
            Command::SettingsToggle,
            Command::SettingsOpen,
            Command::SettingsClose,
            Command::SettingsShow("bar".to_owned()),
            Command::LauncherToggle,
            Command::LauncherOpen,
            Command::LauncherClose,
            Command::LauncherClipboard,
            Command::EmojiToggle,
            Command::EmojiOpen,
            Command::EmojiOpenTab("klipy".to_owned()),
            Command::EmojiOpenTab("tenor".to_owned()),
            Command::EmojiClose,
            Command::WallpaperNext,
            Command::WallpaperPrev,
            Command::Screenshot,
            Command::FilesOpen,
            Command::FilesClose,
            Command::OverviewToggle,
            Command::OverviewClose,
            Command::SessionToggle,
            Command::SessionOpen,
            Command::SessionClose,
            Command::SwitcherNext,
            Command::SwitcherPrev,
            Command::Lock,
            Command::Unlock,
            Command::NotificationsToggle,
            Command::NotificationsOpen,
            Command::NotificationsClose,
            Command::ControlCentreOpen,
            Command::ControlCentreStudio,
            Command::LauncherQuery(">theme été".to_owned()),
            Command::OnboardingOpen,
            Command::ClockToggle,
            Command::ClockClose,
            Command::ClockOpen("calendar".to_owned()),
        ];
        for command in &sent {
            send_in(&rt.path, display, command).unwrap();
        }

        let got = server.drain().unwrap();
        assert_eq!(got, sent);
        assert!(server.drain().unwrap().is_empty());
    }

    #[test]
    fn parse_rejects_noncanonical_and_bad_pages() {
        assert_eq!(
            parse_command(b"settings toggle"),
            Some(Command::SettingsToggle)
        );
        assert_eq!(
            parse_command(b"settings show notifications"),
            Some(Command::SettingsShow("notifications".to_owned()))
        );
        for bad in [
            &b""[..],
            &b"settings toggle\n"[..],
            &b" settings toggle"[..],
            &b"settings toggle "[..],
            &b"settings toggle extra"[..],
            &b"settings show"[..],
            &b"settings show "[..],
            &b"settings show Bar"[..],
            &b"settings show ../etc"[..],
            &b"settings show bar;rm"[..],
            &b"settings show bar extra"[..],
            &b"exec settings toggle"[..],
            &b"\0settings toggle"[..],
            &b"wallpaper previous"[..],
            &b"wallpaper next "[..],
            &b"wallpaper next extra"[..],
            &b"wallpaper Next"[..],
            &b"wallpaper"[..],
            &b"screenshot "[..],
            &b" screenshot"[..],
            &b"screenshot\n"[..],
            &b"screenshot extra"[..],
            &b"Screenshot"[..],
        ] {
            assert_eq!(parse_command(bad), None, "accepted {bad:?}");
        }
        let too_long = format!("settings show {}", "a".repeat(MAX_PAGE_LEN + 1));
        assert_eq!(parse_command(too_long.as_bytes()), None);
    }

    #[test]
    fn invalid_datagrams_are_ignored_not_fatal() {
        let rt = TempRuntime::new();
        let display = OsStr::new("wayland-invalid");
        let server = Server::bind_in(&rt.path, display).unwrap();
        let raw = UnixDatagram::unbound().unwrap();
        raw.connect(socket_path_in(&rt.path, display).unwrap())
            .unwrap();

        for bad in [
            &b"garbage"[..],
            &b"settings show ../x"[..],
            &b"settings toggle\n"[..],
        ] {
            raw.send(bad).unwrap();
        }
        // Empty probe datagram is ignored too.
        raw.send(&[]).unwrap();
        send_in(&rt.path, display, &Command::SettingsOpen).unwrap();

        assert_eq!(server.drain().unwrap(), vec![Command::SettingsOpen]);
    }

    #[test]
    fn live_socket_is_not_removed_by_second_bind() {
        let rt = TempRuntime::new();
        let display = OsStr::new("wayland-live");
        let first = Server::bind_in(&rt.path, display).unwrap();
        let path = first.path().to_path_buf();

        let second = Server::bind_in(&rt.path, display);
        assert!(second.is_err());
        assert!(path.exists());
        send_in(&rt.path, display, &Command::SettingsToggle).unwrap();
        assert_eq!(first.drain().unwrap(), vec![Command::SettingsToggle]);
    }

    #[test]
    fn stale_socket_is_replaced() {
        let rt = TempRuntime::new();
        let display = OsStr::new("wayland-stale");
        validate_runtime_dir(&rt.path).unwrap();
        ensure_private_dir(&rt.path, effective_uid().unwrap()).unwrap();
        let path = socket_path_in(&rt.path, display).unwrap();

        let stale = UnixDatagram::bind(&path).unwrap();
        drop(stale); // leaves the pathname behind
        assert!(path.exists());

        let server = Server::bind_in(&rt.path, display).unwrap();
        send_in(&rt.path, display, &Command::SettingsClose).unwrap();
        assert_eq!(server.drain().unwrap(), vec![Command::SettingsClose]);
    }

    #[test]
    fn non_socket_at_ipc_path_is_not_removed() {
        let rt = TempRuntime::new();
        let display = OsStr::new("wayland-file");
        validate_runtime_dir(&rt.path).unwrap();
        ensure_private_dir(&rt.path, effective_uid().unwrap()).unwrap();
        let path = socket_path_in(&rt.path, display).unwrap();
        fs::write(&path, b"not a socket").unwrap();

        let result = Server::bind_in(&rt.path, display);
        assert!(result.is_err());
        assert_eq!(fs::read(&path).unwrap(), b"not a socket");
    }

    #[test]
    fn displays_have_independent_sockets() {
        let rt = TempRuntime::new();
        let a = OsStr::new("kit-test-a");
        let b = OsStr::new("kit-test-b");
        let server_a = Server::bind_in(&rt.path, a).unwrap();
        let server_b = Server::bind_in(&rt.path, b).unwrap();
        assert_ne!(server_a.path(), server_b.path());

        send_in(&rt.path, a, &Command::SettingsOpen).unwrap();
        assert!(server_b.drain().unwrap().is_empty());
        assert_eq!(server_a.drain().unwrap(), vec![Command::SettingsOpen]);
    }

    #[test]
    fn weird_display_names_stay_inside_private_dir() {
        let rt = TempRuntime::new();
        let display = OsStr::new("../../outside/evil name");
        let server = Server::bind_in(&rt.path, display).unwrap();
        let parent = rt.path.join(RUNTIME_SUBDIR);
        assert_eq!(server.path().parent(), Some(parent.as_path()));
        assert!(!server.path().to_string_lossy().contains(".."));
    }

    #[test]
    fn drop_removes_own_socket_but_not_a_replacement() {
        let rt = TempRuntime::new();
        let display = OsStr::new("wayland-drop");
        let server = Server::bind_in(&rt.path, display).unwrap();
        let path = server.path().to_path_buf();
        drop(server);
        assert!(!path.exists());

        // A server dropped after its path was replaced leaves the replacement.
        let first = Server::bind_in(&rt.path, display).unwrap();
        let path = first.path().to_path_buf();
        fs::remove_file(&path).unwrap();
        fs::write(&path, b"replacement").unwrap();
        drop(first);
        assert_eq!(fs::read(&path).unwrap(), b"replacement");
    }

    #[test]
    fn runtime_dir_must_be_absolute_owned_and_not_other_writable() {
        assert!(validate_runtime_dir(Path::new("relative")).is_err());
        assert!(validate_runtime_dir(Path::new("/nonexistent/bwliss-test-dir")).is_err());

        let rt = TempRuntime::new();
        fs::set_permissions(&rt.path, fs::Permissions::from_mode(0o777)).unwrap();
        assert!(validate_runtime_dir(&rt.path).is_err());
        fs::set_permissions(&rt.path, fs::Permissions::from_mode(0o700)).unwrap();
        validate_runtime_dir(&rt.path).unwrap();

        let link = rt.path.join("link-runtime");
        std::os::unix::fs::symlink(&rt.path, &link).unwrap();
        assert!(validate_runtime_dir(&link).is_err());
    }

    #[test]
    fn private_ipc_directory_must_stay_private() {
        let rt = TempRuntime::new();
        let dir = rt.path.join(RUNTIME_SUBDIR);
        fs::DirBuilder::new().mode(0o755).create(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();

        let display = OsStr::new("wayland-perm");
        assert!(Server::bind_in(&rt.path, display).is_err());
    }

    #[test]
    fn bounded_drain_counts_invalid_and_empty_datagrams() {
        let rt = TempRuntime::new();
        let display = OsStr::new("wayland-bound");
        let server = Server::bind_in(&rt.path, display).unwrap();
        let raw = UnixDatagram::unbound().unwrap();
        raw.connect(socket_path_in(&rt.path, display).unwrap())
            .unwrap();

        raw.send(b"bad-one").unwrap();
        raw.send(&[]).unwrap();
        raw.send(b"bad-three").unwrap();
        send_in(&rt.path, display, &Command::SettingsClose).unwrap();

        // The first call spends its whole bound on the three invalid/empty
        // datagrams and the valid one, leaving the later command untouched.
        let first = server.drain_with_limit(3).unwrap();
        assert!(first.is_empty());
        assert_eq!(server.drain().unwrap(), vec![Command::SettingsClose]);
    }

    #[test]
    fn absolute_runtime_display_matches_relative_basename() {
        let rt = TempRuntime::new();
        let relative = socket_path_in(&rt.path, OsStr::new("wayland-1")).unwrap();
        let absolute_display = rt.path.join("wayland-1");
        let absolute = socket_path_in(&rt.path, absolute_display.as_os_str()).unwrap();
        let dotted = socket_path_in(&rt.path, OsStr::new("./sub/../wayland-1")).unwrap();
        assert_eq!(relative, absolute);
        assert_eq!(relative, dotted);
        assert!(relative
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("n-"));
    }

    #[test]
    fn outside_directories_do_not_alias_same_basename() {
        let rt = TempRuntime::new();
        let runtime_basename = socket_path_in(&rt.path, OsStr::new("wayland-1")).unwrap();
        let outside_one = socket_path_in(&rt.path, OsStr::new("/tmp/other-a/wayland-1")).unwrap();
        let outside_two = socket_path_in(&rt.path, OsStr::new("/tmp/other-b/wayland-1")).unwrap();
        assert_ne!(runtime_basename, outside_one);
        assert_ne!(outside_one, outside_two);
        assert!(outside_one
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("h-"));
    }

    #[test]
    fn normal_and_hashed_namespaces_are_disjoint() {
        let rt = TempRuntime::new();
        let normal = socket_path_in(&rt.path, OsStr::new("wayland-1")).unwrap();
        let hashed = socket_path_in(&rt.path, OsStr::new("wayland 1")).unwrap();
        let normal_name = normal.file_name().unwrap().to_string_lossy().into_owned();
        let hashed_name = hashed.file_name().unwrap().to_string_lossy().into_owned();
        assert!(normal_name.starts_with("n-"));
        assert!(hashed_name.starts_with("h-"));
        // A simple display named like a hashed filename stays in the normal
        // namespace and cannot collide with the hashed socket.
        let tricky = socket_path_in(
            &rt.path,
            OsStr::new(hashed.file_name().unwrap().to_str().unwrap()),
        )
        .unwrap();
        assert_ne!(tricky, hashed);
        assert!(tricky
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("n-"));
    }

    #[test]
    fn malformed_display_paths_are_rejected() {
        use std::os::unix::ffi::OsStringExt;
        let rt = TempRuntime::new();
        let nul = OsString::from_vec(b"wayland\x001".to_vec());
        assert_eq!(
            socket_path_in(&rt.path, &nul).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            socket_path_in(&rt.path, OsStr::new("")).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        // Root and parent components normalize into safe hashed identities.
        assert!(socket_path_in(&rt.path, OsStr::new("/")).is_ok());
        assert!(socket_path_in(&rt.path, OsStr::new("../../outside")).is_ok());
    }

    #[test]
    fn lock_symlink_is_not_followed() {
        let rt = TempRuntime::new();
        let display = OsStr::new("wayland-locklink");
        let uid = effective_uid().unwrap();
        ensure_private_dir(&rt.path, uid).unwrap();
        let path = socket_path_in(&rt.path, display).unwrap();
        let lock_path = path.with_extension("lock");
        let victim = rt.path.join("victim");
        fs::write(&victim, b"unchanged").unwrap();
        std::os::unix::fs::symlink(&victim, &lock_path).unwrap();

        assert!(Server::bind_in(&rt.path, display).is_err());
        assert_eq!(fs::read(&victim).unwrap(), b"unchanged");
        assert!(!path.exists());
    }

    #[test]
    fn send_requires_private_ipc_directory() {
        let rt = TempRuntime::new();
        let display = OsStr::new("wayland-send");
        let server = Server::bind_in(&rt.path, display).unwrap();

        // Replace the private directory with a symlink to the live one.
        let target = rt.path.join("real-bwliss");
        fs::rename(rt.path.join(RUNTIME_SUBDIR), &target).unwrap();
        std::os::unix::fs::symlink(&target, rt.path.join(RUNTIME_SUBDIR)).unwrap();

        let err = send_to_display(&rt.path, display, &Command::SettingsToggle).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert!(server.drain().unwrap().is_empty());

        // Restore a real but permissive directory and check that too.
        fs::remove_file(rt.path.join(RUNTIME_SUBDIR)).unwrap();
        fs::rename(&target, rt.path.join(RUNTIME_SUBDIR)).unwrap();
        fs::set_permissions(
            rt.path.join(RUNTIME_SUBDIR),
            fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        let err = send_to_display(&rt.path, display, &Command::SettingsOpen).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert!(server.drain().unwrap().is_empty());
    }

    #[test]
    fn wallpaper_commands_encode_to_canonical_datagrams() {
        assert_eq!(Command::WallpaperNext.encode().unwrap(), b"wallpaper next");
        assert_eq!(Command::WallpaperPrev.encode().unwrap(), b"wallpaper prev");
        assert_eq!(Command::Screenshot.encode().unwrap(), b"screenshot");
        assert_eq!(
            parse_command(b"wallpaper next"),
            Some(Command::WallpaperNext)
        );
        assert_eq!(
            parse_command(b"wallpaper prev"),
            Some(Command::WallpaperPrev)
        );
        assert_eq!(parse_command(b"screenshot"), Some(Command::Screenshot));
    }

    #[test]
    fn page_encoding_validates_before_sending() {
        assert!(Command::SettingsShow("../x".to_owned()).encode().is_err());
        assert!(Command::SettingsShow(String::new()).encode().is_err());
        assert_eq!(
            Command::SettingsShow("kit-page_2".to_owned())
                .encode()
                .unwrap(),
            b"settings show kit-page_2"
        );
    }
}
