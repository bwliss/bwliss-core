// SPDX-License-Identifier: LicenseRef-Unknown
//! Shared Bwliss desktop platform helpers: private Unix-datagram IPC, the
//! KitWM instance IPC client and civil date/time arithmetic. Kept free of
//! UI/rendering dependencies so shell, Files, Configure System and Screenshot
//! can depend on the same protocol definitions without circular app deps.

pub mod datetime;
pub mod ipc;
pub mod kit;

pub use datetime::DateTime;
pub use ipc::{Command, Server};
pub use kit::Kit;
