# bwliss-core

Shared, UI-free platform utilities for Bwliss applications:

- `ipc`: private Unix-datagram control protocol for the shell and the
  single-instance Files protocol.
- `kit`: pinned-path KitWM instance IPC client (workspaces, windows, capture
  helpers) with bounded reads and no socket scanning.
- `datetime`: civil date/time arithmetic used by filenames and widgets.

```sh
cargo test --offline
```
