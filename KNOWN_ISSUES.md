Known issues and deliberate decisions
=====================================

This file lists problems we know about but have not fixed yet, and behaviour
that looks like a problem but is intentional. Code reviews should not report
these again; if one of them becomes worth fixing, move it into an issue or a
pull request and remove it from here.

The closed pull request #12 has implementations of some of these (truncation
while tailing, releasing deleted paths, first-connect backoff with jitter,
the `mkdir` race, a configurable reply timeout and agent-side keepalive),
written against an older coordinator.

Known issues
------------

### Tests

- **The e2e tests start the agent after a fixed `sleep(.1)`** instead of waiting
  until the server listens (`e2e_tests/tests/test_e2e.py`, `test_tls.py`). If
  the server is not ready, the agent's first connection fails with a traceback
  in the test log and the agent tries again a second later, so this has not
  caused failures, but on a very slow machine a test could still time out.

### CI

- **Two separate test workflows.** `python-tests.yml` and `e2e-tests.yml` could
  be one workflow with a single summary job, so that
  branch protection requires one stable check instead of a check name per matrix
  entry.
- **The uv version in CI is not pinned.** `astral-sh/setup-uv` installs the
  latest uv, while the server image pins it (`server/Dockerfile`).
- **Tests run only on Linux.** The agent is meant to be OS independent, but there
  is no macOS job.
- **The Docker build has no layer cache** and rebuilds from scratch on every run.

### Agent

- **Rotation by truncating the file in place is not supported**, e.g.
  logrotate's `copytruncate`. The agent detects a rotation only by a new inode
  at the path, so after a truncation it keeps reading at its old offset: it
  ships nothing until the file grows past it again, and the content before that
  offset is lost. Docker's `json-file` driver is not affected: it always
  creates a new file. (When a segment starts, a server copy longer than the
  local file is recognized as a different file and sealed aside, so a
  truncation that happened while the agent was not running is handled.)
- **Resuming a segment compares only the first 50 bytes** (`prefix_length_bytes`
  in `agent/src/logline_agent/configuration.py`). When the server already holds a
  file under the live name, two different files that start with the same bytes
  look like the same file, so the agent appends to the old one instead of
  sealing it aside. This is most likely for repetitive sources whose segments
  start alike (e.g. health-check lines in Docker logs). A server copy shorter
  than 50 bytes is compared only over its length, so a short old segment whose
  bytes equal the start of the new file is taken as our copy; no bytes are
  lost, but the old segment is not kept separately. The same comparison decides,
  after a failed rename, whether the destination already holds our data, so a
  file that starts alike can be taken as the result of the rename; this
  includes a rename retried while adopting a rotated file at agent start, whose
  first attempt compares up to 16 MiB instead.
- **During a server outage, a new segment logs a traceback every second.** Its
  first connection is not retried with a backoff; the coordinator starts the
  segment again every second instead. No backoff in the agent has jitter, so
  after a server restart all agents reconnect at about the same moment. This happens at agent startup (for a
  path with rotated files to adopt, only after their adoption), and after a
  sealing segment gives up on a deleted file. While this repeats, the
  `shipping_delay` gauge stays at about a second, because every new segment
  starts its own clock, and `shipping_lag` reports the whole file, because no
  handshake has told the segment how much the server has.
- **A tailed file that is deleted without a rotation is kept open forever**,
  e.g. the `*-json.log` of a removed Docker container. The agent never stops
  watching a path it has once found, so the segment keeps the deleted file open
  (its disk space is not freed) and the path keeps counting in `files_watched`,
  until the agent restarts. Giving up on deleted files (see the deliberate
  decisions) applies only to files that cannot be shipped.
- **The agent waits up to 300 s for a server reply** (`socket_timeout` in
  `agent/src/logline_agent/client.py`, not configurable) and does not enable TCP
  keepalive, so a connection to a vanished server is noticed only when the
  agent sends and that timeout expires.
- **Adopting rotated files at agent start blocks the path until it is done.**
  With the server unreachable, the live file of that path is not shipped and new
  rotations are not noticed until the server is back (or the agent gives up on
  the rotated file once it is deleted). A server that answers but keeps failing
  the adoption is retried for about 4 minutes; then the agent gives the
  adoption up, and the old copy may end up as an orphan. The adopting segment reports no shipping
  lag or delay meanwhile. Adoption runs only at start: rotated files left
  behind later, e.g. when a sealing segment ends on an error, are not adopted
  until the agent restarts.
- **A rotation marker left over from an earlier rotation can be used for the
  next one**, because the agent takes any unconsumed `.lh-logrotate-waiting`
  name in the directory. Markers present when the agent starts are adopted or
  consumed, so this needs a marker that appears later without a rotation the
  agent sees.
  Sealing a segment under a name the server already holds overwrites that file
  (the server's rename replaces an existing destination). This happens even
  when the agent retries a failed rename after finding that the destination
  holds a different file.
- **A segment sealed by a waiting marker drains forever** if the matching
  `.lh-logrotate-compressed` or `.lh-logrotate-uploaded` name never appears
  (or is malformed); its file stays open on the agent. This includes segments
  adopted at agent start.

### Server

- **Two connections that create a new destination directory at the same time
  can race**: `mkdir` without `exist_ok` in `server/src/logline_server/main.py`
  fails for the slower one, which ends its connection with an error. The agent
  reconnects, so nothing is lost.
- **New destination directories are not fsynced into their parents.** The
  handshake creates `<hostname>` and `<mangled-directory>` without an fsync of
  the parent directory, so after a server crash the first segments in a new
  directory can lose their directory entry even though their rename was
  fsynced. A failed fsync on a rename is only logged, and the agent still gets
  `ok`.
- **Some protocol errors are not counted in the protocol error metric.** Only
  `offset_mismatch`, `bad_compression`, `bad_compressed_data`, `bad_frame`,
  `frame_too_large`, `frame_timeout`, `decompressed_too_large` and
  `http_request` are recorded. Errors found after a handshake has been parsed,
  such as a wrong first command, a missing header field or a handshake carrying
  a data payload, are only logged. Authentication failures and failed renames
  have metrics of their own.
- **A `zst` frame on a server without zstd support** (a Python 3.14+ build
  without `compression.zstd`) ends with a logged traceback instead of a protocol
  error, and is not counted. The server warns about the missing support at
  startup.
- **Compression methods differ in strictness.** An empty payload is accepted for
  gzip but rejected for lzma and zstd; trailing zero bytes are accepted for gzip
  only. Valid input from the agent (gzip) is not affected.

### Shutdown

- **On Python 3.11 (server) or 3.9 and 3.10 (agent) a connection can take the
  whole 5 s `shutdown_timeout` to close** on SIGTERM or SIGINT. Before Python
  3.12, `asyncio.wait_for` can lose a cancellation that arrives together with
  the result it waits for; the connection then waits for its next command or
  reply, until the timeout ends and `asyncio.run` cancels it again.
- **The agent's exit can wait for a DNS lookup.** `asyncio.run` waits for the
  threads of the default executor at exit, and resolving the server's host name
  runs there, so during a DNS outage the exit can take as long as the lookup.

Deliberate decisions
--------------------

### Agent

- **The agent retries a failed rename until it succeeds**, waiting 1 s at
  first and up to 30 s between later attempts. A rename the server keeps
  failing, e.g. because it cannot write to the destination directory, is
  therefore retried for as long as the file exists, and after a seal rename the
  new live segment waits for it as well. This is intentional: the data stays on
  the agent's disk, while giving up would leave the old segment under the live
  name and break the names of the rotated segments. Once the file is deleted,
  the rule below applies.
- **The agent gives up on a deleted file that it cannot ship** for
  `abandon_deleted_files_after_seconds` (2 hours by default), e.g. a rotated log
  that the rotation tool removed during a long server outage. Holding the file
  open would keep its disk space in use; giving up loses the part of the file
  the server does not have yet, which exists nowhere else any more. It is logged
  as an error and counted in the `logline.agent.segments_abandoned` metric.
  The time counts from the first failure in a row and resets whenever the
  server is known to work again. If the agent gives up while sealing, the old
  data stays under the live name on the server and the next segment seals it
  as `<name>.<time>.orphan`; if it gives up on the final rename, the segment
  keeps its `<name>.<iso_dt>` name without `<sha13>`.

### Server limits

- **`max_connections` bounds file descriptors, not memory.** An authenticated
  client can have a frame of up to 16 MiB in flight per connection. Clients must
  authenticate with a token, so this is accepted.
- **A connection is counted against `max_connections` only after its TLS
  handshake.** The handshake is limited to 15 s (`ssl_handshake_timeout` in
  `server/src/logline_server/main.py`) instead.
- **An authenticated connection may stay idle between frames for any time**,
  because the agent sends data only when a log file grows. The complete first
  frame must arrive within 30 s (`handshake_timeout`), and once the command line of a
  frame has arrived, the rest of the frame must arrive within 5 minutes
  (`frame_read_timeout`). Reading a command line has no timeout of its own, but
  it is limited to 64 KiB.
- **Decompressing one frame can use much more memory than the 16 MiB output
  limit**: the compressed input (up to 16 MiB), about two copies of the output,
  and for lzma and zstd up to 128 MiB of decoder state (see below). It is
  bounded, and decompression runs in the default thread pool, which limits how
  many frames are decompressed at once.
- **zstd uses the decoder's default window limit (128 MiB)**, the same bound as
  the lzma decoder memory limit (`lzma_memlimit` in
  `server/src/logline_server/util.py`); both decode everything that common
  compressors produce at their highest levels. Streams that need more, such as
  zstd `--long=28` and above or xz with a dictionary over about 128 MiB, are
  rejected.
- **Data after the last lzma stream is an error**, unlike `lzma.decompress`,
  which ignores it. gzip (apart from trailing zero bytes) and zstd reject it
  too, and no part of a payload is dropped silently.
- **Deeply nested JSON metadata is a protocol error on Python versions that raise
  `RecursionError` for it, and is parsed on Python 3.14+.** Metadata is limited
  to 64 KiB either way.

### CI

- **The free-threaded Python 3.15t jobs run without the `otel` extra.** grpcio
  has no free-threaded wheels and its extension re-enables the GIL at import.
  The jobs turn the `RuntimeWarning` about a re-enabled GIL into an error.
- **Lint runs once, in a separate job**, not in every matrix job: ruff takes its
  target version from `requires-python`, not from the interpreter.
