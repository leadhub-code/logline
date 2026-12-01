Known issues and deliberate decisions
=====================================

This file lists problems we know about but have not fixed yet, and behaviour
that looks like a problem but is intentional. Code reviews should not report
these again; if one of them becomes worth fixing, move it into an issue or a
pull request and remove it from here.

Known issues
------------

### Tests

- **The e2e tests start the agent after a fixed `sleep(.1)`** instead of waiting
  until the server listens (`e2e_tests/tests/test_e2e.py`, `test_tls.py`). The
  agent retries the connection, so this has not caused failures, but on a very
  slow machine a test could still time out.

### CI

- **Two nearly identical test workflows.** `python-tests.yml` and
  `e2e-tests.yml` could be one workflow with a single summary job, so that
  branch protection requires one stable check instead of a check name per matrix
  entry.
- **The uv version in CI is not pinned.** `astral-sh/setup-uv` installs the
  latest uv, while the server image pins it (`server/Dockerfile`).
- **Tests run only on Linux.** The agent is meant to be OS independent, but there
  is no macOS job.
- **The Docker build has no layer cache** and rebuilds from scratch on every run.

### Server

- **Most protocol errors are not counted in the protocol error metric.** Only
  `offset_mismatch`, `bad_compression`, `bad_compressed_data`, `bad_frame`,
  `frame_too_large`, `frame_timeout`, `decompressed_too_large` and
  `http_request` are recorded; for example a wrong first command or a missing
  header field is only logged.
- **Compression methods differ in strictness.** An empty payload is accepted for
  gzip but rejected for lzma and zstd; trailing zero bytes are accepted for gzip
  only. Valid input from the agent (gzip) is not affected.

Deliberate decisions
--------------------

### Server limits

- **`max_connections` bounds file descriptors, not memory.** An authenticated
  client can have a frame of up to 16 MiB in flight per connection. Clients must
  authenticate with a token, so this is accepted.
- **A connection is counted against `max_connections` only after its TLS
  handshake.** The handshake is limited to 15 s (`ssl_handshake_timeout` in
  `server/logline_server/main.py`) instead.
- **A connection may stay idle between frames for any time**, because the agent
  sends data only when a log file grows. Only a frame that has started must
  arrive completely within 5 minutes (`frame_read_timeout`).
- **Memory used to decompress one frame is 2-3 times the 16 MiB limit**, because
  of the buffers of the file readers. It is bounded, which is what matters.
- **zstd uses the decoder's default window limit (128 MiB)**, the same bound as
  the lzma decoder memory limit (`lzma_memlimit` in
  `server/logline_server/util.py`); both decode everything that common
  compressors produce at their highest levels.
- **Data after the last lzma stream is an error**, unlike `lzma.decompress`,
  which ignores it. gzip and zstd reject it too, and no part of a payload is
  dropped silently.
- **A handshake that carries a data payload is rejected without a protocol error
  metric**, like the other invalid handshakes.
- **Deeply nested JSON metadata is a protocol error on Python versions that raise
  `RecursionError` for it, and is parsed on Python 3.14+.** Metadata is limited
  to 64 KiB either way.

### CI

- **The free-threaded Python 3.15t jobs run without the `otel` extra.** grpcio
  has no free-threaded wheels and its extension re-enables the GIL at import.
  The jobs turn the `RuntimeWarning` about a re-enabled GIL into an error.
- **Lint runs once, in a separate job**, not in every matrix job: ruff takes its
  target version from `requires-python`, not from the interpreter.
