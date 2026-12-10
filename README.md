# FluxKV

[![CI](https://github.com/romangolubin/FluxKV/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/romangolubin/FluxKV/actions/workflows/ci.yml)

FluxKV is a compact C++17 in-memory key-value server for local applications and systems programming experiments. It serves multiple TCP clients with standalone Asio, supports per-key expiration, and restores an explicit disk snapshot at startup.

## Architecture

```mermaid
flowchart LR
    Client["CLI or TCP client"] --> TCP["Asio TCP server"]
    TCP --> Parser["Line protocol parser"]
    Parser --> Store["Thread-safe key-value store"]
    TCP --> Timer["TTL sweep timer"]
    Timer --> Store
    Store <-->|"SAVE / startup"| Disk["Snapshot file"]
```

Two I/O threads handle connections. Requests on the same connection are processed in order. The store synchronizes operations from different clients. Expired keys are invisible to commands and removed by an expiration sweep.

## Build and run

Requires CMake 3.24+, a C++17 compiler, and Internet access for the first configure. CMake downloads a pinned, hash-verified Asio archive.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release --parallel
ctest --test-dir build -C Release --output-on-failure --no-tests=error
./build/fluxkv_server
```

With Visual Studio, run `./build/Release/fluxkv_server.exe` and use the same directory for the CLI and benchmark. The server defaults to `127.0.0.1:7379` and `fluxkv.snapshot` in the current directory. Start it with `fluxkv_server [port [snapshot-path]]` to change those values. Port `0` asks the OS for an available port. Use Ctrl+C to stop the server. Run `SAVE` before stopping if you want to reload recent changes.

In another terminal, pass a command to `fluxkv_cli [--port PORT]`, or omit the command to read one command per line from stdin.

The following exchange was captured against a local server started with port `0`.

```console
$ ./build/fluxkv_cli --port 46443 PING
PONG
$ ./build/fluxkv_cli --port 46443 SET project "hello flux"
OK
$ ./build/fluxkv_cli --port 46443 GET project
VALUE hello flux
$ ./build/fluxkv_cli --port 46443 SAVE
OK
```

## Wire protocol

Send one ASCII command per line, terminated by LF or CRLF. Responses are LF-terminated. Command names are case insensitive. Keys are case sensitive and contain 1–128 printable non-space ASCII bytes. Use one space between tokens. After the second separator in `SET`, the value is the rest of the line, including spaces, and may be empty. Values contain up to 4,000 printable ASCII bytes.

| Request | Successful response |
|---|---|
| `PING` | `PONG` |
| `SET key value` | `OK`, replacing any value and removing its expiration |
| `GET key` | `VALUE <value>` or `NIL` |
| `DEL key` | `INT 1` if deleted, otherwise `INT 0` |
| `EXISTS key` | `INT 1` if present, otherwise `INT 0` |
| `EXPIRE key seconds` | `INT 1` if the key exists, otherwise `INT 0`. Use 0 for immediate expiration. Maximum 31,536,000 seconds. |
| `TTL key` | `INT <seconds>`, rounded up, or `INT -1` without expiration and `INT -2` when absent |
| `KEYS` | `KEYS` followed by up to 128 lexicographically ordered keys |
| `SAVE` | `OK` after writing the snapshot |
| `INFO` | `INFO keys=<count> bytes=<key-and-value-bytes>` |

Errors begin with `ERR `. Requests may arrive in chunks or be pipelined. A request over 4,096 bytes excluding its terminator closes the connection.

## Benchmark

Start a scratch server with `./build/fluxkv_server 7380 build/benchmark.snapshot`, then run `./build/fluxkv_bench 7380 4 10000` in another terminal. Each client warms up with 200 commands and then alternates `SET` of a 32-byte value and `GET` over one persistent loopback connection with one request in flight. The benchmark validates replies, measures request round trips, and removes its generated keys on success. Connection setup, warm-up, and cleanup are outside the measured interval.

Three local Release runs on Ubuntu 24.04 under WSL2 (kernel 6.18.58.1), GCC 13.3, Intel Core i5-12450H, 12 available logical CPUs, and two server I/O threads. Each run measured 40,000 commands.

| Run | Commands/s | p50 latency | p95 latency |
|---|---:|---:|---:|
| 1 | 15,968.61 | 230.05 µs | 371.55 µs |
| 2 | 14,581.92 | 242.06 µs | 425.12 µs |
| 3 | 14,326.04 | 236.66 µs | 439.21 µs |

`SAVE` and disk I/O are outside the benchmark workload.

## Limits

The server accepts up to 64 clients, 10,000 live keys, and 16 MiB of key and value data. The byte limit excludes container and connection overhead. Connections have no idle timeout. Use one server process per snapshot path. Snapshots contain expiration deadlines and restore live entries. Snapshot validation checks the file structure without a checksum. Durability is limited to the last successful `SAVE`; there is no transaction log or filesystem sync.

The executable listens on IPv4 loopback. The protocol is intended for trusted local clients and has no authentication or encryption.

[MIT License](LICENSE)
