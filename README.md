# Phlox

A Redis compatible in-memory server written in Go, built from scratch as a learning project. It speaks real Redis protocol (RESP2), so you can talk to it with `redis-cli` or any Redis client library.

Strings, lists, hashes, key-expiry, crash-safe persistence through an appendonly file. Only Go standard library, no dependencies are used.

> **Status** a learning and portfolio project, not a production software.

## Features
- **RESP2 Protocol:** handwritten parser and writer, with proper handling of piplined and split commands and of malformed input.
- **Concurrent:** one goroutine per connection, a mutex protected store.
- **Data Types:** strings, lists and hashes with `WRONGTYPE` errors like real Redis.
- **Key expiry:** Lazy (checked on access) plus background sweeper, with injectable clock for fast, deterministic tests.
- **Persistence:** Append-only file (AOF) with `always`, `everysec` and `no` fsync policies, startup replay, and repair of torn final record after a crash.
- **DOCKER:** a multi-stage `Dockerfile` and a Compose file.

## Quick Start

### Run from source

Requires Go (see `go.mod` for the version)

```bash
git clone https://github.com/mudithanda/Phlox
cd Phlox
go run . -addr :6380 -aof appendonly.aof -fsync everysec
```

Then from another terminal:

```bash
redis-cli -p 6380 
127.0.0.1:6380> SET greetings hello EX 60
OK
127.0.0.1:6380> RPUSH fruits apple banana mango
(integer) 3
127.0.0.1:6380> LRANGE fruits 0 -1
1) "apple"
2) "banana"
3) "mango"
127.0.0.1:6380> GET fruits
(error) WRONGTYPE Operations against a key holding the wrong kind value
```

### Run with Docker

```bash
docker compose up --build
```

The data file is kept in docker volume, so it survives restarts and container removal.

To run without Compose:

```bash
docker build -t phlox .
docker run --rm -p 6380:6380 -v phlox-data:/data phlox
```

### Flags

| Flag | Default | Meaning |
|------|---------|---------|
| `-addr` | `:6380` | Address to listen on |
| `-aof` | `appendonly.aof` | Append-only file path. Empty string turns persistence off |
| `-fsync` | `everysec` | `always`, `everysec` or `no` |

## Supported Commands
| Group | Commands |
|-------|----------|
| Connection | `PING`, `ECHO` |
| Strings | `SET` (with `EX` or `PXAT`), `GET`, `INCR` |
| Keys | `DEL`, `EXISTS`, `DBSIZE`, `TYPE` |
| Expiry | `EXPIRE`, `PEXPIREAT`, `TTL` |
| Lists | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE` |
| Hashes | `HSET`, `HGET`, `HDEL`, `HGETALL`, `HLEN` |

## How it works

```
client ──TCP──►  server.go            one goroutine per connection
                    │
                    ▼
               resp.go parser          bytes ──► command ["SET","k","v"]
                    │
                    ▼
        Server.exec  (execMu)          apply to the store, then append to
                    │                  the log, in one critical section
          ┌─────────┴─────────┐
          ▼                   ▼
    store.go              aof.go
    map + mutex           append record, fsync policy
    lazy + active expiry  replay on startup
```

Key design decisions

- **Tagged-union values:** An entry holds a kind (string, list or hash) plus one deadline. Every typed operations goes through one `lookup` function, so wrong type handling lives in single place.

- **Log order equals store order:** A single locks cover "apply the command" and "append to the log", so reply always rebuildes the same state. The reply is sent only after the append so client never sees `OK` for a write that was never logged.

-**Absolute deadlines in the log:** Relative times such as `EX 10` are rewritten to absolute ones (`PXAT <unix-ms>`), so reply gives same result whenever the log is read, `INCR` is logged as its resulting state.

- **Replay never expires keys:** A late record in log may move a deadline so expiry is switched off while log is loaded. For the same reason, commands that can create a key (`LPUSH`, `RPUSH`, `HSET`) log a `DEL key` first so recreated key never lands on stale leftover.

- **Crash Safety:** A torn final record is truncated on startup. Corruption in the middle of file is refused instead of being silently skipped.

- **Copy out of the lock:** Reads such as `LRANGE` and `HGETALL` return copies, never internal slice or map.

## Testing

```bash
go vet ./...
go test -race -count=1 ./...
```

- Table driven tests for every command's replies including error cases.
- Concurrency tests run under race detector.
- Fake clock makes all expiry tests instant and deterministic.
- A wrong type matrix: every command against every value type.
- Persistence tests: restart, replay a torn tail cut at every byte, a corrupt middle.
- During development I also ran mutation checks and compared replies with real `redis-server`.

## Limitations

- No AOF rewrite or compaction, so log grows forever.
- `LPUSH` is O(n) because slice is copied to prepend.
- `HGETALL` returns field sorted by name while real Redis keeps insertion order for small hashes.
- List and Hashes have no `LINSERT`, `LREM`, `BLPOP`, no sets or sorted sets.
- One global lock, no sharding, no pub/sub or transaction, no replication.
- Active expiry scans every key on each pass where real Redis samples a few.

## Project layout

| File | Purpose |
|------|---------|
| `main.go` | Flags, startup, shutdown |
| `server.go` | TCP server, connection handling, `exec` |
| `resp.go` | RESP parser and writer |
| `store.go` | Typed key-value store, expiry |
| `commands.go` | Command table and handlers |
| `aof.go` | Append-only file, replay |
| `*_test.go` | Tests |
| `Dockerfile`, `docker-compose.yml` | Containers |

## Learning path

This project was built in steps and each step lives on its own branch

1. `1_tcp-server-setup`: TCP server
2. `2_resp-parser`: RESP parser and writer, `PING`/`ECHO`
3. `3_kv-store-commands`: store, `SET`/`GET`/`DEL`/`EXISTS`/`DBSIZE`/`INCR`
4. `4_key-expiry`: `EXPIRE`, `TTL`, lazy and active expiry
5. `5_aof-persistence`: append-only file and replay
6. `6_data-types`: lists, hashes, `WRONGTYPE`, Docker

`main` has all steps merged.

## License

[MIT LICENSE](LICENSE)
