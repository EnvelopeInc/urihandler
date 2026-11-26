# urihandler

Open a URI and exchange reusable byte buffers through channels. Urihandler owns
transport I/O, bounded admission, partial writes and cleanup; the application owns
its data format, processing graph and pool policy.

The Go library supports **regular files, FIFOs, TCP, Unix stream sockets and UDP**,
including TCP/Unix listeners, optional typed codecs and explicit UDP record packing.
It is independent of tribd, chaperone and any particular record or packet size.
Released under the [MIT License](LICENSE).

## Build and try

Module: `github.com/EnvelopeInc/urihandler`. Go 1.23+, Linux or macOS, standard
library only. [CI](.github/workflows/ci.yml) is configured to run vet and
race-enabled tests on Linux and macOS with Go 1.23 and the current stable Go
release.

Install the versioned API with `go get github.com/EnvelopeInc/urihandler@v0.1.0`.
This is not a drop-in replacement for the old constructor API; callers must
adopt the URI-opening API. See [RELEASE.md](RELEASE.md) for release notes.

```sh
go test -race -count=1 -timeout 30s ./...
go vet ./...
go test -run '^Example_fileTransfer$' -count=1 -v
```

[The runnable example](example_test.go) transfers a file using the same pooled
buffers from input to output.

## URI opening

```go
input, err := urihandler.OpenInput(ctx, "tcp://127.0.0.1:9000", options)
output, err := urihandler.OpenOutput(ctx, "udp://127.0.0.1:9001", options)
```

`OpenInput`/`OpenOutput` validate the URI and options, open the endpoint and start
I/O. Handle every returned error before using an endpoint. No caller-created
channels, scheme switches or transport-specific constructors are needed.

| URI | Input | Output |
| --- | --- | --- |
| `file:///absolute/path` | Regular file, EOF by default | Exclusively create a new regular file by default |
| `fifo:///absolute/path` | Open a named pipe; await a writer's data/EOF | Wait for a reader, observing the opening context |
| `tcp://host:port` | Connect and read | Connect and write |
| `unix:///absolute/path` | Connect and read | Connect and write |
| `udp://host:port` | Bind and receive datagrams | Connect a socket to that destination and send datagrams |

Use URI escaping for special characters. Relative paths, path authorities,
credentials, query strings, fragments and unsupported schemes are errors.
TCP/UDP require a host:port address (IPv6 uses brackets); input/listener port 0
requests an ephemeral port. `Addr()` returns a network endpoint's local address,
or nil for a file/FIFO. No URI implies encryption or authentication.

## Buffer custody and pools

```go
buffer := urihandler.NewBuffer(bytes, release)
err := output.Send(ctx, buffer)
```

A `Buffer` exposes `Data []byte` and an idempotent `Release()`. `NewBuffer` wraps
storage without copying its payload. Do not copy the handle or submit one lease
more than once. Multiple outputs sharing storage need separate leases backed by
reference counting, or separate copies; the first writer must not recycle bytes
another writer still uses.

- Before acceptance, the caller owns the lease. Failed `Send` leaves it there.
- Successful `Send` means **accepted into the queue**, not written or delivered.
  The caller must stop accessing that buffer. Acceptance remains unambiguous when
  cancellation races with admission.
- Urihandler releases an accepted buffer exactly once after its final use, or
  when queued work is abandoned. Send success is not permission to reuse it.
- Receiving from `Input.Data()` transfers a buffer to the consumer. The consumer
  releases it or transfers it to an output. Closing the input cannot reclaim
  already-delivered buffers; `Wait` does not depend on the consumer releasing them.

The caller may own all pools. `Allocator func(context.Context, int) (*Buffer,
error)` supplies a lease with at least the requested capacity. An allocator that
blocks must observe context. Release callbacks must return promptly, must not
panic and must not wait on the endpoint invoking them. The library cannot forcibly
stop arbitrary callbacks. A nil release action permits GC-managed storage.

The default input/codec allocator reuses byte storage through a local pool.
`Output.Acquire(ctx)` offers that allocator to callers too. No raw-buffer payload
copy is mandatory; kernel-level zero-copy is not promised. Pool retention and
application-held buffers are not capped by the endpoint queue limit.

## Admission, channels and shutdown

`Send(ctx, buffer)` is the convenient output interface: it waits for bounded
capacity, cancellation or termination and reports rejection without taking custody.
The queue limit is separate from one in-flight write. There is no silent dropping.

`Output.Channel()` optionally exposes an **unbuffered** channel. A successful
handoff transfers custody to its bridge, which may hold one additional buffer
while waiting for queue capacity. It cannot return validation errors: invalid
items terminate the endpoint, release accepted leases and appear in `Wait`.
Producers must select on their context and `Done()` to avoid indefinite sends.
Stop/join producers before `Close`; only a producer coordinator may close the
submission channel, which also requests graceful completion. Urihandler never
closes this writable channel underneath producers. Prefer `Send` for concurrent
admission/closure and operation-level errors.

Both endpoint types provide:

```go
Close() error                 // request normal completion; does not wait
Cancel()                      // request abort; does not wait
Done() <-chan struct{}        // endpoint-owned cleanup has finished
Wait(context.Context) error   // wait for cleanup and obtain its outcome
```

Output `Close` stops admission and drains accepted work before closing resources.
Input `Close` stops further reading normally. Cancellation abandons queued work,
closes handles to interrupt I/O where supported and releases in-flight storage
only after the operation stops using it. It cannot retract transmitted bytes,
roll back files or reclaim consumer-owned buffers. No hard termination guarantee
is made for an operation stuck in the OS or a misbehaving callback.

The opening context governs endpoint lifetime. A `Send` or `Wait` context governs
only that call. Lifecycle calls may be repeated/concurrently invoked. Completed
cleanup wins over an already-expired waiting context. Errors are returned, never
printed instead of being reported. EOF needs no sentinel or magic buffer.

## Transport policies and options

Zero-valued `Options` uses 16 output slots, 64 KiB maximum buffers and a 10 ms local
poll interval. Slots must be 1–1024; maximum item/read size 1 byte–1 MiB; their
product at most 64 MiB. Nil items and oversized sends fail before queue admission.
Input delivery is unbuffered. Buffers in concurrent caller/encoder operations,
the channel bridge and an optional packing buffer are outside the queue bound.

- **Files:** default exclusive creation preserves existing files and symlinks.
  `FileMode: Append` or `Truncate` explicitly permits the corresponding write to
  an existing file. New files use 0600, subject to umask; directories must exist.
  `Follow: true` keeps reading append operations on the same open descriptor,
  polling at `PollInterval`; it does not implement file rotation or truncation
  tracking. Closing a file is not a durable-storage/fsync guarantee.
- **FIFOs:** default requires an existing named pipe. `CreateFIFO: true` permits
  creation with 0600; a non-FIFO path is rejected. Input opening returns ready to
  wait for a writer; output opening waits for a reader and observes cancellation.
  EOF follows closure of all writers, including an empty writer session. Paths
  are never unlinked by the library, even if it created them. FIFO readiness uses
  the platform's `select` descriptor limit and errors explicitly if exceeded.
- **TCP/Unix:** byte streams, not message-preserving transports. `DialTimeout`
  bounds connection establishment; `IOTimeout` sets each network read/write
  deadline. Zero leaves the opening context/explicit cancellation in control.
  Errors terminate the endpoint; no automatic reconnect or application retry.
- **UDP:** each normal submission is one datagram, including an empty submission;
  each input lease is one received datagram. Input truncation is a terminal
  `ErrDatagramTruncated`, not a partial successful delivery. Outgoing records are
  capped at 65,507 bytes and the configured maximum. Input accepts any sender;
  routing, access policy and sender-aware protocols are application concerns.

`Follow` and nondefault `FileMode` are file-only/direction-specific; `CreateFIFO`
is FIFO-only; packing is UDP-output-only. Incompatible combinations fail. Network
options have no effect on file I/O. `PollInterval` is for follow/FIFO readiness.

### Listeners and accepted connections

```go
listener, err := urihandler.Listen(ctx, "tcp://127.0.0.1:9000", options)
input, err := listener.AcceptInput(acceptCtx)
// Or AcceptOutput for the next connection, when serving outgoing bytes.
```

`Listen` supports TCP and Unix sockets. Each accepted connection becomes its own
input **or** output endpoint; connections are never mixed or moved to new ports.
This directional API does not expose a combined full-duplex handle. The listener
stays on its original address; `Addr()` exposes an ephemeral assigned address.

The accept context controls waiting, not the returned endpoint's lifetime.
Accepted endpoints inherit the listener's original parent context. Listener
`Close` stops accepting and cleans up undelivered connections, but returned
endpoints remain caller-owned and usable. `Done`/`Wait` observe listener cleanup.
Unix socket paths are not overwritten or automatically unlinked; the creator
must arrange path cleanup after shutdown.

## Optional typed codecs and framing

Caller-owned types and pools remain outside the transport library:

```go
type EncodeFunc[T any] func(dst []byte, value *T) (n int, err error)
type DecodeFunc[T any] func(value *T, src []byte) error
type Framing struct {
    FixedSize    int
    LengthPrefix bool // four-byte big-endian payload length
}
// NewEncoder(output, encode, framing); NewDecoder(input, decode, framing)
```

`Encoder.Send(ctx, value)` borrows the typed value only during the synchronous
call, encodes into an acquired byte buffer and queues that buffer. On return the
caller may immediately recycle the typed object, whether send succeeded or failed.
Failed encoding/admission releases adapter-acquired byte buffers.

`Decoder.Receive(ctx, destination)` fills a caller-owned object synchronously.
The callback borrows encoded storage; it must copy any fields that must outlive
the callback into caller-owned storage. For a retained zero-copy view, use the
raw input channel and explicitly retain/release its buffer instead of using the
borrowing decoder API. `Decoder.Close` releases partially consumed storage but
does not close its input. Each decoder has one consumer; callbacks must be safe
for the caller's chosen encoder concurrency.

Streams require fixed-size records or length prefixes. Decoding handles records
split across reads and multiple records in one read, rejects oversized/incomplete
records, and never treats a TCP read as a message. Transport/framing/cancellation
errors are terminal for that decoder; partial records cannot silently resume as a
new record. Callback errors consume that record and are returned to the caller.
Unframed UDP treats one datagram as one record; framed UDP can contain several
whole records, but a record never spans datagrams. Encoders do not infer arbitrary
Go struct layouts or wire formats.

### Explicit UDP packing

Set `DatagramPayloadSize` plus a positive `FlushInterval` to pack whole submitted
records. The budget cannot exceed the configured maximum or 65,507 bytes. A full
batch flushes immediately; a partial batch flushes at the interval measured from
its first record, or on graceful close. Empty records remain empty datagrams.
An oversized record is rejected, never split. Typed packing requires declared
framing; raw packed records must be interpretable by the receiving application.

Packing explicitly copies records into pooled contiguous datagram storage and
may release the original record buffers once copied. The packed buffer remains
owned until I/O stops using it. Packing has a throughput/latency tradeoff; its
budget is caller-selected, not an automatic path-MTU discovery or delivery promise.
Nothing is hard-coded to MPEG, 188 bytes, or seven records per datagram.

## Scope and decisions

Application framing beyond the declared record formats, media parsing, routing,
scheduling, bitrate control, fan-out policy, authentication/encryption and durable
or exactly-once delivery protocols are outside this library. No hidden retries,
message merging, reconnects or silent successful data loss are introduced.
Run deployment-specific checks for your workloads and network conditions.
