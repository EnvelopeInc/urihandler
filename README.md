# urihandler

`github.com/EnvelopeInc/urihandler` provides channel-based byte-stream handlers for regular files, named pipes (FIFOs), Unix-domain stream sockets, TCP, and UDP. It is a low-level transport library; it does not construct handlers from URI endpoints automatically. `ParseURI` checks the supported scheme and some scheme-specific fields, but does not open or test the endpoint.

## Installation

```sh
go get github.com/EnvelopeInc/urihandler
```

```go
import "github.com/EnvelopeInc/urihandler"
```

## Common API

`URIHandler` exposes `Open(context.Context)`, `GetDataChannel`, `GetEventsChannel`, `Close`, and `Status`. The context is observed differently by each transport; it does not necessarily interrupt a blocking system call. Use `Close` to release the handler's underlying resources.

Constructors take a mode (`Peer`, `Server`, or `Client`), a role (`Reader` or `Writer`), data and error channels, an address/path, and handler-specific options. See each constructor's signature below. A reader receives byte slices from the data channel; a writer consumes byte slices sent to that channel. Mode support is transport-specific: TCP and Unix sockets use `Server` or `Client`; file and UDP handlers use the role to choose reading or writing, and their mode is status metadata.

The caller supplies the channels. File and Unix-socket reader handlers close their data channel on `Close`; TCP handlers close it regardless of role, and TCP `Close` is not safe to call more than once. UDP does not close either supplied channel. Do not close a channel that a handler may still use. Error events are sent to the provided events channel when non-nil; use a receiver that can keep up, because sends can block.

Example: a UDP reader that closes its socket when the caller's context ends:

```go
package main

import (
	"context"
	"fmt"

	"github.com/EnvelopeInc/urihandler"
)

func serve(ctx context.Context) error {
	data := make(chan []byte, 16)
	events := make(chan error, 16)
	h := urihandler.NewUDPHandler(urihandler.Peer, urihandler.Reader,
		data, events, ":9000", 0, 0, nil, nil)
	if err := h.Open(ctx); err != nil {
		return err
	}
	defer h.Close()

	for {
		select {
		case chunk := <-data:
			fmt.Println(string(chunk))
		case err := <-events:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
```

## Handlers

- `NewFileHandler(mode, role, data, events, path, isFIFO, readTimeout, writeTimeout)` handles regular files and FIFOs. A regular-file reader polls at EOF so appended data can be observed. For FIFOs, an existing path is opened and unlinked by `Close`; if the path is missing, `Open` calls `Mkfifo` but does not open the created path as a file, so that creation path does not provide a working handler and may leave the FIFO behind. FIFO creation uses `syscall.Mkfifo` and is Unix-specific. An empty path does not implement stdin/stdout redirection.
- `NewSocketHandler(mode, role, data, events, path, readDeadline, writeDeadline)` handles Unix-domain stream sockets. `Server` listens and `Client` dials. The implementation enforces a hard-coded 108-byte path-length check and uses Unix-specific socket operations; the target OS may impose a different limit. An unsupported mode currently makes `Open` return nil without opening the handler.
- `NewTCPHandler(mode, role, data, events, address, readDeadline, writeDeadline)` uses `host:port` addresses. A server accepts connections and a client dials. A listener can serve multiple connections, with each connection handled concurrently. TCP is a byte stream, not a message-preserving protocol.
- `NewUDPHandler(mode, role, data, events, address, readDeadline, writeDeadline, sources, destinations)` listens for datagrams as a reader and sends each input datagram to configured destinations as a writer. An empty source filter allows all senders. Invalid source entries are ignored; invalid destination entries are printed to standard output and omitted. Datagrams retain packet boundaries, but delivery is not guaranteed; this is not a TCP-like stream. The `mode` argument is reported in status but does not select the reader/writer behavior.

Positive network deadline values set read/write deadlines, but behavior differs by transport: TCP and Unix-socket read timeouts may be retried, while UDP reports a read timeout and retries. They are not connection-establishment timeouts. The file `readTimeout` and `writeTimeout` options do not reliably enforce the configured durations: their timer checks use a nonblocking default branch before I/O and do not bound the operation. Context cancellation is not sufficient to interrupt every blocked operation (notably TCP/UDP reads and FIFO reads); call `Close` to close the underlying connection or file. Error-channel sends can also block if no receiver is ready.

## Implementation limitations to resolve before a stable release

- File read/write timeouts are not enforced, and automatic creation of a missing FIFO does not open it for I/O; `Close` also unlinks an existing FIFO path.
- TCP `Close` closes the data channel regardless of role and is not safe to call repeatedly. A TCP server's accept loop is not stopped by context cancellation alone; call `Close`.
- UDP error-channel sends can block, and closing a UDP reader does not close its data channel.
- `Status().IsOpen()` is not reliable for file, TCP, or Unix-socket handlers; it can report false while a handler or listener is open.
- File and UDP `Mode` values are not validated or used to select behavior; unsupported SocketHandler modes silently return success without opening.
- Unix-domain sockets and FIFO operations rely on Unix-specific system calls. The package currently does not build for Windows (`syscall.Mkfifo` is unavailable there), and the CI workflow tests Linux only.

## Validation

Run tests and static analysis with:

```sh
go test -race ./...
go vet ./...
```

See [CI](.github/workflows/ci.yml) and [RELEASING.md](RELEASING.md).

## License

MIT licensed; see [LICENSE](LICENSE).

## Project TODO

- [ ] Remove tribd/channels reliance.
- [ ] Configurable PCR to PTS/DTS gap control.
