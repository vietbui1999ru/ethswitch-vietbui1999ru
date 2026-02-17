# Ethernet Switch — Concurrent Network Simulator in Go

A software implementation of an L2 Ethernet switch built entirely with Go channels — no mutexes, no `sync` package. Simulates store-and-forward packet switching with MAC address learning, broadcast handling, and best-effort delivery across full-duplex ports.

## S.T.A.R.

### Situation

Ethernet switches are foundational L2 network devices that improve upon hubs by intelligently forwarding frames only to the port connected to the destination, rather than broadcasting to all ports. Implementing one in software requires managing concurrent I/O across an arbitrary number of ports while maintaining a shared MAC address forwarding table — a classic concurrency challenge.

The constraint: **no mutexes or the `sync` package**. All synchronization must be achieved exclusively through Go channels, forcing a message-passing architecture over shared-memory concurrency.

### Task

Design and implement a fully concurrent Ethernet switch that:

- Parses and validates IEEE 802.3 Ethernet frames, including CRC32 checksum verification
- Maintains a MAC address learning table accessible concurrently by all ports
- Supports unicast forwarding, broadcast flooding, and unknown-destination flooding
- Operates non-blocking on every port — reading must never stall due to sending or processing
- Handles configurable send queue buffer sizes with graceful frame dropping on overflow
- Guarantees no deadlocks, race conditions, or livelocks under any workload
- Shuts down cleanly when all input readers reach EOF

### Action

**Architecture — Goroutine-per-concern model:**

Each port spawns three dedicated goroutines, creating a pipeline:

```
[Reader] → recvQueue → [Processor] → sendQueue → [Writer]
```

- **Reader goroutine** — continuously reads raw bytes from the port's `io.Reader`, parses IEEE 802.3 frames (`ReadFrame`), validates CRC32 checksums, and pushes valid frames into a receive channel. Invalid frames are silently dropped.
- **Processor goroutine** — consumes frames from the receive channel, learns source MAC addresses, and makes forwarding decisions (unicast to known port, flood to all ports for unknown/broadcast destinations). Uses non-blocking `select` on send queues to drop frames when buffers are full rather than blocking.
- **Writer goroutine** — drains the send queue and serializes frames back to the port's `io.Writer`.

**Concurrency model — channel-based MAC table:**

The MAC address forwarding table is owned by a single goroutine that processes `macRequest` messages over a channel. All port processors communicate with it through request/response channels, eliminating shared state entirely:

```
Processor → macRequest{op: "learn", mac, port} → MAC Table goroutine
Processor → macRequest{op: "lookup", mac, respChan} → MAC Table goroutine → macResponse
```

This serializes all table access without locks while keeping port processing fully concurrent.

**Frame handling:**

- `ReadFrame` — reads the 14-byte header (destination + source + length), variable-length payload (up to 1500 bytes), and 4-byte CRC32 FCS. Returns `nil, nil` for checksum mismatches to allow continued reading.
- `WriteFrame` — serializes a frame into the wire format with computed CRC32 appended.

**Shutdown orchestration — without `sync.WaitGroup`:**

Coordinated shutdown using dedicated `done` channels for each goroutine stage:

1. All readers finish (EOF) and close receive channels
2. All processors drain and exit
3. Send queues are closed, signaling writers to exit
4. All writers finish, ports are closed
5. Errors are drained and the first encountered error is returned

### Result

- Fully non-blocking switch supporting an arbitrary number of full-duplex ports
- Zero use of `sync` package — all concurrency managed through channels
- Deadlock-free and race-free under concurrent workloads (verified with `go test -race` and `go.uber.org/goleak`)
- Correct IEEE 802.3 frame parsing with CRC32 validation
- Graceful best-effort delivery: frames are dropped rather than blocking when send queues overflow

## Review

### What went well

- **Channel-as-service pattern** — Wrapping the MAC table in a single goroutine with a request channel created a clean, lock-free concurrency model. Every "shared state" problem reduced to message passing.
- **Pipeline decomposition** — Splitting each port into read/process/write goroutines decoupled I/O from logic, making the non-blocking requirement straightforward to satisfy.
- **Non-blocking sends with `select/default`** — Implementing best-effort delivery with `select { case sq <- frame: default: }` kept the design simple while preventing any single slow port from stalling the switch.

### Challenges and lessons learned

- **Shutdown ordering matters** — Closing channels in the wrong order caused panics (writing to closed channels) or deadlocks (goroutines waiting on channels that would never close). The staged shutdown — readers first, then processors, then writers — was essential.
- **Replacing `sync.WaitGroup` with channels** — Using buffered `done` channels to coordinate goroutine completion was less ergonomic but deepened understanding of how synchronization primitives can be built from channels.
- **`nil, nil` return for invalid frames** — Designing `ReadFrame` to return `nil` frame with `nil` error for checksum failures (rather than an error) was a key design choice. It signals "frame was invalid but reading can continue" without mixing validation failures into the error path.

### Technologies

Go 1.23 | Channels | Goroutines | IEEE 802.3 | CRC32 | `encoding/binary` | `io.Reader/Writer`
