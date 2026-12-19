# Sorana for Go

Build a voice agent in Go that receives transcripts and streams replies while Sorana handles speech recognition, playback and interruptions.

[Engine](https://github.com/drkr-io/sorana) · [Python client](https://github.com/drkr-io/sorana-client-python) · [Hermes plugin](https://github.com/drkr-io/sorana-hermes)

## Run the Echo agent

For a complete local call with fake speech providers and a fake caller, follow the [engine quickstart](https://github.com/drkr-io/sorana/blob/main/docs/quickstart.md). If you already have a daemon, use the steps below.

Use Go 1.26 or later. Clone the repositories side by side: the client's `go.mod` reads the generated `sorana.v1` types from `../sorana/api`.

```sh
git clone https://github.com/drkr-io/sorana.git
git clone https://github.com/drkr-io/sorana-client-go.git
cd sorana-client-go
go build ./...
```

Run [Echo](examples/echo/main.go) as a Unix user the daemon authorizes. Set `-socket` to the daemon's socket path. If `XDG_RUNTIME_DIR` is set, the path shown here is Echo's default.

```sh
go run ./examples/echo -socket "$XDG_RUNTIME_DIR/sorana/agent.sock" -state echo-state.json -v
```

Wait for `connected` in the JSON logs, then attach a call or ring the agent. **Echo accepts every incoming call.** It skips partial and blank transcripts and streams `You said: ` followed by the committed text, word by word. Look for `session`, `replied` and `response` in the logs. `-v` adds message types and saved sequence numbers, not conversation text.

Stop with Ctrl+C. Reuse the same `-state` file and identity to resume active sessions after a restart. The file's parent directory must exist. Without `-state`, Echo keeps its position only in memory.

For a remote daemon, `-addr` overrides `-socket`. Supply the client certificate, private key and CA bundle in PEM format for mutual TLS 1.3:

```sh
go run ./examples/echo -addr sorana.example.org:7443 \
  -cert agent.pem -key agent-key.pem -ca ca.pem
```

## Use the client in your own module

The module is `drkr.io/sorana-client-go`; its package name is `sorana`. The `drkr.io` import paths resolve, but the client and API modules don't have release tags yet. Go ignores `replace` directives in dependencies, so your main module needs **both** local replacements.

From `sorana-client-go`, create a third sibling directory. For an existing module, run just the `go mod edit` commands from its root and adjust the relative paths.

```sh
mkdir ../my-agent
cd ../my-agent
go mod init example.com/my-agent
go mod edit -replace=drkr.io/sorana-client-go=../sorana-client-go
go mod edit -replace=drkr.io/sorana/api=../sorana/api
```

Save this as `main.go`. It answers committed turns in calls attached to the daemon. Unlike Echo, it leaves `OnRing` unset, so it rejects incoming rings.

```go
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"

	sorana "drkr.io/sorana-client-go"
	soranav1 "drkr.io/sorana/api/sorana/v1"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	conn, err := sorana.DialUnix(os.Getenv("SORANA_SOCKET"))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	agent := &sorana.Agent{Conn: conn, OpenSession: openSession}
	if err := agent.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Print(err)
	}
}

func openSession(s *sorana.Session) sorana.SessionHandler {
	return sorana.SessionHandlerFunc(func(_ context.Context, m *soranav1.EngineMessage) {
		t := m.GetTurnTranscript()
		if !t.GetCommitted() || strings.TrimSpace(t.GetText()) == "" {
			return
		}
		w, err := s.StartResponse(sorana.ResponseOptions{TurnID: t.GetTurnId()})
		if err != nil {
			log.Print(err)
			return
		}
		if err := w.WriteText("You said: " + t.GetText()); err != nil {
			log.Print(err)
			_ = w.Cancel()
			return
		}
		if err := w.Done(); err != nil {
			log.Print(err)
		}
	})
}
```

Stop Echo before connecting as the same identity. Run `go mod tidy` **after** adding the imports so Go records both local dependencies.

```sh
go mod tidy
SORANA_SOCKET="$XDG_RUNTIME_DIR/sorana/agent.sock" go run .
```

## Agent and session lifecycle

- **Connect.** Use `DialUnix` locally or `LoadMTLS(certFile, keyFile, caFile)` and `DialMTLS(address, cfg)` remotely. Call `Agent.Run(ctx)` once. It multiplexes sessions over one `Agent.Connect` stream, advertises `resume` and reconnects after transient failures. Cancel `ctx` to stop, then close the connection. A newer connection for the same identity replaces the old one: the old `Run` returns `ErrReplaced` instead of reconnecting.
- **Observe.** `OnConnect` receives each `HelloAck`. `OnEvent` receives daemon-wide events such as `engine.health` and `provider.health`. Keep these callbacks brief; don't wait for stream replies inside them.
- **Handle a call.** `OpenSession` creates one handler per session per process. Each handler runs on its own goroutine and receives messages one at a time in sequence order. A long handler delays later messages for that call, including interruptions. The handler context ends when the session is gone or the agent stops.
- **Stream a reply.** Pass the turn ID to `StartResponse`, or omit it for an unsolicited response. `ResponseWriter` implements `io.Writer` and `io.StringWriter`. It buffers split UTF-8 characters and rejects invalid input. `Offset()` counts Unicode code points, not bytes. Expression offsets passed to `WriteText` are relative to that delta. `Done()` marks the text complete, not playback; watch `response.state` for playback progress. `Cancel()` can withdraw a response even after `Done()`.
- **End a call.** `Session.Hangup()` ends the call. On `session.state` ending, the client removes the session from the store but still delivers final response states on the current connection. `session_unknown` and `resume_rejected` errors discard the session immediately. If no end notification arrives, the next rejected resume clears the stale entry.

### Reconnects and restarts

The daemon keeps a bounded history for each session. On reconnect, the client requests messages after the last sequence number it received; queued messages still run locally. It deduplicates sequenced messages within the process. Sends between connections fail with `ErrNotConnected`. The engine cancels responses whose text was incomplete at disconnect, so don't retry their remaining deltas.

After a handler returns, the client saves the processed sequence number. The default `MemoryStore` survives reconnects only. To survive process restarts, assign a `NewFileStore(path)` result to `Agent.Store` or implement a concurrency-safe `Store`. Reconnect with the same identity and store: **the daemon ends sessions omitted from the resume list**. Restored sessions have `Session.Resumed() == true` and receive no new `session.started`.

A crash between acting on a message and saving its sequence number can cause redelivery. Make external effects idempotent, for example by keying them on session ID and nonzero sequence number. The store tracks delivery progress, not conversation history.

## Call control

**Incoming calls.** `OnRing` runs on a separate goroutine for each `call.ring`. Inspect `Ring.Call()` and call `Accept(language)` or `Reject()` unless `Done()` closes first. An empty language uses the daemon default. Acceptance opens a session through `OpenSession` when `session.started` arrives. `Done()` closes only if the ring ends without a session. `Ended()` reports `ring_timeout` or `call_ended` when available; rejection and connection loss leave it nil.

**Outbound calls.** Check `HelloAck` for `sorana.FeatureCallDial` (`call.dial`). From outside the connection callback, call `Agent.Dial(ctx, req)` with exactly one of `DialRequest.MatrixUser` or `MatrixRoom` (an allow-listed room). The client generates an idempotency key if omitted and reuses it on reconnect if the result hasn't arrived.

`Agent.Dial` waits for `call.dial_result`, not for an answer. `Dial.Wait(ctx)` returns the same session opened through `OpenSession`, a `*DialError` if the daemon didn't place the call, or a `*DialEndedError` if ringing ended unanswered. Inspect `State.GetReason()` for `ring_timeout`, `call_declined`, `agent_hangup`, `call_ended` or `membership_expired`. Canceling the wait doesn't hang up; use `Dial.Hangup()`.

**Externally managed calls.** `NewCallControl(conn)` exposes `Attach`, `Detach` and `UpdateKeys` to identities with the `call-control` scope. Connect the agent before calling `Attach`. Media keys travel only on this separate service, never on the agent stream.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for local checks and integration tests. Report vulnerabilities privately via [SECURITY.md](SECURITY.md).

## Licence

[Apache-2.0](LICENSE)
