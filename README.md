# sorana-client-go

The reference Go client for [Sorana](https://github.com/drkr-io/sorana), a real-time voice engine. Module `drkr.io/sorana-client-go`, package `sorana`.

It speaks the engine's `sorana.v1` protocol and provides:

- connection setup over the daemon's Unix socket (`DialUnix`) or over mutual TLS (`LoadMTLS`, `DialMTLS`; TLS 1.3 only);
- the Agent stream (`Agent`): one multiplexed `Agent.Connect` stream, with the `resume` feature announced in Hello;
- Session routing: each Session's messages reach its own `SessionHandler`, in seq order, on the Session's own goroutine;
- resume with `last_seq` across reconnects and Agent restarts, with pluggable persistence (`Store`; `FileStore` and `MemoryStore` included);
- a Response writer (`ResponseWriter`) that sends deltas at Unicode code-point offsets;
- incoming calls (`Agent.OnRing`, `Ring`): accept or reject a `call.ring`;
- outbound calls (`Agent.Dial`, `Dial`): place a `call.dial` and wait for its Session;
- a CallControl client (`CallControl`: Attach, Detach, UpdateKeys).

Protocol feature flags supported: `resume`.

## Building

The `drkr.io` vanity import paths are not served yet. Until they are, `go.mod` replaces `drkr.io/sorana/api` with a checkout of the engine repository next to this one:

```
git clone https://github.com/drkr-io/sorana
git clone https://github.com/drkr-io/sorana-client-go
cd sorana-client-go
go build ./...
```

A module that depends on this one needs the same `replace drkr.io/sorana/api => <path to sorana>/api` in its own `go.mod`, because Go ignores replace directives of dependencies.

## Usage

```go
conn, err := sorana.DialUnix(socketPath)
if err != nil { ... }
store, err := sorana.NewFileStore("agent-state.json")
if err != nil { ... }
agent := &sorana.Agent{
	Conn:  conn,
	Store: store,
	OpenSession: func(s *sorana.Session) sorana.SessionHandler {
		return sorana.SessionHandlerFunc(func(ctx context.Context, m *soranav1.EngineMessage) {
			t := m.GetTurnTranscript()
			if !t.GetCommitted() {
				return
			}
			w, err := s.StartResponse(sorana.ResponseOptions{TurnID: t.GetTurnId()})
			if err != nil { return }
			io.WriteString(w, "You said: "+t.GetText())
			w.Done()
		})
	},
}
err = agent.Run(ctx)
```

`examples/echo` is a complete Agent that answers every committed Turn with what the user said.

### Resume and delivery

The engine keeps a bounded ring of each Session's recent messages. On a new connection the Agent names every Session it tracks with the last seq it received, and the engine replays what came after. A Session the Agent does not name ends at once, so an Agent that restarts must resume from its `Store`; Sessions loaded from it are opened with `Session.Resumed()` true and see no `session.started`.

A message counts as processed once its handler returns; its seq is then saved. Within one process every message is handled exactly once, in seq order. Across a crash delivery is at least once: a message whose handler returned but whose seq was not yet saved is handled again after the restart.

A Session that reports `session.state` ending, as it does on Detach (`detached`), on `Session.Hangup` (`agent_hangup`) and when the call ends, is removed from the `Store` and is not resumed on the next connection; its handler still gets the terminal Response states that follow on the current one. A Session is forgotten at once when the engine reports it gone with `session.error` (`session_unknown` or `resume_rejected`). A Session that ends without either stays in the `Store` until the next connection's resume is rejected.

While the Agent is between connections, sends fail with `ErrNotConnected`. The engine cancels Responses whose text was not done when the connection dropped, so there is nothing to retry. When a newer connection of the same Principal replaces this one, `Run` returns `ErrReplaced` instead of reconnecting.

### Incoming calls

An incoming call, for example from the Matrix adapter, arrives as `call.ring`. `Agent.OnRing` gets each one as a `Ring` on its own goroutine and answers with `Accept(language)` or `Reject()`. An accepted call's Session opens through `OpenSession` once its `session.started` arrives. A ring that times out, or whose caller gives up, ends with `session.state` ending (seq 0, reason `ring_timeout` or `call_ended`): its `Done` closes and `Ended` holds the state; no Session is opened. Rings still pending when the connection drops end too, since the daemon rejects them. Without `OnRing`, every call is rejected.

### Outbound calls

`Agent.Dial` sends `call.dial` to a Matrix user or an allow-listed room and returns once `call.dial_result` arrives. An empty idempotency key is generated. A dial whose connection drops before its result is sent again on the next connection under the same key, which the daemon answers with the first dial's result. `Dial.Wait` resolves to the Session, opened through `OpenSession`, once the callee answers; to a `*DialError` when the daemon did not place the call (refused, already in a call, error); or to a `*DialEndedError` with the ending reason (`ring_timeout`, `call_declined`, `agent_hangup`, `call_ended`, `membership_expired`). `Dial.Hangup` while ringing sends `session.hangup` for the dialled Session. The daemon announces the `call.dial` feature (`FeatureCallDial`) in HelloAck only when it can dial.

Daemon-wide events, `engine.health` (sent right after HelloAck) and `provider.health`, reach `Agent.OnEvent`.

### Responses

`ResponseWriter` implements `io.Writer`: a multi-byte character split across writes is held back until it is complete, and invalid UTF-8 is refused. `WriteText` sends a delta with Expressions whose offsets are relative to that delta's text. `Offset` is the number of code points sent so far.

## Checks

```
scripts/check.sh
```

It runs gofmt, build, vet (also for darwin/arm64), golangci-lint and the tests under `-race`. The integration tests build the daemon from `../sorana` and run it with fake providers and the fake transport: the echo agent converses with a fake caller, and resumes its Session after being killed mid-call.

## Licence

Apache-2.0; see [LICENSE](LICENSE).
