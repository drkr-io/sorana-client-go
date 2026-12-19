package sorana_test

import (
	"context"
	"errors"
	"testing"
	"time"

	sorana "drkr.io/sorana-client-go"
	soranav1 "drkr.io/sorana/api/sorana/v1"
)

func dialResult(session, key string, outcome soranav1.CallDialOutcome, msg string) *soranav1.EngineMessage {
	return &soranav1.EngineMessage{SessionId: session, Payload: &soranav1.EngineMessage_CallDialResult{CallDialResult: &soranav1.CallDialResult{
		IdempotencyKey: key, Outcome: outcome, Message: msg,
	}}}
}

// dialAsync runs Agent.Dial and delivers its outcome.
func dialAsync(a *sorana.Agent, req sorana.DialRequest) chan dialOutcome {
	ch := make(chan dialOutcome, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		d, err := a.Dial(ctx, req)
		ch <- dialOutcome{d, err}
	}()
	return ch
}

type dialOutcome struct {
	d   *sorana.Dial
	err error
}

func waitCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// A ringing dial resolves to its Session, opened with OpenSession, once
// session.started arrives.
func TestDialAnswered(t *testing.T) {
	e, conn := startFake(t)
	rec := newRecorder()
	a := &sorana.Agent{Conn: conn, OpenSession: rec.open}
	runAgent(t, a)
	c := e.next(t)

	out := dialAsync(a, sorana.DialRequest{IdempotencyKey: "k1", MatrixUser: "@bob:example.org", Language: "sk"})
	m := c.recv(t).GetCallDial()
	if m.GetIdempotencyKey() != "k1" || m.GetMatrixUser() != "@bob:example.org" || m.GetLanguage() != "sk" {
		t.Fatalf("call.dial %v, want k1 to @bob in sk", m)
	}
	c.out <- dialResult("s1", "k1", soranav1.CallDialOutcome_CALL_DIAL_OUTCOME_RINGING, "")
	o := <-out
	if o.err != nil {
		t.Fatal(o.err)
	}
	if o.d.SessionID() != "s1" || o.d.Result().GetOutcome() != soranav1.CallDialOutcome_CALL_DIAL_OUTCOME_RINGING {
		t.Fatalf("dial %s %v, want s1 ringing", o.d.SessionID(), o.d.Result())
	}
	c.out <- &soranav1.EngineMessage{SessionId: "s1", Seq: 1, Payload: &soranav1.EngineMessage_SessionStarted{SessionStarted: &soranav1.SessionStarted{}}}
	s, err := o.d.Wait(waitCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	if s.ID() != "s1" {
		t.Errorf("dial resolved to session %s, want s1", s.ID())
	}
	if m := rec.wait(t, 1)[0]; m.GetSessionStarted() == nil {
		t.Errorf("handler got %v, want session.started", m)
	}
}

// A dial the daemon does not place resolves at once with a DialError, and
// an empty key is generated.
func TestDialRefused(t *testing.T) {
	e, conn := startFake(t)
	a := &sorana.Agent{Conn: conn, OpenSession: newRecorder().open}
	runAgent(t, a)
	c := e.next(t)

	out := dialAsync(a, sorana.DialRequest{MatrixRoom: "!room:example.org"})
	m := c.recv(t).GetCallDial()
	if m.GetIdempotencyKey() == "" || m.GetMatrixRoom() != "!room:example.org" {
		t.Fatalf("call.dial %v, want a generated key and the room", m)
	}
	c.out <- dialResult("", m.GetIdempotencyKey(), soranav1.CallDialOutcome_CALL_DIAL_OUTCOME_REFUSED, "not allow-listed")
	o := <-out
	if o.err != nil {
		t.Fatal(o.err)
	}
	if o.d.Key() != m.GetIdempotencyKey() {
		t.Errorf("Key() = %q, want %q", o.d.Key(), m.GetIdempotencyKey())
	}
	_, err := o.d.Wait(waitCtx(t))
	var de *sorana.DialError
	if !errors.As(err, &de) || de.Outcome != soranav1.CallDialOutcome_CALL_DIAL_OUTCOME_REFUSED || de.Message != "not allow-listed" {
		t.Errorf("Wait = %v, want a refused DialError", err)
	}
	if _, err := a.Dial(waitCtx(t), sorana.DialRequest{}); err == nil {
		t.Error("Dial without a destination succeeded")
	}
}

// Hanging up a ringing dial sends session.hangup for its Session; its
// ending resolves the dial with the reason and opens no Session.
func TestDialHangupWhileRinging(t *testing.T) {
	e, conn := startFake(t)
	rec := newRecorder()
	events := make(chan *soranav1.EngineMessage, 4)
	a := &sorana.Agent{Conn: conn, OpenSession: rec.open, OnEvent: func(m *soranav1.EngineMessage) { events <- m }}
	runAgent(t, a)
	c := e.next(t)

	out := dialAsync(a, sorana.DialRequest{IdempotencyKey: "k2", MatrixUser: "@bob:example.org"})
	c.recv(t)
	c.out <- dialResult("s2", "k2", soranav1.CallDialOutcome_CALL_DIAL_OUTCOME_RINGING, "")
	o := <-out
	if o.err != nil {
		t.Fatal(o.err)
	}
	if err := o.d.Hangup(); err != nil {
		t.Fatal(err)
	}
	if m := c.recv(t); m.GetSessionId() != "s2" || m.GetSessionHangup() == nil {
		t.Errorf("sent %v, want session.hangup for s2", m)
	}
	c.out <- endingMsg("s2", 0, soranav1.SessionStateReason_SESSION_STATE_REASON_AGENT_HANGUP)
	_, err := o.d.Wait(waitCtx(t))
	var ee *sorana.DialEndedError
	if !errors.As(err, &ee) || ee.State.GetReason() != soranav1.SessionStateReason_SESSION_STATE_REASON_AGENT_HANGUP {
		t.Errorf("Wait = %v, want ended with agent_hangup", err)
	}
	// The ending was the dial's, not an event, and opened no Session.
	c.out <- &soranav1.EngineMessage{Payload: &soranav1.EngineMessage_ProviderHealth{ProviderHealth: &soranav1.ProviderHealth{}}}
	if m := <-events; m.GetProviderHealth() == nil {
		t.Errorf("event %v, want provider.health", m)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.opened) != 0 {
		t.Errorf("opened %v, want none", rec.opened)
	}
}

// A dial whose connection drops before its result is sent again, under
// the same key, on the next connection.
func TestDialResentAfterReconnect(t *testing.T) {
	e, conn := startFake(t)
	a := &sorana.Agent{Conn: conn, OpenSession: newRecorder().open}
	runAgent(t, a)
	c := e.next(t)

	out := dialAsync(a, sorana.DialRequest{IdempotencyKey: "k3", MatrixUser: "@bob:example.org"})
	c.recv(t)
	close(c.end)
	c = e.next(t)
	if m := c.recv(t).GetCallDial(); m.GetIdempotencyKey() != "k3" {
		t.Fatalf("resent %v, want call.dial k3", m)
	}
	c.out <- dialResult("", "k3", soranav1.CallDialOutcome_CALL_DIAL_OUTCOME_ALREADY_IN_CALL, "busy")
	o := <-out
	if o.err != nil {
		t.Fatal(o.err)
	}
	if got := o.d.Result().GetOutcome(); got != soranav1.CallDialOutcome_CALL_DIAL_OUTCOME_ALREADY_IN_CALL {
		t.Errorf("outcome %v, want already_in_call", got)
	}
}

// Daemon-wide health events reach OnEvent.
func TestHealthEventsReachOnEvent(t *testing.T) {
	e, conn := startFake(t)
	events := make(chan *soranav1.EngineMessage, 4)
	runAgent(t, &sorana.Agent{Conn: conn, OpenSession: newRecorder().open, OnEvent: func(m *soranav1.EngineMessage) { events <- m }})
	c := e.next(t)
	c.out <- &soranav1.EngineMessage{Payload: &soranav1.EngineMessage_EngineHealth{EngineHealth: &soranav1.EngineHealth{}}}
	c.out <- &soranav1.EngineMessage{Payload: &soranav1.EngineMessage_ProviderHealth{ProviderHealth: &soranav1.ProviderHealth{Provider: "fake"}}}
	for _, ok := range []func(*soranav1.EngineMessage) bool{
		func(m *soranav1.EngineMessage) bool { return m.GetEngineHealth() != nil },
		func(m *soranav1.EngineMessage) bool { return m.GetProviderHealth().GetProvider() == "fake" },
	} {
		select {
		case m := <-events:
			if !ok(m) {
				t.Errorf("event %v out of order", m)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("no health event")
		}
	}
}
