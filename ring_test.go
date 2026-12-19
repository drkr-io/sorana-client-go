package sorana_test

import (
	"context"
	"errors"
	"testing"
	"time"

	sorana "drkr.io/sorana-client-go"
	soranav1 "drkr.io/sorana/api/sorana/v1"
)

func callRing(id, caller string) *soranav1.EngineMessage {
	return &soranav1.EngineMessage{SessionId: id, Payload: &soranav1.EngineMessage_CallRing{CallRing: &soranav1.CallRing{
		Caller: caller, Metadata: map[string]string{"room": "r"}, TimeoutMs: 30000,
	}}}
}

func endingMsg(id string, seq uint64, reason soranav1.SessionStateReason) *soranav1.EngineMessage {
	return &soranav1.EngineMessage{SessionId: id, Seq: seq, Payload: &soranav1.EngineMessage_SessionState{SessionState: &soranav1.SessionState{
		State: soranav1.SessionStateKind_SESSION_STATE_KIND_ENDING, Reason: reason,
	}}}
}

func nextRing(t *testing.T, rings chan *sorana.Ring) *sorana.Ring {
	t.Helper()
	select {
	case r := <-rings:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("no ring")
		return nil
	}
}

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// An accepted ring sends call.accept with the language, and its Session
// opens with OpenSession on session.started; a ring that times out ends
// with its reason and opens nothing.
func TestRingAcceptAndTimeout(t *testing.T) {
	e, conn := startFake(t)
	rec := newRecorder()
	rings := make(chan *sorana.Ring, 2)
	events := make(chan *soranav1.EngineMessage, 4)
	runAgent(t, &sorana.Agent{
		Conn:        conn,
		OpenSession: rec.open,
		OnRing:      func(r *sorana.Ring) { rings <- r },
		OnEvent:     func(m *soranav1.EngineMessage) { events <- m },
	})
	c := e.next(t)

	c.out <- callRing("call1", "@alice:example.org")
	r := nextRing(t, rings)
	if r.SessionID() != "call1" || r.Call().GetCaller() != "@alice:example.org" || r.Call().GetMetadata()["room"] != "r" {
		t.Fatalf("ring %s %v, want call1 from alice", r.SessionID(), r.Call())
	}
	if err := r.Accept("sk"); err != nil {
		t.Fatal(err)
	}
	if got := c.recv(t); got.GetSessionId() != "call1" || got.GetCallAccept().GetLanguage() != "sk" {
		t.Errorf("answer %v, want call.accept in sk for call1", got)
	}
	if err := r.Reject(); !errors.Is(err, sorana.ErrRingAnswered) {
		t.Errorf("Reject after Accept = %v, want ErrRingAnswered", err)
	}
	c.out <- &soranav1.EngineMessage{SessionId: "call1", Seq: 1, Payload: &soranav1.EngineMessage_SessionStarted{SessionStarted: &soranav1.SessionStarted{}}}
	if m := rec.wait(t, 1)[0]; m.GetSessionId() != "call1" || m.GetSessionStarted() == nil {
		t.Errorf("handled %v, want call1's session.started", m)
	}
	if closed(r.Done()) {
		t.Error("an accepted ring's Done closed when its Session started")
	}

	c.out <- callRing("call2", "@bob:example.org")
	r = nextRing(t, rings)
	c.out <- endingMsg("call2", 0, soranav1.SessionStateReason_SESSION_STATE_REASON_RING_TIMEOUT)
	select {
	case <-r.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the timed-out ring did not end")
	}
	if got := r.Ended().GetReason(); got != soranav1.SessionStateReason_SESSION_STATE_REASON_RING_TIMEOUT {
		t.Errorf("ring ended with %v, want ring_timeout", got)
	}
	if err := r.Accept(""); !errors.Is(err, sorana.ErrRingEnded) {
		t.Errorf("Accept after the timeout = %v, want ErrRingEnded", err)
	}
	// The ring's ENDING is not an event, and opened no Session.
	c.out <- &soranav1.EngineMessage{Payload: &soranav1.EngineMessage_ProviderHealth{ProviderHealth: &soranav1.ProviderHealth{}}}
	if m := <-events; m.GetProviderHealth() == nil {
		t.Errorf("event %v, want only provider.health", m)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.opened) != 1 {
		t.Errorf("opened %v, want only call1", rec.opened)
	}
}

// Without OnRing every call is rejected; a lost connection ends pending
// rings.
func TestRingRejectedWithoutHandlerAndLostWithConnection(t *testing.T) {
	e, conn := startFake(t)
	rings := make(chan *sorana.Ring, 1)
	a := &sorana.Agent{Conn: conn, OpenSession: func(*sorana.Session) sorana.SessionHandler {
		return sorana.SessionHandlerFunc(func(context.Context, *soranav1.EngineMessage) {})
	}}
	runAgent(t, a)
	c := e.next(t)
	c.out <- callRing("call1", "@alice:example.org")
	if got := c.recv(t); got.GetSessionId() != "call1" || got.GetCallReject() == nil {
		t.Errorf("answer %v, want call.reject for call1", got)
	}

	e2, conn2 := startFake(t)
	runAgent(t, &sorana.Agent{Conn: conn2, OpenSession: a.OpenSession, OnRing: func(r *sorana.Ring) { rings <- r }})
	c = e2.next(t)
	c.out <- callRing("call2", "@bob:example.org")
	r := nextRing(t, rings)
	close(c.end)
	select {
	case <-r.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the ring outlived its connection")
	}
	if r.Ended() != nil {
		t.Errorf("Ended() = %v, want nil for a lost ring", r.Ended())
	}
}
