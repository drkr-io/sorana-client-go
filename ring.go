package sorana

import (
	"sync"

	soranav1 "drkr.io/sorana/api/sorana/v1"
)

// Ring is an incoming call announced by call.ring, waiting for Accept or
// Reject. Its Session ID is the ID the Session gets if the call is
// accepted: session.started then follows on it, and Agent.OpenSession
// creates the Session's handler as for any other Session.
type Ring struct {
	a    *Agent
	id   string
	call *soranav1.CallRing
	done chan struct{}

	mu       sync.Mutex
	answered bool
	ended    *soranav1.SessionState
}

// SessionID returns the ID the Session gets if the call is accepted.
func (r *Ring) SessionID() string { return r.id }

// Call returns the ring's caller, metadata and timeout.
func (r *Ring) Call() *soranav1.CallRing { return r.call }

// Accept takes the call. language is its BCP 47 language; empty means
// the daemon's default.
func (r *Ring) Accept(language string) error {
	return r.answer(&soranav1.AgentMessage{Payload: &soranav1.AgentMessage_CallAccept{
		CallAccept: &soranav1.CallAccept{Language: language},
	}})
}

// Reject declines the call.
func (r *Ring) Reject() error {
	err := r.answer(&soranav1.AgentMessage{Payload: &soranav1.AgentMessage_CallReject{CallReject: &soranav1.CallReject{}}})
	if err == nil {
		r.a.endRing(r, nil)
	}
	return err
}

func (r *Ring) answer(m *soranav1.AgentMessage) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.answered {
		return ErrRingAnswered
	}
	select {
	case <-r.done:
		return ErrRingEnded
	default:
	}
	m.SessionId = r.id
	if err := r.a.send(m); err != nil {
		return err
	}
	r.answered = true
	return nil
}

// Done is closed once the ring ends without a Session: rejected, timed
// out, given up by the caller, abandoned after Accept, or lost with the
// connection. It stays open once the accepted call's Session starts.
func (r *Ring) Done() <-chan struct{} { return r.done }

// Ended returns the session.state ending that ended the ring, with its
// reason (ring_timeout or call_ended); nil while the ring is pending, or
// when it was rejected or lost with the connection.
func (r *Ring) Ended() *soranav1.SessionState {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ended
}

// ring tracks a call.ring and hands it to OnRing, or rejects it when the
// Agent takes no calls.
func (a *Agent) ring(m *soranav1.EngineMessage) {
	r := &Ring{a: a, id: m.GetSessionId(), call: m.GetCallRing(), done: make(chan struct{})}
	a.mu.Lock()
	a.rings[r.id] = r
	a.mu.Unlock()
	if a.OnRing == nil {
		if err := r.Reject(); err != nil {
			a.log.Warn("sorana: rejecting call", "session", r.id, "err", err)
		}
		return
	}
	go a.OnRing(r)
}

// endRing ends r without a Session, with the ending state if one came.
func (a *Agent) endRing(r *Ring, st *soranav1.SessionState) {
	a.mu.Lock()
	if a.rings[r.id] != r {
		a.mu.Unlock()
		return
	}
	delete(a.rings, r.id)
	a.mu.Unlock()
	r.mu.Lock()
	r.ended = st
	r.mu.Unlock()
	close(r.done)
}

// dropRings ends every pending ring: the daemon rejects the rings sent
// on a connection that ended.
func (a *Agent) dropRings() {
	a.mu.Lock()
	rings := make([]*Ring, 0, len(a.rings))
	for _, r := range a.rings {
		rings = append(rings, r)
	}
	a.mu.Unlock()
	for _, r := range rings {
		a.endRing(r, nil)
	}
}
