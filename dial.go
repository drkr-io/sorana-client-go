package sorana

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"

	soranav1 "drkr.io/sorana/api/sorana/v1"
)

// FeatureCallDial is the protocol feature flag a daemon announces in
// HelloAck when it can place outbound calls.
const FeatureCallDial = "call.dial"

// DialRequest is an outbound call for Agent.Dial. Set exactly one of
// MatrixUser and MatrixRoom.
type DialRequest struct {
	// IdempotencyKey identifies the dial; the daemon answers a repeated
	// key with the first dial's result and places no call. Empty picks a
	// random one.
	IdempotencyKey string
	// MatrixUser is a Matrix user ID, called in the one direct room with
	// the assistant.
	MatrixUser string
	// MatrixRoom is an allow-listed Matrix room ID.
	MatrixRoom string
	// Language is the call's BCP 47 language; empty means the daemon's
	// default.
	Language string
}

// DialError is returned by Dial.Wait when the daemon did not place the
// call: its outcome is refused, already_in_call or error.
type DialError struct {
	Outcome soranav1.CallDialOutcome
	Message string
}

func (e *DialError) Error() string {
	return fmt.Sprintf("sorana: dial %s: %s", e.Outcome, e.Message)
}

// DialEndedError is returned by Dial.Wait when the callee was rung but
// the call ended before its Session started, for example with reason
// ring_timeout or call_declined.
type DialEndedError struct {
	State *soranav1.SessionState
}

func (e *DialEndedError) Error() string {
	return fmt.Sprintf("sorana: dialled call ended before it started: %s", e.State.GetReason())
}

// Dial is an outbound call placed with Agent.Dial. It resolves to the
// call's Session once the callee answers, or ends.
type Dial struct {
	a   *Agent
	key string
	msg *soranav1.CallDial
	// resulted is closed once call.dial_result arrived; done once the
	// dial resolved.
	resulted chan struct{}
	done     chan struct{}

	mu        sync.Mutex
	result    *soranav1.CallDialResult
	sessionID string
	session   *Session
	ended     *soranav1.SessionState
}

// Dial places an outbound call and returns once the daemon answers with
// call.dial_result. While the Agent is between connections the dial waits
// and is sent again on the next one, under the same key. ctx bounds the
// wait for the result only. The returned Dial is resolved at once unless
// the outcome is ringing; see Dial.Wait.
func (a *Agent) Dial(ctx context.Context, req DialRequest) (*Dial, error) {
	m := &soranav1.CallDial{IdempotencyKey: req.IdempotencyKey, Language: req.Language}
	switch {
	case (req.MatrixUser == "") == (req.MatrixRoom == ""):
		return nil, errors.New("sorana: set exactly one of DialRequest.MatrixUser and MatrixRoom")
	case req.MatrixUser != "":
		m.Destination = &soranav1.CallDial_MatrixUser{MatrixUser: req.MatrixUser}
	default:
		m.Destination = &soranav1.CallDial_MatrixRoom{MatrixRoom: req.MatrixRoom}
	}
	if m.IdempotencyKey == "" {
		m.IdempotencyKey = "dial-" + rand.Text()
	}
	d := &Dial{a: a, key: m.IdempotencyKey, msg: m, resulted: make(chan struct{}), done: make(chan struct{})}
	a.mu.Lock()
	if a.dials == nil {
		a.mu.Unlock()
		return nil, errors.New("sorana: Dial needs a running Agent")
	}
	if _, dup := a.dials[d.key]; dup {
		a.mu.Unlock()
		return nil, fmt.Errorf("sorana: a dial with key %q is already waiting for its result", d.key)
	}
	a.dials[d.key] = d
	a.mu.Unlock()
	if err := d.send(); err != nil && !errors.Is(err, ErrNotConnected) {
		a.dropDial(d)
		return nil, err
	}
	select {
	case <-ctx.Done():
		a.dropDial(d)
		return nil, ctx.Err()
	case <-d.resulted:
	}
	return d, nil
}

func (d *Dial) send() error {
	return d.a.send(&soranav1.AgentMessage{Payload: &soranav1.AgentMessage_CallDial{CallDial: d.msg}})
}

// Key returns the dial's idempotency key.
func (d *Dial) Key() string { return d.key }

// Result returns the daemon's call.dial_result.
func (d *Dial) Result() *soranav1.CallDialResult {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.result
}

// SessionID returns the dialled Session's ID; empty unless the outcome is
// ringing.
func (d *Dial) SessionID() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.sessionID
}

// Done is closed once the dial resolves: its Session started, it ended
// unanswered, or it was not placed.
func (d *Dial) Done() <-chan struct{} { return d.done }

// Wait waits until the dial resolves and returns its Session, opened with
// Agent.OpenSession. It returns a *DialError when the call was not placed,
// a *DialEndedError when it ended unanswered, or ctx's error.
func (d *Dial) Wait(ctx context.Context) (*Session, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-d.done:
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case d.session != nil:
		return d.session, nil
	case d.ended != nil:
		return nil, &DialEndedError{State: d.ended}
	default:
		return nil, &DialError{Outcome: d.result.GetOutcome(), Message: d.result.GetMessage()}
	}
}

// Hangup ends the call: while the callee is rung it sends session.hangup
// for the dialled Session, afterwards it hangs up the Session.
func (d *Dial) Hangup() error {
	d.mu.Lock()
	id, s := d.sessionID, d.session
	d.mu.Unlock()
	switch {
	case s != nil:
		return s.Hangup()
	case id == "":
		return errors.New("sorana: the dial is not ringing")
	}
	return d.a.send(&soranav1.AgentMessage{SessionId: id, Payload: &soranav1.AgentMessage_SessionHangup{SessionHangup: &soranav1.SessionHangup{}}})
}

// dialResult takes a call.dial_result; false if it answers no waiting
// dial.
func (a *Agent) dialResult(m *soranav1.EngineMessage) bool {
	res := m.GetCallDialResult()
	a.mu.Lock()
	d := a.dials[res.GetIdempotencyKey()]
	if d == nil {
		a.mu.Unlock()
		return false
	}
	delete(a.dials, d.key)
	ringing := res.GetOutcome() == soranav1.CallDialOutcome_CALL_DIAL_OUTCOME_RINGING && m.GetSessionId() != ""
	if ringing {
		a.dialing[m.GetSessionId()] = d
	}
	a.mu.Unlock()

	d.mu.Lock()
	d.result = res
	if ringing {
		d.sessionID = m.GetSessionId()
	}
	d.mu.Unlock()
	if !ringing {
		close(d.done)
	}
	close(d.resulted)
	return true
}

// resolveDial resolves the ringing dial of Session id, if any, with its
// started Session or its ending; false if id names no ringing dial.
func (a *Agent) resolveDial(id string, s *Session, ended *soranav1.SessionState) bool {
	a.mu.Lock()
	d := a.dialing[id]
	delete(a.dialing, id)
	a.mu.Unlock()
	if d == nil {
		return false
	}
	d.mu.Lock()
	d.session, d.ended = s, ended
	d.mu.Unlock()
	close(d.done)
	return true
}

// dropDial forgets a dial still waiting for its result.
func (a *Agent) dropDial(d *Dial) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.dials[d.key] == d {
		delete(a.dials, d.key)
	}
}

// resendDials sends again the dials still waiting for their result, on a
// new connection; their keys make the resend idempotent.
func (a *Agent) resendDials() {
	a.mu.Lock()
	dials := make([]*Dial, 0, len(a.dials))
	for _, d := range a.dials {
		dials = append(dials, d)
	}
	a.mu.Unlock()
	for _, d := range dials {
		if err := d.send(); err != nil {
			a.log.Warn("sorana: resending call.dial", "key", d.key, "err", err)
		}
	}
}
