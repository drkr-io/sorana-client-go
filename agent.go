package sorana

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	soranav1 "drkr.io/sorana/api/sorana/v1"
)

// Version is this client's SemVer version, sent in Hello.
const Version = "0.1.0"

// FeatureResume is the protocol feature flag for resuming Sessions with
// last_seq. The client always announces it.
const FeatureResume = "resume"

var (
	// ErrNotConnected is returned by sends while the Agent is between
	// connections. The engine cancels a Response whose text was not done
	// when the connection dropped, so there is nothing to retry.
	ErrNotConnected = errors.New("sorana: agent is not connected")
	// ErrSessionGone is returned by sends on a Session that has ended.
	ErrSessionGone = errors.New("sorana: session is gone")
	// ErrReplaced is returned by Run when a newer connection of the same
	// Principal took over its Sessions. Run does not reconnect, so two
	// Agent processes do not keep replacing each other.
	ErrReplaced = errors.New("sorana: connection replaced by a newer one of the same Principal")
	// ErrRingAnswered is returned by a second Accept or Reject of a Ring.
	ErrRingAnswered = errors.New("sorana: ring already answered")
	// ErrRingEnded is returned by Accept or Reject of a Ring that ended.
	ErrRingEnded = errors.New("sorana: ring ended")
)

// Reconnect backoff bounds. The cap stays well inside the engine's
// default Grace window of 30 s.
const (
	minBackoff = 100 * time.Millisecond
	maxBackoff = 2 * time.Second
)

// Agent is the Agent side of the multiplexed Agent.Connect stream (ADR
// 0004). Run connects, announces the resume feature, routes each
// Session's messages to its own SessionHandler, and on a lost connection
// reconnects and resumes every Session from the last seq it received.
// Sessions are bound to the Principal, so a restarted Agent with the same
// Store resumes them too.
//
// Delivery is at least once across a crash: a message whose handler
// returned but whose seq was not yet saved is delivered again after a
// restart. Within a process every message is delivered exactly once, in
// seq order.
type Agent struct {
	// Conn is the connection to the daemon, from DialUnix or DialMTLS.
	Conn grpc.ClientConnInterface
	// OpenSession returns the handler for a Session, once per Session per
	// process: on its session.started, or at Run's start for a Session
	// loaded from the Store.
	OpenSession func(s *Session) SessionHandler
	// Store persists each Session's last processed seq. Nil keeps it in
	// memory, which resumes across reconnects but not restarts.
	Store Store
	// ClientName and ClientVersion are sent in Hello; they default to
	// this library's.
	ClientName    string
	ClientVersion string
	// OnConnect, if set, is called with each HelloAck.
	OnConnect func(ack *soranav1.HelloAck)
	// OnRing, if set, answers incoming calls: it is called on its own
	// goroutine with each call.ring, and must Accept or Reject it unless
	// its Done closes first. An accepted call's Session opens with
	// OpenSession once its session.started arrives. Nil rejects every
	// call.
	OnRing func(r *Ring)
	// OnEvent, if set, receives messages that belong to no known Session
	// or Ring: daemon-wide events such as provider.health, and daemon-made
	// messages about Sessions this Agent does not track.
	OnEvent func(m *soranav1.EngineMessage)
	// Log receives connection and persistence errors; slog.Default when
	// nil.
	Log *slog.Logger

	store Store
	log   *slog.Logger
	ctx   context.Context
	wg    sync.WaitGroup

	mu       sync.Mutex
	sessions map[string]*Session
	rings    map[string]*Ring
	// dials wait for their call.dial_result, by key; dialing are ringing,
	// by Session ID.
	dials   map[string]*Dial
	dialing map[string]*Dial

	sendMu sync.Mutex
	stream soranav1.Agent_ConnectClient
}

// Run serves the Agent until ctx ends, reconnecting as needed. It
// returns ctx's error, ErrReplaced, or a connection error that a retry
// cannot fix: the daemon refused the Principal or the Hello. Run may be
// called once.
func (a *Agent) Run(ctx context.Context) error {
	if a.OpenSession == nil {
		return errors.New("sorana: Agent.OpenSession is nil")
	}
	a.store = a.Store
	if a.store == nil {
		a.store = &MemoryStore{}
	}
	a.log = a.Log
	if a.log == nil {
		a.log = slog.Default()
	}
	saved, err := a.store.Load()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		a.wg.Wait()
	}()
	a.ctx = ctx
	a.mu.Lock()
	a.sessions = make(map[string]*Session, len(saved))
	a.rings = map[string]*Ring{}
	a.dials = map[string]*Dial{}
	a.dialing = map[string]*Dial{}
	for id, seq := range saved {
		a.openLocked(id, seq, true)
	}
	a.mu.Unlock()

	backoff := minBackoff
	for {
		connected, err := a.connect(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		switch status.Code(err) {
		case codes.Aborted:
			return ErrReplaced
		case codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument, codes.Unimplemented:
			return err
		}
		if connected {
			backoff = minBackoff
		}
		a.log.Warn("sorana: agent connection lost; reconnecting", "err", err, "in", backoff)
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

// connect runs one connection until it fails, and reports whether the
// Hello exchange completed.
func (a *Agent) connect(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	st, err := soranav1.NewAgentClient(a.Conn).Connect(ctx)
	if err != nil {
		return false, err
	}
	name, version := a.ClientName, a.ClientVersion
	if name == "" {
		name, version = "sorana-client-go", Version
	}
	hello := &soranav1.Hello{
		Features:      []string{FeatureResume},
		ClientName:    name,
		ClientVersion: version,
		Resume:        a.resumeList(),
	}
	if err := st.Send(&soranav1.AgentMessage{Payload: &soranav1.AgentMessage_Hello{Hello: hello}}); err != nil {
		_, err = st.Recv() // the stream's status explains a failed Send
		return false, err
	}
	first, err := st.Recv()
	if err != nil {
		return false, err
	}
	ack := first.GetHelloAck()
	if ack == nil {
		return false, fmt.Errorf("sorana: first engine message is %T, want hello_ack", first.GetPayload())
	}
	if a.OnConnect != nil {
		a.OnConnect(ack)
	}
	a.sendMu.Lock()
	a.stream = st
	a.sendMu.Unlock()
	defer func() {
		a.sendMu.Lock()
		a.stream = nil
		a.sendMu.Unlock()
		a.dropRings()
	}()
	a.resendDials()
	for {
		m, err := st.Recv()
		if err != nil {
			return true, err
		}
		a.route(m)
	}
}

// resumeList names every tracked Session with the last seq received, and
// forgets the ones that are ending: the new connection ends them.
func (a *Agent) resumeList() []*soranav1.SessionResume {
	a.mu.Lock()
	defer a.mu.Unlock()
	r := make([]*soranav1.SessionResume, 0, len(a.sessions))
	for id, s := range a.sessions {
		seq, ok := s.resumeFrom()
		if !ok {
			s.cancel()
			delete(a.sessions, id)
			continue
		}
		r = append(r, &soranav1.SessionResume{SessionId: id, LastSeq: seq})
	}
	return r
}

// route hands m to its Session, opening the Session on its first
// message, or to its Ring.
func (a *Agent) route(m *soranav1.EngineMessage) {
	id := m.GetSessionId()
	switch {
	case m.GetCallRing() != nil && id != "":
		a.ring(m)
		return
	case m.GetCallDialResult() != nil:
		if !a.dialResult(m) && a.OnEvent != nil {
			a.OnEvent(m)
		}
		return
	}
	a.mu.Lock()
	s, r := a.sessions[id], a.rings[id]
	opened := false
	if s == nil && id != "" && m.GetSeq() != 0 {
		// A new Session starts, possibly an accepted ring's or a dial's.
		delete(a.rings, id)
		r = nil
		s = a.openLocked(id, 0, false)
		opened = true
	}
	a.mu.Unlock()
	ending := m.GetSessionState().GetState() == soranav1.SessionStateKind_SESSION_STATE_KIND_ENDING
	switch {
	case s != nil:
		if opened {
			a.resolveDial(id, s, nil)
		}
		s.deliver(m)
	case r != nil && ending:
		a.endRing(r, m.GetSessionState())
	case ending && a.resolveDial(id, nil, m.GetSessionState()):
	case a.OnEvent != nil:
		a.OnEvent(m)
	}
}

// openLocked tracks a Session whose messages up to lastSeq were processed
// and starts its handler. Call it with a.mu held.
func (a *Agent) openLocked(id string, lastSeq uint64, resumed bool) *Session {
	ctx, cancel := context.WithCancel(a.ctx)
	s := &Session{a: a, id: id, resumed: resumed, ctx: ctx, cancel: cancel, received: lastSeq, notify: make(chan struct{}, 1)}
	s.handler = a.OpenSession(s)
	a.sessions[id] = s
	a.wg.Add(1)
	go s.run()
	return s
}

// forget drops a Session that has ended.
func (a *Agent) forget(s *Session) {
	s.cancel()
	a.mu.Lock()
	if a.sessions[s.id] == s {
		delete(a.sessions, s.id)
	}
	a.mu.Unlock()
	if err := a.store.Delete(s.id); err != nil {
		a.log.Error("sorana: forgetting session", "session", s.id, "err", err)
	}
}

// Sessions returns the Sessions the Agent tracks.
func (a *Agent) Sessions() []*Session {
	a.mu.Lock()
	defer a.mu.Unlock()
	r := make([]*Session, 0, len(a.sessions))
	for _, s := range a.sessions {
		r = append(r, s)
	}
	return r
}

// send sends m on the current connection.
func (a *Agent) send(m *soranav1.AgentMessage) error {
	a.sendMu.Lock()
	defer a.sendMu.Unlock()
	if a.stream == nil {
		return ErrNotConnected
	}
	if err := a.stream.Send(m); err != nil {
		return fmt.Errorf("%w: %w", ErrNotConnected, err)
	}
	return nil
}
