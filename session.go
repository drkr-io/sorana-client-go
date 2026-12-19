package sorana

import (
	"context"
	"sync"

	soranav1 "drkr.io/sorana/api/sorana/v1"
)

// SessionHandler processes one Session's messages. HandleMessage is called
// for each message in seq order, one at a time, on the Session's own
// goroutine: a slow Session does not hold up the others. A message counts
// as processed, and its seq is saved to the Store, once HandleMessage
// returns. ctx ends when the Session is gone or the Agent stops.
type SessionHandler interface {
	HandleMessage(ctx context.Context, m *soranav1.EngineMessage)
}

// SessionHandlerFunc adapts a function to SessionHandler.
type SessionHandlerFunc func(ctx context.Context, m *soranav1.EngineMessage)

// HandleMessage implements SessionHandler.
func (f SessionHandlerFunc) HandleMessage(ctx context.Context, m *soranav1.EngineMessage) {
	f(ctx, m)
}

// Session is one call bound to the Agent's Principal. It outlives
// connections: after a reconnect or an Agent restart it continues where
// it left off.
type Session struct {
	a       *Agent
	id      string
	resumed bool
	handler SessionHandler
	ctx     context.Context
	cancel  context.CancelFunc

	mu sync.Mutex
	// received is the highest seq queued; messages at or below it are
	// duplicates of a replay.
	received uint64
	// ending is set once session.state ending was processed: nothing but
	// terminal Response states follows, so the Session is not resumed.
	ending bool
	queue  []*soranav1.EngineMessage
	notify chan struct{}
}

// ID returns the Session's ID.
func (s *Session) ID() string { return s.id }

// Resumed reports whether the Session was loaded from the Store when the
// Agent started, rather than announced by session.started on this run.
// Its handler then sees no session.started.
func (s *Session) Resumed() bool { return s.resumed }

// Context returns a context that ends when the Session is gone or the
// Agent stops.
func (s *Session) Context() context.Context { return s.ctx }

// Send sets m's session_id to the Session's and sends m on the Agent
// stream. Use it for messages without a helper here. It fails with
// ErrNotConnected while the Agent is between connections, and with
// ErrSessionGone once the Session has ended.
func (s *Session) Send(m *soranav1.AgentMessage) error {
	if s.ctx.Err() != nil {
		return ErrSessionGone
	}
	m.SessionId = s.id
	return s.a.send(m)
}

// Hangup ends the Session's call at the Agent's request.
func (s *Session) Hangup() error {
	return s.Send(&soranav1.AgentMessage{Payload: &soranav1.AgentMessage_SessionHangup{SessionHangup: &soranav1.SessionHangup{}}})
}

// HoldTurn keeps the user's Turn from committing until ReleaseTurn or the
// configured cap.
func (s *Session) HoldTurn() error {
	return s.Send(&soranav1.AgentMessage{Payload: &soranav1.AgentMessage_TurnHold{TurnHold: &soranav1.TurnHold{}}})
}

// ReleaseTurn ends a HoldTurn.
func (s *Session) ReleaseTurn() error {
	return s.Send(&soranav1.AgentMessage{Payload: &soranav1.AgentMessage_TurnRelease{TurnRelease: &soranav1.TurnRelease{}}})
}

// SetLanguage changes the Session's BCP 47 language.
func (s *Session) SetLanguage(language string) error {
	return s.Send(&soranav1.AgentMessage{Payload: &soranav1.AgentMessage_SessionSetLanguage{
		SessionSetLanguage: &soranav1.SessionSetLanguage{Language: language},
	}})
}

// deliver queues m unless it repeats a seq already queued. Daemon-made
// messages carry seq 0, are outside the seq order and are always queued.
func (s *Session) deliver(m *soranav1.EngineMessage) {
	s.mu.Lock()
	if seq := m.GetSeq(); seq != 0 {
		if seq <= s.received {
			s.mu.Unlock()
			return
		}
		s.received = seq
	}
	s.queue = append(s.queue, m)
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

// resumeFrom returns the seq to resume the Session from on a new
// connection in this process, the last one received, since queued
// messages are processed anyway; ok is false once the Session is ending.
func (s *Session) resumeFrom() (seq uint64, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.received, !s.ending
}

// next returns the next queued message, or nil once ctx ends.
func (s *Session) next() *soranav1.EngineMessage {
	for {
		s.mu.Lock()
		if len(s.queue) > 0 {
			m := s.queue[0]
			s.queue[0] = nil
			s.queue = s.queue[1:]
			s.mu.Unlock()
			return m
		}
		s.mu.Unlock()
		select {
		case <-s.notify:
		case <-s.ctx.Done():
			return nil
		}
	}
}

// run hands queued messages to the handler in order and records each
// processed seq, until the Session is gone or the Agent stops.
func (s *Session) run() {
	defer s.a.wg.Done()
	for {
		m := s.next()
		if m == nil || s.ctx.Err() != nil {
			return
		}
		s.handler.HandleMessage(s.ctx, m)
		ends := m.GetSessionState().GetState() == soranav1.SessionStateKind_SESSION_STATE_KIND_ENDING
		s.mu.Lock()
		s.ending = s.ending || ends
		ending := s.ending
		s.mu.Unlock()
		switch seq := m.GetSeq(); {
		case ends:
			if err := s.a.store.Delete(s.id); err != nil {
				s.a.log.Error("sorana: forgetting session", "session", s.id, "err", err)
			}
		case seq != 0 && !ending:
			if err := s.a.store.Save(s.id, seq); err != nil {
				s.a.log.Error("sorana: saving last_seq", "session", s.id, "seq", seq, "err", err)
			}
		}
		if sessionGone(m) {
			s.a.forget(s)
			return
		}
	}
}

// sessionGone reports whether m says its Session has ended.
func sessionGone(m *soranav1.EngineMessage) bool {
	switch m.GetSessionError().GetCode() {
	case soranav1.SessionErrorCode_SESSION_ERROR_CODE_SESSION_UNKNOWN,
		soranav1.SessionErrorCode_SESSION_ERROR_CODE_RESUME_REJECTED:
		return true
	}
	return false
}
