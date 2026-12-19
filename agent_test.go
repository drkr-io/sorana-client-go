package sorana_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	sorana "drkr.io/sorana-client-go"
	soranav1 "drkr.io/sorana/api/sorana/v1"
)

// fakeEngine is a scripted Agent service: each Connect stream hands its
// Hello and the Agent's messages to the test, and sends what the test
// queues.
type fakeEngine struct {
	soranav1.UnimplementedAgentServer
	conns chan *fakeConn
}

type fakeConn struct {
	hello *soranav1.Hello
	out   chan *soranav1.EngineMessage
	in    chan *soranav1.AgentMessage
	// end, when closed, ends the stream as a dropped connection.
	end chan struct{}
}

func (e *fakeEngine) Connect(s grpc.BidiStreamingServer[soranav1.AgentMessage, soranav1.EngineMessage]) error {
	first, err := s.Recv()
	if err != nil {
		return err
	}
	if err := s.Send(&soranav1.EngineMessage{Payload: &soranav1.EngineMessage_HelloAck{
		HelloAck: &soranav1.HelloAck{Features: []string{"resume"}, ServerVersion: "9.9.9"},
	}}); err != nil {
		return err
	}
	c := &fakeConn{hello: first.GetHello(), out: make(chan *soranav1.EngineMessage), in: make(chan *soranav1.AgentMessage, 64), end: make(chan struct{})}
	go func() {
		for {
			m, err := s.Recv()
			if err != nil {
				return
			}
			c.in <- m
		}
	}()
	e.conns <- c
	for {
		select {
		case m := <-c.out:
			if err := s.Send(m); err != nil {
				return err
			}
		case <-c.end:
			return io.ErrUnexpectedEOF
		case <-s.Context().Done():
			return nil
		}
	}
}

// startFake serves a fakeEngine and returns it with a client connection.
func startFake(t *testing.T) (*fakeEngine, *grpc.ClientConn) {
	t.Helper()
	lis := bufconn.Listen(1 << 16)
	srv := grpc.NewServer()
	e := &fakeEngine{conns: make(chan *fakeConn, 4)}
	soranav1.RegisterAgentServer(srv, e)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return e, conn
}

func (e *fakeEngine) next(t *testing.T) *fakeConn {
	t.Helper()
	select {
	case c := <-e.conns:
		return c
	case <-time.After(10 * time.Second):
		t.Fatal("the Agent did not connect")
		return nil
	}
}

func (c *fakeConn) recv(t *testing.T) *soranav1.AgentMessage {
	t.Helper()
	select {
	case m := <-c.in:
		return m
	case <-time.After(10 * time.Second):
		t.Fatal("no message from the Agent")
		return nil
	}
}

func transcript(session string, seq uint64, turn string) *soranav1.EngineMessage {
	return &soranav1.EngineMessage{SessionId: session, Seq: seq, Payload: &soranav1.EngineMessage_TurnTranscript{
		TurnTranscript: &soranav1.TurnTranscript{TurnId: turn, Text: "hi", Committed: true},
	}}
}

// recorder records each Session's handled seqs and the sessions opened.
type recorder struct {
	mu     sync.Mutex
	seqs   map[string][]uint64
	opened []string
	got    chan *soranav1.EngineMessage
}

func newRecorder() *recorder {
	return &recorder{seqs: map[string][]uint64{}, got: make(chan *soranav1.EngineMessage, 64)}
}

func (r *recorder) open(s *sorana.Session) sorana.SessionHandler {
	r.mu.Lock()
	r.opened = append(r.opened, s.ID())
	r.mu.Unlock()
	return sorana.SessionHandlerFunc(func(_ context.Context, m *soranav1.EngineMessage) {
		r.mu.Lock()
		r.seqs[m.GetSessionId()] = append(r.seqs[m.GetSessionId()], m.GetSeq())
		r.mu.Unlock()
		r.got <- m
	})
}

func (r *recorder) wait(t *testing.T, n int) []*soranav1.EngineMessage {
	t.Helper()
	var ms []*soranav1.EngineMessage
	for range n {
		select {
		case m := <-r.got:
			ms = append(ms, m)
		case <-time.After(10 * time.Second):
			t.Fatalf("handled %d messages, want %d", len(ms), n)
		}
	}
	return ms
}

func runAgent(t *testing.T, a *sorana.Agent) {
	t.Helper()
	a.Log = slog.New(slog.DiscardHandler)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v, want context.Canceled", err)
		}
	})
}

// After a dropped connection the Agent resumes every Session from the
// last seq it received; replayed duplicates are skipped, and each
// Session's messages reach its own handler in seq order.
func TestReconnectResumesAndSkipsDuplicates(t *testing.T) {
	e, conn := startFake(t)
	rec := newRecorder()
	store := &sorana.MemoryStore{}
	runAgent(t, &sorana.Agent{Conn: conn, OpenSession: rec.open, Store: store})

	c := e.next(t)
	if !slices.Contains(c.hello.GetFeatures(), "resume") || len(c.hello.GetResume()) != 0 {
		t.Fatalf("first hello %v, want the resume feature and no resumes", c.hello)
	}
	c.out <- transcript("a", 1, "t1")
	c.out <- transcript("b", 1, "u1")
	c.out <- transcript("a", 2, "t2")
	rec.wait(t, 3)
	close(c.end)

	c = e.next(t)
	resume := map[string]uint64{}
	for _, r := range c.hello.GetResume() {
		resume[r.GetSessionId()] = r.GetLastSeq()
	}
	if resume["a"] != 2 || resume["b"] != 1 || len(resume) != 2 {
		t.Fatalf("resume %v, want a at 2 and b at 1", resume)
	}
	c.out <- transcript("a", 2, "t2") // a replayed duplicate
	c.out <- transcript("a", 3, "t3")
	c.out <- transcript("b", 2, "u2")
	rec.wait(t, 2)

	rec.mu.Lock()
	defer rec.mu.Unlock()
	if !slices.Equal(rec.seqs["a"], []uint64{1, 2, 3}) || !slices.Equal(rec.seqs["b"], []uint64{1, 2}) {
		t.Errorf("handled seqs %v, want a 1-3 and b 1-2", rec.seqs)
	}
	if !slices.Equal(rec.opened, []string{"a", "b"}) {
		t.Errorf("opened %v, want a then b, once each", rec.opened)
	}
}

// A restarted Agent resumes the Sessions in its Store, and forgets one
// the engine reports gone.
func TestRestartResumesFromStore(t *testing.T) {
	e, conn := startFake(t)
	store := &sorana.MemoryStore{}
	_ = store.Save("a", 7)
	_ = store.Save("gone", 3)
	rec := newRecorder()
	resumed := map[string]bool{}
	var mu sync.Mutex
	runAgent(t, &sorana.Agent{Conn: conn, Store: store, OpenSession: func(s *sorana.Session) sorana.SessionHandler {
		mu.Lock()
		resumed[s.ID()] = s.Resumed()
		mu.Unlock()
		return rec.open(s)
	}})

	c := e.next(t)
	got := map[string]uint64{}
	for _, r := range c.hello.GetResume() {
		got[r.GetSessionId()] = r.GetLastSeq()
	}
	if got["a"] != 7 || got["gone"] != 3 || len(got) != 2 {
		t.Fatalf("resume %v, want a at 7 and gone at 3", got)
	}
	c.out <- &soranav1.EngineMessage{SessionId: "gone", Payload: &soranav1.EngineMessage_SessionError{SessionError: &soranav1.SessionError{
		Code: soranav1.SessionErrorCode_SESSION_ERROR_CODE_RESUME_REJECTED, RefId: "gone",
	}}}
	c.out <- transcript("a", 8, "t8")
	rec.wait(t, 2)

	waitStore(t, store, map[string]uint64{"a": 8})
	mu.Lock()
	defer mu.Unlock()
	if !resumed["a"] || !resumed["gone"] {
		t.Errorf("Resumed() %v, want true for Sessions from the Store", resumed)
	}
}

// waitStore waits until store holds want: the Store is updated after the
// handler returns.
func waitStore(t *testing.T, store sorana.Store, want map[string]uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		seqs, err := store.Load()
		if err != nil {
			t.Fatal(err)
		}
		if maps.Equal(seqs, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("store %v, want %v", seqs, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A Session that reports ending is dropped from the Store, even as its
// last Response states arrive, and is not resumed on the next connection.
func TestEndingSessionIsNotResumed(t *testing.T) {
	e, conn := startFake(t)
	rec := newRecorder()
	store := &sorana.MemoryStore{}
	runAgent(t, &sorana.Agent{Conn: conn, OpenSession: rec.open, Store: store})

	c := e.next(t)
	c.out <- transcript("a", 1, "t1")
	c.out <- transcript("b", 1, "u1")
	c.out <- &soranav1.EngineMessage{SessionId: "a", Seq: 2, Payload: &soranav1.EngineMessage_SessionState{SessionState: &soranav1.SessionState{
		State: soranav1.SessionStateKind_SESSION_STATE_KIND_ENDING,
	}}}
	c.out <- &soranav1.EngineMessage{SessionId: "a", Seq: 3, Payload: &soranav1.EngineMessage_ResponseState{ResponseState: &soranav1.ResponseState{
		ResponseId: "r1", State: soranav1.ResponseStateKind_RESPONSE_STATE_KIND_CANCELLED,
	}}}
	rec.wait(t, 4)
	waitStore(t, store, map[string]uint64{"b": 1})
	close(c.end)

	c = e.next(t)
	if r := c.hello.GetResume(); len(r) != 1 || r[0].GetSessionId() != "b" {
		t.Errorf("resume %v, want only b", r)
	}
}

// The ResponseWriter sends deltas at code-point offsets, holds back a
// character split across Writes, and places Expressions relative to their
// delta's text.
func TestResponseWriterOffsets(t *testing.T) {
	e, conn := startFake(t)
	rec := newRecorder()
	sessions := make(chan *sorana.Session, 1)
	runAgent(t, &sorana.Agent{Conn: conn, OpenSession: func(s *sorana.Session) sorana.SessionHandler {
		sessions <- s
		return rec.open(s)
	}})
	c := e.next(t)
	c.out <- transcript("s", 1, "t1")
	s := <-sessions
	rec.wait(t, 1)

	w, err := s.StartResponse(sorana.ResponseOptions{ID: "r1", TurnID: "t1", TTL: 1500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	wave := []byte("👋")
	steps := []func() error{
		func() error { _, err := w.WriteString("Ahoj, "); return err },
		func() error { _, err := w.Write([]byte("svět ")); return err },
		func() error { _, err := w.Write(wave[:2]); return err }, // held back
		func() error { _, err := w.Write(append(wave[2:], '!')); return err },
		func() error {
			return w.WriteText(" Ça va?", &soranav1.Expression{Kind: soranav1.ExpressionKind_EXPRESSION_KIND_EMOTION, Value: "warm", Offset: 1})
		},
		w.Done,
	}
	for i, step := range steps {
		if err := step(); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	if got := w.Offset(); got != 20 {
		t.Errorf("Offset() = %d, want 20", got)
	}
	if _, err := w.WriteString("late"); err != sorana.ErrResponseClosed {
		t.Errorf("write after Done: %v, want ErrResponseClosed", err)
	}

	want := []*soranav1.AgentMessage{
		{SessionId: "s", Payload: &soranav1.AgentMessage_ResponseStart{ResponseStart: &soranav1.ResponseStart{ResponseId: "r1", TurnId: "t1", TtlMs: 1500}}},
		delta("r1", 0, "Ahoj, "),
		delta("r1", 6, "svět "),
		delta("r1", 11, "👋!"),
		delta("r1", 13, " Ça va?", &soranav1.Expression{Kind: soranav1.ExpressionKind_EXPRESSION_KIND_EMOTION, Value: "warm", Offset: 14}),
		{SessionId: "s", Payload: &soranav1.AgentMessage_ResponseDone{ResponseDone: &soranav1.ResponseDone{ResponseId: "r1"}}},
	}
	for i, w := range want {
		if got := c.recv(t); !proto.Equal(got, w) {
			t.Errorf("message %d = %v, want %v", i, got, w)
		}
	}
}

func delta(id string, offset uint64, text string, ex ...*soranav1.Expression) *soranav1.AgentMessage {
	return &soranav1.AgentMessage{SessionId: "s", Payload: &soranav1.AgentMessage_ResponseDelta{ResponseDelta: &soranav1.ResponseDelta{
		ResponseId: id, Offset: offset, Text: text, Expressions: ex,
	}}}
}

// Invalid UTF-8 is refused without taking any of the write.
func TestResponseWriterRejectsInvalidUTF8(t *testing.T) {
	e, conn := startFake(t)
	sessions := make(chan *sorana.Session, 1)
	runAgent(t, &sorana.Agent{Conn: conn, OpenSession: func(s *sorana.Session) sorana.SessionHandler {
		sessions <- s
		return sorana.SessionHandlerFunc(func(context.Context, *soranav1.EngineMessage) {})
	}})
	c := e.next(t)
	c.out <- transcript("s", 1, "t1")
	s := <-sessions
	w, err := s.StartResponse(sorana.ResponseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if c.recv(t).GetResponseStart().GetResponseId() != w.ID() || w.ID() == "" {
		t.Fatal("response.start lacks the writer's generated ID")
	}
	if _, err := w.Write([]byte{'a', 0xff, 'b'}); err != sorana.ErrInvalidUTF8 {
		t.Fatalf("Write(invalid) = %v, want ErrInvalidUTF8", err)
	}
	if _, err := w.WriteString("ok"); err != nil {
		t.Fatal(err)
	}
	if d := c.recv(t).GetResponseDelta(); d.GetOffset() != 0 || d.GetText() != "ok" {
		t.Errorf("delta after the refused write %v, want \"ok\" at 0", d)
	}
}
