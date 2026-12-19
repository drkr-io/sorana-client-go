// Command echo is an example Sorana Agent: it answers every committed
// Turn with "You said: " and the Turn's text.
//
// It connects over the daemon's Unix socket, or over mTLS with -addr,
// and keeps each Session's last processed seq in -state, so it resumes
// its Sessions after a restart. It logs JSON lines to stdout; -v adds one
// line per message and per saved seq. It never logs conversation text.
//
//	echo -socket $XDG_RUNTIME_DIR/sorana/agent.sock -state echo-state.json
//	echo -addr sorana.example.org:7443 -cert agent.pem -key agent-key.pem -ca ca.pem
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"google.golang.org/grpc"

	sorana "drkr.io/sorana-client-go"
	soranav1 "drkr.io/sorana/api/sorana/v1"
)

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "echo:", err)
		os.Exit(1)
	}
}

func run() error {
	socket := flag.String("socket", defaultSocket(), "daemon Unix socket")
	addr := flag.String("addr", "", "daemon mTLS address host:port; overrides -socket")
	cert := flag.String("cert", "", "client certificate PEM, with -addr")
	key := flag.String("key", "", "client key PEM, with -addr")
	ca := flag.String("ca", "", "CA bundle PEM that verifies the daemon, with -addr")
	state := flag.String("state", "", "file that keeps each Session's last seq; in memory when empty")
	verbose := flag.Bool("v", false, "log every message and saved seq")
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	var conn *grpc.ClientConn
	var err error
	if *addr != "" {
		cfg, lerr := sorana.LoadMTLS(*cert, *key, *ca)
		if lerr != nil {
			return lerr
		}
		conn, err = sorana.DialMTLS(*addr, cfg)
	} else {
		conn, err = sorana.DialUnix(*socket)
	}
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	var store sorana.Store = &sorana.MemoryStore{}
	if *state != "" {
		if store, err = sorana.NewFileStore(*state); err != nil {
			return err
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	agent := &sorana.Agent{
		Conn:       conn,
		Store:      loggingStore{Store: store, log: log},
		ClientName: "sorana-echo",
		Log:        log,
		OpenSession: func(s *sorana.Session) sorana.SessionHandler {
			log.Info("session", "session", s.ID(), "resumed", s.Resumed())
			return &echo{s: s, log: log.With("session", s.ID())}
		},
		OnRing: func(r *sorana.Ring) {
			if err := r.Accept(""); err != nil {
				log.Warn("accepting call", "session", r.SessionID(), "err", err)
				return
			}
			log.Info("call accepted", "session", r.SessionID())
		},
		OnConnect: func(ack *soranav1.HelloAck) {
			log.Info("connected", "server_version", ack.GetServerVersion(), "features", ack.GetFeatures())
		},
		OnEvent: func(m *soranav1.EngineMessage) {
			log.Info("event", "kind", kind(m))
		},
	}
	return agent.Run(ctx)
}

func defaultSocket() string {
	if d := os.Getenv("XDG_RUNTIME_DIR"); d != "" {
		return filepath.Join(d, "sorana", "agent.sock")
	}
	return ""
}

// echo answers one Session's committed Turns.
type echo struct {
	s   *sorana.Session
	log *slog.Logger
}

// HandleMessage implements sorana.SessionHandler.
func (e *echo) HandleMessage(_ context.Context, m *soranav1.EngineMessage) {
	e.log.Debug("message", "seq", m.GetSeq(), "kind", kind(m))
	switch {
	case m.GetTurnTranscript().GetCommitted():
		e.reply(m)
	case m.GetResponseState() != nil:
		st := m.GetResponseState()
		e.log.Info("response", "seq", m.GetSeq(), "response", st.GetResponseId(),
			"state", st.GetState().String(), "reason", st.GetReason().String())
	case m.GetSessionError() != nil:
		e.log.Warn("session error", "code", m.GetSessionError().GetCode().String(), "ref", m.GetSessionError().GetRefId())
	}
}

// reply streams "You said: <text>" word by word, answering the Turn.
func (e *echo) reply(m *soranav1.EngineMessage) {
	t := m.GetTurnTranscript()
	if strings.TrimSpace(t.GetText()) == "" {
		return
	}
	w, err := e.s.StartResponse(sorana.ResponseOptions{TurnID: t.GetTurnId()})
	if err != nil {
		e.log.Warn("response start", "err", err)
		return
	}
	if err := writeEcho(w, t.GetText()); err != nil {
		e.log.Warn("response", "response", w.ID(), "err", err)
		return
	}
	e.log.Info("replied", "seq", m.GetSeq(), "turn", t.GetTurnId(), "response", w.ID(), "code_points", w.Offset())
}

func writeEcho(w *sorana.ResponseWriter, text string) error {
	if _, err := io.WriteString(w, "You said: "); err != nil {
		return err
	}
	for _, word := range strings.SplitAfter(text, " ") {
		if _, err := io.WriteString(w, word); err != nil {
			return err
		}
	}
	return w.Done()
}

// kind names m's payload.
func kind(m *soranav1.EngineMessage) string {
	r := m.ProtoReflect()
	if f := r.WhichOneof(r.Descriptor().Oneofs().ByName("payload")); f != nil {
		return string(f.Name())
	}
	return ""
}

// loggingStore logs each seq once it is saved.
type loggingStore struct {
	sorana.Store
	log *slog.Logger
}

func (s loggingStore) Save(sessionID string, lastSeq uint64) error {
	if err := s.Store.Save(sessionID, lastSeq); err != nil {
		return err
	}
	s.log.Debug("saved", "session", sessionID, "seq", lastSeq)
	return nil
}
