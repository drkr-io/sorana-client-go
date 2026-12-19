package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"
	"unicode/utf8"

	sorana "drkr.io/sorana-client-go"
	"drkr.io/sorana-client-go/internal/daemontest"
)

var echoBin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "echo-bin")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	echoBin = filepath.Join(dir, "echo")
	if out, err := exec.Command("go", "build", "-o", echoBin, ".").CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "building echo: %v\n%s", err, out)
		os.Exit(1)
	}
	code := m.Run()
	daemontest.Cleanup()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// record is one JSON log line of the echo agent.
type record struct {
	Msg        string `json:"msg"`
	Session    string `json:"session"`
	Seq        uint64 `json:"seq"`
	Turn       string `json:"turn"`
	Response   string `json:"response"`
	State      string `json:"state"`
	CodePoints uint64 `json:"code_points"`
	Resumed    bool   `json:"resumed"`
	Kind       string `json:"kind"`
}

// echoProc is a running echo agent.
type echoProc struct {
	t     *testing.T
	cmd   *exec.Cmd
	lines chan record
	done  chan struct{}
}

func startEcho(t *testing.T, socket, state string) *echoProc {
	t.Helper()
	cmd := exec.Command(echoBin, "-socket", socket, "-state", state, "-v")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &echoProc{t: t, cmd: cmd, lines: make(chan record, 1024), done: make(chan struct{})}
	go func() {
		defer close(p.done)
		defer close(p.lines)
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			var r record
			if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
				t.Errorf("echo printed %q: %v", sc.Text(), err)
				continue
			}
			p.lines <- r
		}
	}()
	t.Cleanup(p.kill)
	return p
}

// kill ends the agent abruptly, as a crash would, and returns once its
// output is drained.
func (p *echoProc) kill() {
	_ = p.cmd.Process.Kill()
	_ = p.cmd.Wait()
	<-p.done
}

// until returns the records up to and including the first that
// satisfies ok.
func (p *echoProc) until(ok func(record) bool) []record {
	p.t.Helper()
	var seen []record
	timeout := time.After(30 * time.Second)
	for {
		select {
		case r, open := <-p.lines:
			if !open {
				p.t.Fatalf("echo exited; it logged %+v", seen)
			}
			seen = append(seen, r)
			if ok(r) {
				return seen
			}
		case <-timeout:
			p.t.Fatalf("timed out; echo logged %+v", seen)
		}
	}
}

// drain returns the records logged so far after a kill.
func (p *echoProc) drain() []record {
	var rs []record
	for r := range p.lines {
		rs = append(rs, r)
	}
	return rs
}

func msg(name string) func(record) bool { return func(r record) bool { return r.Msg == name } }

func replyText(said string) uint64 { return uint64(utf8.RuneCountInString("You said: " + said)) }

// The echo agent answers each of the user's Turns, and every answer
// plays to completion. The fake user leaves about a second between a
// Turn's commit and the next utterance, so the answers are kept short.
func TestEchoConverses(t *testing.T) {
	script := []string{"hi", "yes"}
	d := daemontest.Start(t, daemontest.Config{Script: script})
	echo := startEcho(t, d.Socket, filepath.Join(d.Dir, "echo-state.json"))
	echo.until(msg("connected"))

	conn, err := sorana.DialUnix(d.Socket)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	calls := sorana.NewCallControl(conn)
	id, err := calls.Attach(daemontest.Context(t, 10*time.Second), daemontest.FakeJoin(), nil)
	if err != nil {
		t.Fatal(err)
	}

	completed := map[string]bool{}
	var replies []record
	echo.until(func(r record) bool {
		switch {
		case r.Msg == "replied":
			if r.Session != id {
				t.Errorf("reply in session %q, want %q", r.Session, id)
			}
			replies = append(replies, r)
		case r.Msg == "response" && r.State == "RESPONSE_STATE_KIND_COMPLETED":
			completed[r.Response] = true
		case r.Msg == "response" && r.State != "RESPONSE_STATE_KIND_PENDING" &&
			r.State != "RESPONSE_STATE_KIND_SPEAKING" && r.State != "RESPONSE_STATE_KIND_PAUSED":
			t.Errorf("response %s ended %s", r.Response, r.State)
		}
		return len(replies) == len(script) && completed[replies[len(replies)-1].Response]
	})
	for i, r := range replies {
		if want := replyText(script[i]); r.CodePoints != want {
			t.Errorf("reply %d is %d code points, want %d", i, r.CodePoints, want)
		}
		if !completed[r.Response] {
			t.Errorf("reply %d (%s) did not complete", i, r.Response)
		}
	}
	if err := calls.Detach(daemontest.Context(t, 10*time.Second), id); err != nil {
		t.Fatal(err)
	}
}

// An echo agent killed mid-Session and restarted with its state file
// resumes the Session: it processes every message exactly once, including
// those sent while it was down, and goes on answering the user.
func TestResumeAcrossRestart(t *testing.T) {
	// While no Agent is connected the Session discards inbound audio, so
	// an utterance during the downtime may be lost; the fake ASR still
	// answers in script order, so the first Turn after the restart is
	// "two" either way.
	script := []string{"one", "two", "three"}
	d := daemontest.Start(t, daemontest.Config{Script: script})
	state := filepath.Join(d.Dir, "echo-state.json")
	first := startEcho(t, d.Socket, state)
	first.until(msg("connected"))

	conn, err := sorana.DialUnix(d.Socket)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	calls := sorana.NewCallControl(conn)
	id, err := calls.Attach(daemontest.Context(t, 10*time.Second), daemontest.FakeJoin(), nil)
	if err != nil {
		t.Fatal(err)
	}

	// Kill the agent once its answer to the first Turn is saved, and keep
	// it down while that answer plays out: it is done, so it plays, and
	// its completion is reported while the agent is down.
	rs := first.until(msg("replied"))
	answered := rs[len(rs)-1]
	rs = append(rs, first.until(func(r record) bool { return r.Msg == "saved" && r.Seq == answered.Seq })...)
	first.kill()
	rs = append(rs, first.drain()...)
	for _, r := range rs {
		if r.Msg == "response" && r.Response == answered.Response && r.State == "RESPONSE_STATE_KIND_COMPLETED" {
			t.Fatal("the first answer completed before the agent was killed; the downtime proves nothing")
		}
	}
	time.Sleep(1500 * time.Millisecond)

	second := startEcho(t, d.Socket, state)
	var reply record
	missed := false
	rs2 := second.until(func(r record) bool {
		switch {
		case r.Msg == "session" && (r.Session != id || !r.Resumed):
			t.Errorf("restarted agent opened session %q resumed=%v, want %q resumed", r.Session, r.Resumed, id)
		case r.Msg == "response" && r.Response == answered.Response && r.State == "RESPONSE_STATE_KIND_COMPLETED":
			missed = true
		case r.Msg == "replied":
			reply = r
		}
		return reply.Response != "" && r.Msg == "response" && r.Response == reply.Response &&
			r.State == "RESPONSE_STATE_KIND_COMPLETED"
	})
	if !missed {
		t.Error("the restarted agent did not get the first answer's completion, sent while it was down")
	}
	if reply.Turn == answered.Turn || reply.CodePoints != replyText(script[1]) {
		t.Errorf("after the restart the agent answered turn %s with %d code points, want a new Turn and %d",
			reply.Turn, reply.CodePoints, replyText(script[1]))
	}

	// This engine emits a Session's seqs without gaps, so the seqs saved
	// across both runs are 1, 2, 3, ... with none lost or repeated.
	var saved []uint64
	for _, r := range slices.Concat(rs, rs2) {
		if r.Msg == "saved" {
			if r.Session != id {
				t.Errorf("saved seq for session %q, want %q", r.Session, id)
			}
			saved = append(saved, r.Seq)
		}
	}
	for i, seq := range saved {
		if seq != uint64(i+1) {
			t.Fatalf("saved seqs %v, want 1 to %d in order", saved, len(saved))
		}
	}
	if err := calls.Detach(daemontest.Context(t, 10*time.Second), id); err != nil {
		t.Fatal(err)
	}
}
