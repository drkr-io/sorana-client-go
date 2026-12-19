package sorana

import (
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	soranav1 "drkr.io/sorana/api/sorana/v1"
)

// ResponseOptions configures a Response for Session.StartResponse.
type ResponseOptions struct {
	// ID is the Response's ID, unique within the Session. Empty picks a
	// random one, which stays unique across Agent restarts.
	ID string
	// TurnID is the Turn the Response answers; empty for an unsolicited
	// Response.
	TurnID string
	// Priority is the scheduling priority; unspecified is normal.
	Priority soranav1.ResponsePriority
	// TTL expires the Response this long after the engine receives it,
	// waiting or speaking. Zero means no limit. It is sent in whole
	// milliseconds.
	TTL time.Duration
	// Filler declares the Response as filler, excluded from response
	// latency.
	Filler bool
}

var (
	// ErrResponseClosed is returned by writes to a Response that is done
	// or cancelled.
	ErrResponseClosed = errors.New("sorana: response is done or cancelled")
	// ErrInvalidUTF8 is returned for text that is not valid UTF-8.
	ErrInvalidUTF8 = errors.New("sorana: response text is not valid UTF-8")
)

// ResponseWriter streams one Response's text as response.delta messages
// and tracks the code-point offset each delta starts at. It implements
// io.Writer and io.StringWriter, so text can be copied or printed into
// it; a multi-byte character split across Writes is held back until it
// is complete. It is safe for concurrent use; deltas go out in call
// order.
type ResponseWriter struct {
	s  *Session
	id string

	mu      sync.Mutex
	offset  uint64
	partial []byte
	closed  bool
}

// StartResponse sends response.start and returns a writer for the
// Response's text.
func (s *Session) StartResponse(o ResponseOptions) (*ResponseWriter, error) {
	id := o.ID
	if id == "" {
		id = "r-" + rand.Text()
	}
	err := s.Send(&soranav1.AgentMessage{Payload: &soranav1.AgentMessage_ResponseStart{ResponseStart: &soranav1.ResponseStart{
		ResponseId: id,
		TurnId:     o.TurnID,
		Priority:   o.Priority,
		TtlMs:      uint64(o.TTL / time.Millisecond),
		Filler:     o.Filler,
	}}})
	if err != nil {
		return nil, err
	}
	return &ResponseWriter{s: s, id: id}, nil
}

// ID returns the Response's ID.
func (w *ResponseWriter) ID() string { return w.id }

// Offset returns the code-point offset the next delta starts at: the
// length of the text sent so far, in Unicode code points.
func (w *ResponseWriter) Offset() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.offset
}

// WriteText sends text as one delta with expressions. Each Expression's
// Offset is relative to the start of text, in code points, from 0 to the
// length of text; the writer makes it absolute and leaves the caller's
// messages unchanged. Expressions need text: the engine takes them only
// with a delta that delivers new text.
func (w *ResponseWriter) WriteText(text string, expressions ...*soranav1.Expression) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrResponseClosed
	}
	if len(w.partial) > 0 {
		return fmt.Errorf("sorana: response %s has an incomplete UTF-8 sequence pending from Write", w.id)
	}
	if !utf8.ValidString(text) {
		return ErrInvalidUTF8
	}
	if text == "" {
		if len(expressions) > 0 {
			return errors.New("sorana: expressions need text in the same delta")
		}
		return nil
	}
	n := uint64(utf8.RuneCountInString(text))
	abs := make([]*soranav1.Expression, len(expressions))
	for i, e := range expressions {
		if e.GetOffset() > n {
			return fmt.Errorf("sorana: expression %d at offset %d is past the %d code points of its text", i, e.GetOffset(), n)
		}
		c := proto.CloneOf(e)
		c.Offset += w.offset
		abs[i] = c
	}
	return w.send(text, n, abs)
}

// Write implements io.Writer. It sends the complete UTF-8 text in p as a
// delta and holds back a trailing incomplete character for the next
// Write. Invalid UTF-8 is rejected and nothing of p is taken.
func (w *ResponseWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, ErrResponseClosed
	}
	data := p
	if len(w.partial) > 0 {
		data = append(w.partial[:len(w.partial):len(w.partial)], p...)
	}
	cut := completePrefix(data)
	if !utf8.Valid(data[:cut]) {
		return 0, ErrInvalidUTF8
	}
	if cut > 0 {
		text := string(data[:cut])
		if err := w.send(text, uint64(utf8.RuneCountInString(text)), nil); err != nil {
			return 0, err
		}
	}
	w.partial = append(w.partial[:0], data[cut:]...)
	return len(p), nil
}

// WriteString implements io.StringWriter.
func (w *ResponseWriter) WriteString(s string) (int, error) {
	return w.Write([]byte(s))
}

// completePrefix returns the length of b without a trailing incomplete
// UTF-8 sequence.
func completePrefix(b []byte) int {
	for i := len(b) - 1; i >= 0 && i >= len(b)-utf8.UTFMax; i-- {
		if utf8.RuneStart(b[i]) {
			if utf8.FullRune(b[i:]) {
				return len(b)
			}
			return i
		}
	}
	return len(b)
}

// send sends text, n code points long, at the current offset and
// advances it. Call it with w.mu held.
func (w *ResponseWriter) send(text string, n uint64, expressions []*soranav1.Expression) error {
	err := w.s.Send(&soranav1.AgentMessage{Payload: &soranav1.AgentMessage_ResponseDelta{ResponseDelta: &soranav1.ResponseDelta{
		ResponseId:  w.id,
		Offset:      w.offset,
		Text:        text,
		Expressions: expressions,
	}}})
	if err != nil {
		return err
	}
	w.offset += n
	return nil
}

// Done sends response.done: the Response's text is complete. It fails
// if a Write left an incomplete UTF-8 sequence.
func (w *ResponseWriter) Done() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrResponseClosed
	}
	if len(w.partial) > 0 {
		return fmt.Errorf("sorana: response %s ends in an incomplete UTF-8 sequence", w.id)
	}
	if err := w.s.Send(&soranav1.AgentMessage{Payload: &soranav1.AgentMessage_ResponseDone{
		ResponseDone: &soranav1.ResponseDone{ResponseId: w.id},
	}}); err != nil {
		return err
	}
	w.closed = true
	return nil
}

// Cancel sends response.cancel, withdrawing the Response at any stage,
// even after Done.
func (w *ResponseWriter) Cancel() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.s.Send(&soranav1.AgentMessage{Payload: &soranav1.AgentMessage_ResponseCancel{
		ResponseCancel: &soranav1.ResponseCancel{ResponseId: w.id},
	}}); err != nil {
		return err
	}
	w.closed = true
	w.partial = nil
	return nil
}
