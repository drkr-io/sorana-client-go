package sorana

import (
	"context"

	"google.golang.org/grpc"

	soranav1 "drkr.io/sorana/api/sorana/v1"
)

// CallControl brings calls into Sorana and manages their media keys. Its
// Principal needs the call-control scope. Media keys travel only on this
// service, never on the Agent stream.
type CallControl struct {
	c soranav1.CallControlClient
}

// NewCallControl returns a CallControl client on conn.
func NewCallControl(conn grpc.ClientConnInterface) *CallControl {
	return &CallControl{c: soranav1.NewCallControlClient(conn)}
}

// Attach brings the call jd describes into Sorana as a new Session and
// returns its ID. metadata is passed to the Agent in session.started
// uninterpreted. The daemon refuses Attach while no Agent is connected.
func (c *CallControl) Attach(ctx context.Context, jd *soranav1.JoinDescriptor, metadata map[string]string) (string, error) {
	r, err := c.c.Attach(ctx, &soranav1.AttachRequest{JoinDescriptor: jd, Metadata: metadata})
	if err != nil {
		return "", err
	}
	return r.GetSessionId(), nil
}

// Detach removes Sorana from the Session's call and ends the Session. It
// returns once the Session has stopped.
func (c *CallControl) Detach(ctx context.Context, sessionID string) error {
	_, err := c.c.Detach(ctx, &soranav1.DetachRequest{SessionId: sessionID})
	return err
}

// UpdateKeys replaces the Session's media encryption keys with keys.
func (c *CallControl) UpdateKeys(ctx context.Context, sessionID string, keys []*soranav1.MediaKey) error {
	_, err := c.c.UpdateKeys(ctx, &soranav1.UpdateKeysRequest{SessionId: sessionID, Keys: keys})
	return err
}
