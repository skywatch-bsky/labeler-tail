// pattern: Imperative Shell
package consumer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/url"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/events"
	"github.com/gorilla/websocket"

	"github.com/skywatch-bsky/label-consumer/internal/metrics"
)

// Store persists each ordered batch and its cursor atomically.
type Store interface {
	ReadDirectCursor(ctx context.Context, labelerDID, endpoint string) (*int64, error)
	ProcessLabelBatch(ctx context.Context, labelerHost, labelerDID string, seq int64, labels []*comatproto.LabelDefs_Label) error
}

// Consumer uses InitialCursor only when no stored cursor exists. Nil falls back to
// cursor zero so a fresh backfill replays retained history rather than going live.
type Consumer struct {
	Host          string
	LabelerDID    string
	Store         Store
	InitialCursor *int64
	TargetSeq     *int64
	IdleTimeout   time.Duration
	Dialer        *websocket.Dialer
	// OnProgress runs synchronously after each successful batch, including stale batches.
	OnProgress   func(seq int64)
	onSessionEnd func()
}

// Run performs one backfill subscription session. The runner owns retries and
// wall-clock deadlines; this session stops after persisting its target batch or,
// without a target, when the stream becomes idle.
func (c *Consumer) Run(ctx context.Context) error {
	if c.Store == nil {
		return errors.New("consumer store is required")
	}
	cursor, err := c.resolveCursor(ctx)
	if err != nil {
		return fmt.Errorf("resolving cursor: %w", err)
	}

	conn, err := c.dial(ctx, cursor)
	if err != nil {
		return fmt.Errorf("dialing %s: %w", c.Host, err)
	}
	defer func() {
		conn.Close()
		metrics.Connected.WithLabelValues(c.Host).Set(0)
	}()

	sessionDone := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			conn.Close()
		case <-sessionDone:
		}
	}()
	defer func() {
		close(sessionDone)
		<-watcherDone
		if c.onSessionEnd != nil {
			c.onSessionEnd()
		}
	}()

	log.Printf("[%s] connected, cursor=%d", c.Host, cursorValue(cursor))
	return c.readLoop(ctx, conn)
}

func cursorValue(cursor *int64) int64 {
	if cursor == nil {
		return 0
	}
	return *cursor
}

func (c *Consumer) resolveCursor(ctx context.Context) (*int64, error) {
	cursor, err := c.Store.ReadDirectCursor(ctx, c.LabelerDID, c.Host)
	if err != nil {
		return nil, err
	}
	if cursor != nil {
		return cursor, nil
	}
	if c.InitialCursor != nil {
		return c.InitialCursor, nil
	}
	zero := int64(0)
	return &zero, nil
}

func (c *Consumer) dial(ctx context.Context, cursor *int64) (*websocket.Conn, error) {
	u := url.URL{
		Scheme: "wss",
		Host:   c.Host,
		Path:   "/xrpc/com.atproto.label.subscribeLabels",
	}
	if cursor != nil {
		q := u.Query()
		q.Set("cursor", fmt.Sprintf("%d", *cursor))
		u.RawQuery = q.Encode()
	}

	dialer := c.Dialer
	if dialer == nil {
		dialer = websocket.DefaultDialer
	}
	conn, response, err := dialer.DialContext(ctx, u.String(), nil)
	if err != nil {
		if response != nil && response.Body != nil {
			response.Body.Close()
		}
		return nil, err
	}
	metrics.Connected.WithLabelValues(c.Host).Set(1)
	return conn, nil
}

func (c *Consumer) readLoop(ctx context.Context, conn *websocket.Conn) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if c.IdleTimeout > 0 {
			if err := conn.SetReadDeadline(time.Now().Add(c.IdleTimeout)); err != nil {
				return fmt.Errorf("setting read deadline: %w", err)
			}
		}
		mt, r, err := conn.NextReader()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			var timeout net.Error
			if errors.As(err, &timeout) && timeout.Timeout() && c.TargetSeq == nil {
				return nil
			}
			return fmt.Errorf("reading message: %w", err)
		}

		if mt != websocket.BinaryMessage {
			log.Printf("[%s] skipping non-binary message type=%d", c.Host, mt)
			continue
		}

		var header events.EventHeader
		if err := header.UnmarshalCBOR(r); err != nil {
			return fmt.Errorf("decoding header: %w", err)
		}

		switch header.Op {
		case events.EvtKindMessage:
			drained, err := c.handleMessage(ctx, header.MsgType, r)
			if err != nil {
				return err
			}
			if drained {
				return nil
			}
		case events.EvtKindErrorFrame:
			var errframe events.ErrorFrame
			if err := errframe.UnmarshalCBOR(r); err != nil {
				return fmt.Errorf("decoding error frame from %s: %w", c.Host, err)
			}
			return fmt.Errorf("error frame from %s: %s: %s", c.Host, errframe.Error, errframe.Message)
		default:
			log.Printf("[%s] unknown op=%d", c.Host, header.Op)
		}
	}
}

func (c *Consumer) handleMessage(ctx context.Context, msgType string, r io.Reader) (bool, error) {
	switch msgType {
	case "#labels":
		seq, labels, err := decodeDirectLabels(r)
		if err != nil {
			return false, fmt.Errorf("decoding #labels: %w", err)
		}
		if err := c.Store.ProcessLabelBatch(ctx, c.Host, c.LabelerDID, seq, labels); err != nil {
			return false, fmt.Errorf("processing label batch seq=%d: %w", seq, err)
		}
		log.Printf("[%s] processed seq=%d labels=%d", c.Host, seq, len(labels))
		if c.OnProgress != nil {
			c.OnProgress(seq)
		}
		return c.TargetSeq != nil && seq >= *c.TargetSeq, nil
	case "#info":
		var info comatproto.LabelSubscribeLabels_Info
		if err := info.UnmarshalCBOR(r); err != nil {
			return false, fmt.Errorf("decoding #info: %w", err)
		}
		msg := ""
		if info.Message != nil {
			msg = *info.Message
		}
		log.Printf("[%s] info: name=%s message=%s", c.Host, info.Name, msg)
	default:
		log.Printf("[%s] unhandled message type: %s", c.Host, msgType)
	}
	return false, nil
}
