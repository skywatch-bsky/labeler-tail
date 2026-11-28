// pattern: Imperative Shell
package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/events"
	"github.com/gorilla/websocket"
	"github.com/skywatch-bsky/label-consumer/internal/backoff"
	"github.com/skywatch-bsky/label-consumer/internal/metrics"
)

type Sink interface {
	ReadRelayCursor(context.Context, string) (*int64, error)
	UpdateRelayCursor(context.Context, string, int64) error
	ProcessRelayLabelBatch(context.Context, string, string, int64, int64, []*comatproto.LabelDefs_Label) error
}

type Stream struct {
	RelayHost string
	DIDs      map[string]struct{}
	Sink      Sink
	Retry     *backoff.Retry
	Dialer    *websocket.Dialer
	// HealthyAfter requires a session this long plus at least one pong or
	// decoded frame. A stalled open connection does not reset retry delays.
	HealthyAfter time.Duration
	// Nonpositive liveness timings use defaults: 60s for pongs, one third of
	// that for pings, and 10s for control writes. PingInterval must be shorter
	// than PongTimeout so a quiet but responsive relay stays connected.
	PingInterval time.Duration
	PongTimeout  time.Duration
	WriteTimeout time.Duration
	onSessionEnd func()
}

// ErrorFrameError preserves the relay's protocol error code and message.
// Code is named separately because Go reserves Error() for the error method.
type ErrorFrameError struct{ Code, Message string }

func (e *ErrorFrameError) Error() string { return fmt.Sprintf("relay error %s: %s", e.Code, e.Message) }

// Run reconnects from durable progress until its context ends.
func (s *Stream) Run(ctx context.Context) error {
	retry := s.Retry
	if retry == nil {
		retry = backoff.New(backoff.Config{Jitter: 0.2}, nil)
	}
	healthyAfter := s.HealthyAfter
	if healthyAfter <= 0 {
		healthyAfter = 60 * time.Second
	}
	omitCursor := false
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		cursor, err := s.Sink.ReadRelayCursor(ctx, s.RelayHost)
		var duration time.Duration
		var live bool
		if err == nil {
			if cursor == nil {
				zero := int64(0)
				cursor = &zero
			}
			if omitCursor {
				cursor = nil
			}
			duration, live, err = s.session(ctx, cursor)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if duration >= healthyAfter && live {
			retry.Reset()
		}
		var frameErr *ErrorFrameError
		omitCursor = errors.As(err, &frameErr) && frameErr.Code == "FutureCursor"
		if omitCursor {
			log.Printf("[%s] warning: FutureCursor; reconnecting at relay head may leave a historical gap", s.RelayHost)
		}
		log.Printf("[%s] relay session ended: %v", s.RelayHost, err)
		metrics.Reconnects.WithLabelValues(s.RelayHost).Inc()
		if err := retry.Wait(ctx); err != nil {
			return err
		}
	}
}

func (s *Stream) session(ctx context.Context, cursor *int64) (time.Duration, bool, error) {
	pongTimeout := s.PongTimeout
	if pongTimeout <= 0 {
		pongTimeout = 60 * time.Second
	}
	pingInterval := s.PingInterval
	if pingInterval <= 0 {
		pingInterval = pongTimeout / 3
	}
	if pingInterval <= 0 || pingInterval >= pongTimeout {
		return 0, false, errors.New("relay ping interval must be positive and shorter than pong timeout")
	}
	writeTimeout := s.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = 10 * time.Second
	}
	u := url.URL{Scheme: "wss", Host: s.RelayHost, Path: "/xrpc/community.labeler.sync.subscribeLabelers"}
	if cursor != nil {
		q := u.Query()
		q.Set("cursor", strconv.FormatInt(*cursor, 10))
		u.RawQuery = q.Encode()
	}
	dialer := s.Dialer
	if dialer == nil {
		dialer = websocket.DefaultDialer
	}
	conn, resp, err := dialer.DialContext(ctx, u.String(), nil)
	if resp != nil && resp.Body != nil {
		resp.Body.Close()
	}
	if err != nil {
		return 0, false, fmt.Errorf("dialing relay: %w", err)
	}
	started := time.Now()
	if err := conn.SetReadDeadline(time.Now().Add(pongTimeout)); err != nil {
		conn.Close()
		return 0, false, fmt.Errorf("setting relay read deadline: %w", err)
	}
	var sawPong, sawFrame atomic.Bool
	conn.SetPongHandler(func(string) error {
		sawPong.Store(true)
		return conn.SetReadDeadline(time.Now().Add(pongTimeout))
	})
	metrics.Connected.WithLabelValues(s.RelayHost).Set(1)
	sessionDone := make(chan struct{})
	watcherDone := make(chan struct{})
	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		ticker := time.NewTicker(pingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-sessionDone:
				return
			case <-ticker.C:
				// WriteControl is safe alongside reads and bounds a blocked write.
				if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)); err != nil {
					log.Printf("[%s] pinging relay: %v", s.RelayHost, err)
					conn.Close()
					return
				}
			}
		}
	}()
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			conn.Close()
		case <-sessionDone:
		}
	}()
	defer func() {
		conn.Close()
		close(sessionDone)
		<-watcherDone
		<-pingDone
		metrics.Connected.WithLabelValues(s.RelayHost).Set(0)
		if s.onSessionEnd != nil {
			s.onSessionEnd()
		}
	}()
	err = s.readLoop(ctx, conn, &sawFrame)
	return time.Since(started), sawPong.Load() || sawFrame.Load(), err
}

func (s *Stream) readLoop(ctx context.Context, conn *websocket.Conn, sawFrame *atomic.Bool) error {
	for {
		mt, r, err := conn.NextReader()
		if err != nil {
			return fmt.Errorf("reading relay frame: %w", err)
		}
		if mt != websocket.BinaryMessage {
			log.Printf("[%s] skipping non-binary frame", s.RelayHost)
			continue
		}
		var header events.EventHeader
		if err := header.UnmarshalCBOR(r); err != nil {
			return fmt.Errorf("decoding relay header: %w", err)
		}
		switch header.Op {
		case events.EvtKindMessage:
			if err := s.handleMessage(ctx, header.MsgType, r); err != nil {
				return err
			}
		case events.EvtKindErrorFrame:
			var frame events.ErrorFrame
			if err := frame.UnmarshalCBOR(r); err != nil {
				return fmt.Errorf("decoding relay error: %w", err)
			}
			sawFrame.Store(true)
			return &ErrorFrameError{Code: frame.Error, Message: frame.Message}
		default:
			log.Printf("[%s] unknown relay op=%d", s.RelayHost, header.Op)
			continue
		}
		sawFrame.Store(true)
	}
}

func (s *Stream) handleMessage(ctx context.Context, kind string, r io.Reader) error {
	switch kind {
	case "#labels":
		var evt Labels
		if err := evt.UnmarshalCBOR(r); err != nil {
			return fmt.Errorf("decoding relay labels: %w", err)
		}
		if _, ok := s.DIDs[evt.Src]; ok {
			if err := s.Sink.ProcessRelayLabelBatch(ctx, s.RelayHost, evt.Src, evt.UpstreamSeq, evt.Seq, evt.Labels); err != nil {
				return fmt.Errorf("persisting relay labels: %w", err)
			}
		} else if err := s.Sink.UpdateRelayCursor(ctx, s.RelayHost, evt.Seq); err != nil {
			return fmt.Errorf("persisting filtered relay cursor: %w", err)
		}
	case "#service":
		var evt Service
		if err := evt.UnmarshalCBOR(r); err != nil {
			return fmt.Errorf("decoding relay service: %w", err)
		}
		log.Printf("[%s] service: src=%s op=%s collection=%s", s.RelayHost, evt.Src, evt.Op, evt.Collection)
		if err := s.Sink.UpdateRelayCursor(ctx, s.RelayHost, evt.Seq); err != nil {
			return fmt.Errorf("persisting service cursor: %w", err)
		}
	case "#info":
		var evt Info
		if err := evt.UnmarshalCBOR(r); err != nil {
			return fmt.Errorf("decoding relay info: %w", err)
		}
		message := ""
		if evt.Message != nil {
			message = *evt.Message
		}
		log.Printf("[%s] info: name=%s message=%s", s.RelayHost, evt.Name, message)
	default:
		log.Printf("[%s] unknown relay message type=%s", s.RelayHost, kind)
	}
	return nil
}
