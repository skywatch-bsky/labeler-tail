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
	"sync"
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
	// Nonpositive queue settings use depth 256 and PongTimeout respectively.
	QueueDepth     int
	EnqueueTimeout time.Duration
	onSessionEnd   func()
}

// ErrorFrameError preserves the relay's protocol error code and message.
// Code is named separately because Go reserves Error() for the error method.
type ErrorFrameError struct{ Code, Message string }

func (e *ErrorFrameError) Error() string { return fmt.Sprintf("relay error %s: %s", e.Code, e.Message) }

var errQueueOverload = errors.New("relay frame queue overloaded")

type decodedFrame struct {
	labels   *Labels
	service  *Service
	info     *Info
	protocol *events.ErrorFrame
}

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
	queueDepth := s.QueueDepth
	if queueDepth <= 0 {
		queueDepth = 256
	}
	enqueueTimeout := s.EnqueueTimeout
	if enqueueTimeout <= 0 {
		enqueueTimeout = pongTimeout
	}
	sessCtx, cancel := context.WithCancel(ctx)
	defer cancel()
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
	conn, resp, err := dialer.DialContext(sessCtx, u.String(), nil)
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
	var firstFault sync.Once
	var sessionErr error
	fail := func(err error) {
		firstFault.Do(func() {
			sessionErr = err
			cancel()
		})
	}
	// Serialize terminal-frame decoding with ping-failure admission, including
	// a control write that was already in flight when the frame arrived.
	var pingMu sync.Mutex
	pingStopped := make(chan struct{})
	stopPinging := func() {
		pingMu.Lock()
		defer pingMu.Unlock()
		close(pingStopped)
	}
	failPing := func(err error) {
		pingMu.Lock()
		defer pingMu.Unlock()
		select {
		case <-pingStopped:
			return
		default:
			fail(err)
		}
	}
	metrics.Connected.WithLabelValues(s.RelayHost).Set(1)
	var helpers sync.WaitGroup
	helpers.Add(2)
	go func() {
		defer helpers.Done()
		<-sessCtx.Done()
		conn.Close()
	}()
	go func() {
		defer helpers.Done()
		ticker := time.NewTicker(pingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-sessCtx.Done():
				return
			case <-pingStopped:
				return
			case <-ticker.C:
				select {
				case <-pingStopped:
					return
				default:
				}
				if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)); err != nil {
					failPing(fmt.Errorf("pinging relay: %w", err))
					return
				}
			}
		}
	}()
	queue := make(chan decodedFrame, queueDepth)
	var processing sync.WaitGroup
	processing.Add(2)
	go func() {
		defer processing.Done()
		defer close(queue)
		if err := s.readLoop(sessCtx, conn, queue, enqueueTimeout, &sawFrame, stopPinging); err != nil {
			fail(err)
		}
	}()
	go func() {
		defer processing.Done()
		for {
			if sessCtx.Err() != nil {
				return
			}
			select {
			case <-sessCtx.Done():
				return
			case frame, ok := <-queue:
				if !ok {
					return
				}
				if sessCtx.Err() != nil {
					return
				}
				if err := s.processFrame(sessCtx, frame); err != nil {
					fail(err)
					return
				}
			}
		}
	}()
	processing.Wait()
	cancel()
	helpers.Wait()
	metrics.Connected.WithLabelValues(s.RelayHost).Set(0)
	if s.onSessionEnd != nil {
		s.onSessionEnd()
	}
	if ctx.Err() != nil {
		return time.Since(started), sawPong.Load() || sawFrame.Load(), ctx.Err()
	}
	return time.Since(started), sawPong.Load() || sawFrame.Load(), sessionErr
}

func (s *Stream) readLoop(ctx context.Context, conn *websocket.Conn, queue chan<- decodedFrame, timeout time.Duration, sawFrame *atomic.Bool, stopPinging func()) error {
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
		var frame decodedFrame
		switch header.Op {
		case events.EvtKindMessage:
			frame, err = s.decodeMessage(header.MsgType, r)
		case events.EvtKindErrorFrame:
			frame.protocol = new(events.ErrorFrame)
			if err = frame.protocol.UnmarshalCBOR(r); err != nil {
				err = fmt.Errorf("decoding relay error: %w", err)
			}
		default:
			log.Printf("[%s] unknown relay op=%d", s.RelayHost, header.Op)
			continue
		}
		if err != nil {
			return err
		}
		if frame.protocol != nil {
			stopPinging()
		}
		sawFrame.Store(true)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case queue <- frame:
		default:
			timer := time.NewTimer(timeout)
			select {
			case queue <- frame:
				timer.Stop()
			case <-timer.C:
				return errQueueOverload
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
		// The worker reports protocol errors in order. Return here so a trailing
		// EOF cannot cancel the queued error before the worker handles it.
		if frame.protocol != nil {
			return nil
		}
	}
}

func (s *Stream) decodeMessage(kind string, r io.Reader) (decodedFrame, error) {
	var frame decodedFrame
	var err error
	switch kind {
	case "#labels":
		frame.labels = new(Labels)
		err = frame.labels.UnmarshalCBOR(r)
	case "#service":
		frame.service = new(Service)
		err = frame.service.UnmarshalCBOR(r)
	case "#info":
		frame.info = new(Info)
		err = frame.info.UnmarshalCBOR(r)
	default:
		log.Printf("[%s] unknown relay message type=%s", s.RelayHost, kind)
	}
	if err != nil {
		return frame, fmt.Errorf("decoding relay %s: %w", kind, err)
	}
	return frame, nil
}

func (s *Stream) handleMessage(ctx context.Context, kind string, r io.Reader) error {
	frame, err := s.decodeMessage(kind, r)
	if err != nil {
		return err
	}
	return s.processFrame(ctx, frame)
}

func (s *Stream) processFrame(ctx context.Context, frame decodedFrame) error {
	switch {
	case frame.protocol != nil:
		return &ErrorFrameError{Code: frame.protocol.Error, Message: frame.protocol.Message}
	case frame.labels != nil:
		evt := frame.labels
		if _, ok := s.DIDs[evt.Src]; ok {
			if err := s.Sink.ProcessRelayLabelBatch(ctx, s.RelayHost, evt.Src, evt.UpstreamSeq, evt.Seq, evt.Labels); err != nil {
				return fmt.Errorf("persisting relay labels: %w", err)
			}
		} else if err := s.Sink.UpdateRelayCursor(ctx, s.RelayHost, evt.Seq); err != nil {
			return fmt.Errorf("persisting filtered relay cursor: %w", err)
		}
	case frame.service != nil:
		evt := frame.service
		log.Printf("[%s] service: src=%s op=%s collection=%s", s.RelayHost, evt.Src, evt.Op, evt.Collection)
		if err := s.Sink.UpdateRelayCursor(ctx, s.RelayHost, evt.Seq); err != nil {
			return fmt.Errorf("persisting service cursor: %w", err)
		}
	case frame.info != nil:
		evt := frame.info
		message := ""
		if evt.Message != nil {
			message = *evt.Message
		}
		log.Printf("[%s] info: name=%s message=%s", s.RelayHost, evt.Name, message)
	}
	return nil
}
