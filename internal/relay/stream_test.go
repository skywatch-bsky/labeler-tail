package relay

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/events"
	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/skywatch-bsky/label-consumer/internal/backoff"
	"github.com/skywatch-bsky/label-consumer/internal/metrics"
)

type sinkCall struct {
	host, did     string
	upstream, seq int64
	labels        []*comatproto.LabelDefs_Label
}
type memorySink struct {
	mu       sync.Mutex
	cursor   *int64
	calls    []sinkCall
	fail     bool
	recorded chan struct{}
}

func (m *memorySink) ReadRelayCursor(context.Context, string) (*int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cursor == nil {
		return nil, nil
	}
	v := *m.cursor
	return &v, nil
}
func (m *memorySink) UpdateRelayCursor(_ context.Context, host string, seq int64) error {
	return m.record(sinkCall{host: host, seq: seq})
}
func (m *memorySink) ProcessRelayLabelBatch(_ context.Context, host, did string, upstream, seq int64, labels []*comatproto.LabelDefs_Label) error {
	return m.record(sinkCall{host, did, upstream, seq, labels})
}
func (m *memorySink) record(c sinkCall) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.recorded != nil {
		defer func() { m.recorded <- struct{}{} }()
	}
	if m.fail {
		return errors.New("sink failed")
	}
	m.calls = append(m.calls, c)
	v := c.seq
	m.cursor = &v
	return nil
}
func (m *memorySink) snapshot() []sinkCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]sinkCall(nil), m.calls...)
}

type cborWriter interface{ MarshalCBOR(io.Writer) error }

func relayFrame(t *testing.T, kind string, body cborWriter) []byte {
	t.Helper()
	var b bytes.Buffer
	op := int64(events.EvtKindMessage)
	if kind == "error" {
		op = events.EvtKindErrorFrame
		kind = ""
	}
	h := events.EventHeader{Op: op, MsgType: kind}
	if err := h.MarshalCBOR(&b); err != nil {
		t.Fatal(err)
	}
	if err := body.MarshalCBOR(&b); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}
func relayServer(t *testing.T, handler func(*websocket.Conn, *http.Request)) (string, *websocket.Dialer) {
	t.Helper()
	upgrader := websocket.Upgrader{}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		handler(c, r)
	}))
	t.Cleanup(srv.Close)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	return strings.TrimPrefix(srv.URL, "https://"), &websocket.Dialer{TLSClientConfig: &tls.Config{RootCAs: roots}, HandshakeTimeout: time.Second}
}
func runRelay(t *testing.T, s *Stream, ctx context.Context) <-chan error {
	t.Helper()
	ch := make(chan error, 1)
	go func() { ch <- s.Run(ctx) }()
	return ch
}
func awaitRelay(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("relay did not stop")
		return nil
	}
}

func TestLabelsForConfiguredDIDPersisted(t *testing.T) {
	labels := []*comatproto.LabelDefs_Label{{Src: "did:plc:a", Uri: "at://a/post/1", Val: "spam", Cts: "2026-01-01T00:00:00Z"}}
	sink := &memorySink{}
	s := &Stream{RelayHost: "relay", DIDs: map[string]struct{}{"did:plc:a": {}}, Sink: sink}
	var b bytes.Buffer
	evt := Labels{Seq: 42, Src: "did:plc:a", UpstreamSeq: 7, Labels: labels}
	if err := evt.MarshalCBOR(&b); err != nil {
		t.Fatal(err)
	}
	if err := s.handleMessage(context.Background(), "#labels", &b); err != nil {
		t.Fatal(err)
	}
	want := []sinkCall{{"relay", "did:plc:a", 7, 42, labels}}
	if !reflect.DeepEqual(sink.snapshot(), want) {
		t.Fatalf("calls=%+v", sink.snapshot())
	}
}
func TestLabelsForOtherDIDOnlyAdvancesCursor(t *testing.T) {
	assertCursorFrame(t, "#labels", &Labels{Seq: 9, Src: "other", UpstreamSeq: 4}, 9)
}
func TestServiceFrameAdvancesCursorOnly(t *testing.T) {
	assertCursorFrame(t, "#service", &Service{Seq: 10, Src: "other", Op: "update"}, 10)
}
func assertCursorFrame(t *testing.T, kind string, evt cborWriter, seq int64) {
	t.Helper()
	sink := &memorySink{}
	s := &Stream{RelayHost: "relay", Sink: sink}
	var b bytes.Buffer
	if err := evt.MarshalCBOR(&b); err != nil {
		t.Fatal(err)
	}
	if err := s.handleMessage(context.Background(), kind, &b); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(sink.snapshot(), []sinkCall{{host: "relay", seq: seq}}) {
		t.Fatalf("calls=%+v", sink.snapshot())
	}
}
func TestInfoFrameLoggedNoSinkCall(t *testing.T) {
	var output bytes.Buffer
	old := log.Writer()
	log.SetOutput(&output)
	defer log.SetOutput(old)
	sink := &memorySink{}
	s := &Stream{RelayHost: "relay", Sink: sink}
	var b bytes.Buffer
	msg := "history pruned"
	evt := Info{Name: "OutdatedCursor", Message: &msg}
	if err := evt.MarshalCBOR(&b); err != nil {
		t.Fatal(err)
	}
	if err := s.handleMessage(context.Background(), "#info", &b); err != nil {
		t.Fatal(err)
	}
	if len(sink.snapshot()) != 0 || !strings.Contains(output.String(), "OutdatedCursor") || !strings.Contains(output.String(), msg) {
		t.Fatalf("calls=%v log=%s", sink.snapshot(), output.String())
	}
}
func TestFutureCursorErrorReconnectsWithoutCursor(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var queries []string
	frame := relayFrame(t, "error", &events.ErrorFrame{Error: "FutureCursor", Message: "ahead"})
	host, dialer := relayServer(t, func(c *websocket.Conn, r *http.Request) {
		queries = append(queries, r.URL.RawQuery)
		if len(queries) == 1 {
			c.WriteMessage(websocket.BinaryMessage, frame)
		} else {
			cancel()
		}
	})
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: &memorySink{}, Retry: instantRetry()}
	awaitRelay(t, runRelay(t, s, ctx))
	if !reflect.DeepEqual(queries, []string{"cursor=0", ""}) {
		t.Fatalf("queries=%v", queries)
	}
}
func TestReconnectResumesFromSavedCursor(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := &memorySink{recorded: make(chan struct{}, 2)}
	var queries []string
	first := relayFrame(t, "#labels", &Labels{Seq: 12, Src: "a", UpstreamSeq: 3})
	second := relayFrame(t, "#labels", &Labels{Seq: 13, Src: "a", UpstreamSeq: 4})
	host, dialer := relayServer(t, func(c *websocket.Conn, r *http.Request) {
		queries = append(queries, r.URL.RawQuery)
		if len(queries) == 1 {
			c.WriteMessage(websocket.BinaryMessage, first)
			select {
			case <-sink.recorded:
			case <-ctx.Done():
			}
		} else {
			c.WriteMessage(websocket.BinaryMessage, second)
			c.ReadMessage()
		}
	})
	retry := backoff.New(backoff.Config{}, func(context.Context, time.Duration) error {
		if len(sink.snapshot()) == 2 {
			cancel()
			return context.Canceled
		}
		return nil
	})
	s := &Stream{RelayHost: host, Dialer: dialer, DIDs: map[string]struct{}{"a": {}}, Sink: sink, Retry: retry, onSessionEnd: func() {
		if len(sink.snapshot()) == 2 {
			cancel()
		}
	}}
	done := runRelay(t, s, ctx)
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for len(sink.snapshot()) < 2 {
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatal("second batch not persisted")
		}
	}
	cancel()
	awaitRelay(t, done)
	if !reflect.DeepEqual(queries, []string{"cursor=0", "cursor=12"}) {
		t.Fatalf("queries=%v", queries)
	}
	if calls := sink.snapshot(); len(calls) != 2 || calls[1].seq != 13 {
		t.Fatalf("calls=%+v", calls)
	}
}
func TestSilentPeerReconnectsFromSavedCursor(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := &memorySink{}
	queries := make(chan string, 4)
	pings := make(chan struct{}, 1)
	frame := relayFrame(t, "#labels", &Labels{Seq: 42, Src: "a", UpstreamSeq: 7})
	var attempts sync.Mutex
	count := 0
	host, dialer := relayServer(t, func(c *websocket.Conn, r *http.Request) {
		attempts.Lock()
		count++
		first := count == 1
		attempts.Unlock()
		queries <- r.URL.RawQuery
		if first {
			if err := c.WriteMessage(websocket.BinaryMessage, frame); err != nil {
				return
			}
			// Read the probes but deliberately never answer them, leaving the
			// websocket open until the client's liveness deadline closes it.
			c.SetPingHandler(func(string) error {
				select {
				case pings <- struct{}{}:
				default:
				}
				return nil
			})
		}
		c.ReadMessage()
	})
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: sink, DIDs: map[string]struct{}{"a": {}}, Retry: instantRetry(),
		PingInterval: 20 * time.Millisecond, PongTimeout: 200 * time.Millisecond, WriteTimeout: 100 * time.Millisecond}
	done := runRelay(t, s, ctx)
	defer func() { cancel(); awaitRelay(t, done) }()
	for _, want := range []string{"cursor=0", "cursor=42"} {
		select {
		case got := <-queries:
			if got != want {
				t.Fatalf("query=%q want=%q", got, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("silent peer did not reconnect")
		}
	}
	select {
	case <-pings:
	default:
		t.Fatal("client did not actively ping the silent peer")
	}
	if calls := sink.snapshot(); len(calls) != 1 || calls[0].seq != 42 {
		t.Fatalf("calls=%+v", calls)
	}
}

func TestQuietPeerWithPongsStaysConnected(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	connections := make(chan struct{}, 8)
	pings := make(chan time.Time, 128)
	host, dialer := relayServer(t, func(c *websocket.Conn, r *http.Request) {
		connections <- struct{}{}
		c.SetPingHandler(func(payload string) error {
			if err := c.WriteControl(websocket.PongMessage, []byte(payload), time.Now().Add(time.Second)); err != nil {
				return err
			}
			select {
			case pings <- time.Now():
			default:
			}
			return nil
		})
		// No application frames: only pongs can keep this connection alive.
		c.ReadMessage()
	})
	const pongTimeout = 200 * time.Millisecond
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: &memorySink{}, Retry: instantRetry(),
		PingInterval: 20 * time.Millisecond, PongTimeout: pongTimeout, WriteTimeout: 100 * time.Millisecond}
	done := runRelay(t, s, ctx)
	defer func() { cancel(); awaitRelay(t, done) }()
	select {
	case <-connections:
	case <-time.After(3 * time.Second):
		t.Fatal("not connected")
	}
	var firstPing time.Time
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case <-connections:
			t.Fatal("quiet pong-responsive connection reconnected")
		case now := <-pings:
			if firstPing.IsZero() {
				firstPing = now
			}
			// Observe real probes over multiple read-deadline windows.
			if now.Sub(firstPing) >= 3*pongTimeout {
				if got := testutil.ToFloat64(metrics.Reconnects.WithLabelValues(host)); got != 0 {
					t.Fatalf("reconnects=%v", got)
				}
				return
			}
		case <-deadline.C:
			t.Fatal("did not observe sustained ping/pong traffic")
		}
	}
}

func TestCtxCancelReturnsPromptly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	connected := make(chan struct{})
	host, dialer := relayServer(t, func(c *websocket.Conn, r *http.Request) { close(connected); c.ReadMessage() })
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: &memorySink{}, Retry: instantRetry()}
	done := runRelay(t, s, ctx)
	select {
	case <-connected:
	case <-time.After(3 * time.Second):
		t.Fatal("not connected")
	}
	cancel()
	if err := awaitRelay(t, done); err != context.Canceled {
		t.Fatalf("err=%v", err)
	}
}
func TestBadCBORReconnects(t *testing.T)          { testFailingSessions(t, []byte{0xff}, 1) }
func TestReconnectCounterIncrements(t *testing.T) { testFailingSessions(t, []byte{0xff}, 1) }
func testFailingSessions(t *testing.T, frame []byte, n int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	host, dialer := relayServer(t, func(c *websocket.Conn, r *http.Request) { c.WriteMessage(websocket.BinaryMessage, frame) })
	before := testutil.ToFloat64(metrics.Reconnects.WithLabelValues(host))
	waits := 0
	retry := backoff.New(backoff.Config{}, func(context.Context, time.Duration) error {
		waits++
		if waits == n {
			cancel()
			return context.Canceled
		}
		return nil
	})
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: &memorySink{}, Retry: retry}
	awaitRelay(t, runRelay(t, s, ctx))
	if got := testutil.ToFloat64(metrics.Reconnects.WithLabelValues(host)) - before; got != float64(n) {
		t.Fatalf("reconnects=%v", got)
	}
}
func TestConnectedGaugeLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	observed := make(chan float64, 1)
	frame := relayFrame(t, "#info", &Info{Name: "ready"})
	host, dialer := relayServer(t, func(c *websocket.Conn, r *http.Request) {
		c.WriteMessage(websocket.BinaryMessage, frame)
		c.ReadMessage()
	})
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: &memorySink{}, Retry: instantRetry()}
	// Wait for the gauge itself, because a successful server-side upgrade precedes client setup.
	done := runRelay(t, s, ctx)
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if v := testutil.ToFloat64(metrics.Connected.WithLabelValues(host)); v == 1 {
					observed <- v
					return
				}
			}
		}
	}()
	select {
	case <-observed:
	case <-time.After(3 * time.Second):
		t.Fatal("connected gauge never reached 1")
	}
	cancel()
	awaitRelay(t, done)
	if got := testutil.ToFloat64(metrics.Connected.WithLabelValues(host)); got != 0 {
		t.Fatalf("connected=%v", got)
	}
}
func TestBackoffGrowsAcrossAcceptThenCloseSessions(t *testing.T) { testSessionBackoff(t, false) }
func TestHealthySessionResetsBackoff(t *testing.T)               { testSessionBackoff(t, true) }
func TestSessionWatcherExitsAfterSession(t *testing.T)           { testSessionBackoff(t, false) }
func testSessionBackoff(t *testing.T, healthy bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := 0
	sink := &memorySink{recorded: make(chan struct{}, 1)}
	frame := relayFrame(t, "#labels", &Labels{Seq: 1, Src: "a"})
	host, dialer := relayServer(t, func(c *websocket.Conn, r *http.Request) {
		sessions++
		if healthy && sessions == 3 {
			c.WriteMessage(websocket.BinaryMessage, frame)
			select {
			case <-sink.recorded:
			case <-ctx.Done():
				return
			}
			timer := time.NewTimer(10 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
			}
		}
	})
	var waits []time.Duration
	retry := backoff.New(backoff.Config{Base: time.Millisecond, Factor: 2, Cap: time.Second}, func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		if len(waits) == 3 {
			cancel()
			return context.Canceled
		}
		return nil
	})
	ended := 0
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: sink, Retry: retry, HealthyAfter: 5 * time.Millisecond, onSessionEnd: func() { ended++ }}
	awaitRelay(t, runRelay(t, s, ctx))
	want := []time.Duration{time.Millisecond, 2 * time.Millisecond, 4 * time.Millisecond}
	if healthy {
		want[2] = time.Millisecond
	}
	if !reflect.DeepEqual(waits, want) || ended != 3 {
		t.Fatalf("waits=%v want=%v ended=%d", waits, want, ended)
	}
}
func TestSinkFailureReconnectsFromPreviousCursor(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	saved := int64(8)
	sink := &memorySink{cursor: &saved, fail: true, recorded: make(chan struct{}, 2)}
	frame := relayFrame(t, "#labels", &Labels{Seq: 9, Src: "a", UpstreamSeq: 2})
	var queries []string
	host, dialer := relayServer(t, func(c *websocket.Conn, r *http.Request) {
		queries = append(queries, r.URL.RawQuery)
		c.WriteMessage(websocket.BinaryMessage, frame)
		select {
		case <-sink.recorded:
		case <-ctx.Done():
		}
	})
	attempts := 0
	retry := backoff.New(backoff.Config{}, func(context.Context, time.Duration) error {
		attempts++
		if attempts == 1 {
			sink.mu.Lock()
			sink.fail = false
			sink.mu.Unlock()
			return nil
		}
		cancel()
		return context.Canceled
	})
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: sink, DIDs: map[string]struct{}{"a": {}}, Retry: retry}
	awaitRelay(t, runRelay(t, s, ctx))
	if !reflect.DeepEqual(queries, []string{"cursor=8", "cursor=8"}) {
		t.Fatalf("queries=%v", queries)
	}
	if calls := sink.snapshot(); len(calls) != 1 || calls[0].seq != 9 {
		t.Fatalf("calls=%+v", calls)
	}
}

type blockingSink struct {
	*memorySink
	gate    chan struct{}
	entered chan struct{}
	exited  chan struct{}
	once    sync.Once
	failSeq int64
}

func newBlockingSink() *blockingSink {
	return &blockingSink{memorySink: &memorySink{recorded: make(chan struct{}, 64)}, gate: make(chan struct{}), entered: make(chan struct{}), exited: make(chan struct{})}
}

func (s *blockingSink) ProcessRelayLabelBatch(ctx context.Context, host, did string, upstream, seq int64, labels []*comatproto.LabelDefs_Label) error {
	blocked := false
	s.once.Do(func() { close(s.entered); blocked = true })
	if blocked {
		defer close(s.exited)
		select {
		case <-s.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if seq == s.failSeq {
		return errors.New("sink failed")
	}
	return s.memorySink.ProcessRelayLabelBatch(ctx, host, did, upstream, seq, labels)
}

func awaitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("signal did not arrive")
	}
}

func TestSilentPeerDoesNotResetBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	host, dialer := relayServer(t, func(c *websocket.Conn, _ *http.Request) {
		c.SetPingHandler(func(string) error { return nil })
		c.ReadMessage()
	})
	var waits []time.Duration
	retry := backoff.New(backoff.Config{Base: time.Millisecond, Factor: 2, Cap: time.Second}, func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		if len(waits) == 3 {
			cancel()
			return context.Canceled
		}
		return nil
	})
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: &memorySink{}, Retry: retry, HealthyAfter: 150 * time.Millisecond, PongTimeout: 150 * time.Millisecond, PingInterval: 20 * time.Millisecond}
	awaitRelay(t, runRelay(t, s, ctx))
	if want := []time.Duration{time.Millisecond, 2 * time.Millisecond, 4 * time.Millisecond}; !reflect.DeepEqual(waits, want) {
		t.Fatalf("waits=%v want=%v", waits, want)
	}
}

func TestPongOnlySessionResetsBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var attempts int
	host, dialer := relayServer(t, func(c *websocket.Conn, _ *http.Request) {
		attempts++
		if attempts != 3 {
			return
		}
		// Control frames are processed by ReadMessage, including default pong replies.
		timer := time.AfterFunc(120*time.Millisecond, func() { c.Close() })
		defer timer.Stop()
		c.ReadMessage()
	})
	var waits []time.Duration
	retry := backoff.New(backoff.Config{Base: time.Millisecond, Factor: 2, Cap: time.Second}, func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		if len(waits) == 3 {
			cancel()
			return context.Canceled
		}
		return nil
	})
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: &memorySink{}, Retry: retry, HealthyAfter: 60 * time.Millisecond, PongTimeout: time.Second, PingInterval: 10 * time.Millisecond}
	awaitRelay(t, runRelay(t, s, ctx))
	if want := []time.Duration{time.Millisecond, 2 * time.Millisecond, time.Millisecond}; !reflect.DeepEqual(waits, want) {
		t.Fatalf("waits=%v want=%v", waits, want)
	}
}

func TestSlowSinkBeyondPongTimeoutStaysConnected(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := newBlockingSink()
	pings := make(chan time.Time, 128)
	frames := [][]byte{}
	for seq := int64(1); seq <= 3; seq++ {
		frames = append(frames, relayFrame(t, "#labels", &Labels{Seq: seq, Src: "a"}))
	}
	host, dialer := relayServer(t, func(c *websocket.Conn, _ *http.Request) {
		c.SetPingHandler(func(payload string) error {
			err := c.WriteControl(websocket.PongMessage, []byte(payload), time.Now().Add(time.Second))
			select {
			case pings <- time.Now():
			default:
			}
			return err
		})
		for _, f := range frames {
			if c.WriteMessage(websocket.BinaryMessage, f) != nil {
				return
			}
		}
		c.ReadMessage()
	})
	const timeout = 150 * time.Millisecond
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: sink, DIDs: map[string]struct{}{"a": {}}, Retry: instantRetry(), QueueDepth: 8, PongTimeout: timeout, PingInterval: 15 * time.Millisecond, EnqueueTimeout: 3 * time.Second}
	before := testutil.ToFloat64(metrics.Reconnects.WithLabelValues(host))
	done := runRelay(t, s, ctx)
	defer func() { cancel(); awaitRelay(t, done) }()
	awaitSignal(t, sink.entered)
	started := time.Now()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for time.Since(started) < 3*timeout {
		select {
		case <-pings:
			if got := testutil.ToFloat64(metrics.Connected.WithLabelValues(host)); got != 1 {
				t.Fatalf("connected=%v", got)
			}
			if got := testutil.ToFloat64(metrics.Reconnects.WithLabelValues(host)); got != before {
				t.Fatalf("reconnects=%v before=%v", got, before)
			}
		case <-deadline.C:
			t.Fatal("pongs stopped during blocked persistence")
		}
	}
	close(sink.gate)
	for range frames {
		awaitSignal(t, sink.recorded)
	}
	if calls := sink.snapshot(); len(calls) != 3 {
		t.Fatalf("calls=%v", calls)
	}
}

func TestQueuePreservesFrameOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := &memorySink{recorded: make(chan struct{}, 8)}
	frames := [][]byte{
		relayFrame(t, "#labels", &Labels{Seq: 1, Src: "a"}),
		relayFrame(t, "#service", &Service{Seq: 2, Src: "a", Op: "update"}),
		relayFrame(t, "#info", &Info{Name: "ready"}),
		relayFrame(t, "#labels", &Labels{Seq: 3, Src: "other"}),
		relayFrame(t, "#labels", &Labels{Seq: 4, Src: "a"}),
	}
	host, dialer := relayServer(t, func(c *websocket.Conn, _ *http.Request) {
		for _, f := range frames {
			if c.WriteMessage(websocket.BinaryMessage, f) != nil {
				return
			}
		}
		c.ReadMessage()
	})
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: sink, DIDs: map[string]struct{}{"a": {}}}
	done := runRelay(t, s, ctx)
	defer func() { cancel(); awaitRelay(t, done) }()
	for range 4 {
		awaitSignal(t, sink.recorded)
	}
	var seqs []int64
	for _, call := range sink.snapshot() {
		seqs = append(seqs, call.seq)
	}
	if !reflect.DeepEqual(seqs, []int64{1, 2, 3, 4}) {
		t.Fatalf("seqs=%v", seqs)
	}
}

func TestEnqueueTimeoutReturnsOverloadError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := newBlockingSink()
	frame := relayFrame(t, "#labels", &Labels{Seq: 1, Src: "a"})
	host, dialer := relayServer(t, func(c *websocket.Conn, _ *http.Request) {
		for range 4 {
			if c.WriteMessage(websocket.BinaryMessage, frame) != nil {
				return
			}
		}
		c.ReadMessage()
	})
	const timeout = 100 * time.Millisecond
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: sink, DIDs: map[string]struct{}{"a": {}}, QueueDepth: 1, EnqueueTimeout: timeout, PongTimeout: 3 * time.Second}
	done := make(chan error, 1)
	started := time.Now()
	go func() { _, _, err := s.session(ctx, nil); done <- err }()
	if err := awaitRelay(t, done); !errors.Is(err, errQueueOverload) {
		t.Fatalf("err=%v", err)
	}
	if elapsed := time.Since(started); elapsed < timeout {
		t.Fatalf("overload too early: %v", elapsed)
	}
	awaitSignal(t, sink.exited)
	if len(sink.snapshot()) != 0 {
		t.Fatal("canceled sink advanced cursor")
	}
}

func TestSustainedSlowSinkEventuallyReconnects(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := newBlockingSink()
	saved := int64(8)
	sink.cursor = &saved
	queries := make(chan string, 8)
	frame := relayFrame(t, "#labels", &Labels{Seq: 9, Src: "a"})
	host, dialer := relayServer(t, func(c *websocket.Conn, r *http.Request) {
		queries <- r.URL.RawQuery
		for range 16 {
			if c.WriteMessage(websocket.BinaryMessage, frame) != nil {
				return
			}
		}
		c.ReadMessage()
	})
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: sink, DIDs: map[string]struct{}{"a": {}}, QueueDepth: 1, EnqueueTimeout: 50 * time.Millisecond, PongTimeout: 3 * time.Second, Retry: instantRetry()}
	// Keep every attempt blocked until the reconnect has been inspected.
	sink.once.Do(func() { close(sink.entered) })
	wrapped := &everyCallBlockingSink{blockingSink: sink}
	s.Sink = wrapped
	before := testutil.ToFloat64(metrics.Reconnects.WithLabelValues(host))
	done := runRelay(t, s, ctx)
	defer func() { cancel(); awaitRelay(t, done) }()
	for range 2 {
		select {
		case q := <-queries:
			if q != "cursor=8" {
				t.Fatalf("query=%q", q)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no reconnect")
		}
	}
	if got := testutil.ToFloat64(metrics.Reconnects.WithLabelValues(host)); got <= before {
		t.Fatalf("reconnects=%v", got)
	}
	if len(sink.snapshot()) != 0 {
		t.Fatal("blocked writes advanced cursor")
	}
	close(sink.gate)
	cancel()
}

type everyCallBlockingSink struct{ *blockingSink }

func (s *everyCallBlockingSink) ProcessRelayLabelBatch(ctx context.Context, host, did string, upstream, seq int64, labels []*comatproto.LabelDefs_Label) error {
	select {
	case <-s.gate:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.memorySink.ProcessRelayLabelBatch(ctx, host, did, upstream, seq, labels)
}

func TestShutdownDuringSlowSinkPrompts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := newBlockingSink()
	frame := relayFrame(t, "#labels", &Labels{Seq: 1, Src: "a"})
	host, dialer := relayServer(t, func(c *websocket.Conn, _ *http.Request) {
		c.WriteMessage(websocket.BinaryMessage, frame)
		c.ReadMessage()
	})
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: sink, DIDs: map[string]struct{}{"a": {}}}
	done := runRelay(t, s, ctx)
	awaitSignal(t, sink.entered)
	cancel()
	if err := awaitRelay(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v", err)
	}
	awaitSignal(t, sink.exited)
	if len(sink.snapshot()) != 0 {
		t.Fatal("canceled sink wrote a batch")
	}
}

func TestQueuedFramesDroppedOnSinkErrorDoNotAdvanceCursor(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := newBlockingSink()
	sink.failSeq = 2
	frames := [][]byte{}
	for seq := int64(1); seq <= 4; seq++ {
		frames = append(frames, relayFrame(t, "#labels", &Labels{Seq: seq, Src: "a"}))
	}
	queries := make(chan string, 8)
	sent := make(chan struct{}, 1)
	host, dialer := relayServer(t, func(c *websocket.Conn, r *http.Request) {
		queries <- r.URL.RawQuery
		if r.URL.Query().Get("cursor") == "0" {
			for _, frame := range frames {
				if c.WriteMessage(websocket.BinaryMessage, frame) != nil {
					return
				}
			}
			sent <- struct{}{}
		}
		c.ReadMessage()
	})
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: sink, DIDs: map[string]struct{}{"a": {}}, QueueDepth: 8, Retry: instantRetry()}
	done := runRelay(t, s, ctx)
	defer func() { cancel(); awaitRelay(t, done) }()
	awaitSignal(t, sink.entered)
	awaitSignal(t, sent)
	close(sink.gate)
	for _, want := range []string{"cursor=0", "cursor=1"} {
		select {
		case got := <-queries:
			if got != want {
				t.Fatalf("query=%q want=%q", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no reconnect")
		}
	}
	if calls := sink.snapshot(); len(calls) != 1 || calls[0].seq != 1 {
		t.Fatalf("calls=%v", calls)
	}
	cursor, _ := sink.ReadRelayCursor(ctx, host)
	if cursor == nil || *cursor != 1 {
		t.Fatalf("cursor=%v", cursor)
	}
}

func TestQueuedErrorFrameSurvivesImmediateClose(t *testing.T) {
	for _, reconnect := range []bool{false, true} {
		t.Run(map[bool]string{false: "session error", true: "reconnect cursor"}[reconnect], func(t *testing.T) {
			testQueuedErrorFrameSurvivesImmediateClose(t, reconnect)
		})
	}
}

func testQueuedErrorFrameSurvivesImmediateClose(t *testing.T, reconnect bool) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := newBlockingSink()
	label := relayFrame(t, "#labels", &Labels{Seq: 12, Src: "a"})
	protocol := relayFrame(t, "error", &events.ErrorFrame{Error: "FutureCursor", Message: "ahead"})
	queries := make(chan string, 8)
	closed := make(chan struct{})
	host, dialer := relayServer(t, func(c *websocket.Conn, r *http.Request) {
		queries <- r.URL.RawQuery
		if r.URL.RawQuery == "" {
			c.ReadMessage()
			return
		}
		c.WriteMessage(websocket.BinaryMessage, label)
		select {
		case <-sink.entered:
		case <-ctx.Done():
			return
		}
		c.WriteMessage(websocket.BinaryMessage, protocol)
		c.Close()
		close(closed)
	})
	const pingInterval = time.Millisecond
	s := &Stream{RelayHost: host, Dialer: dialer, Sink: sink, DIDs: map[string]struct{}{"a": {}}, QueueDepth: 8, Retry: instantRetry(), PingInterval: pingInterval}
	done := make(chan error, 1)
	go func() {
		if reconnect {
			done <- s.Run(ctx)
		} else {
			cursor := int64(0)
			_, _, err := s.session(ctx, &cursor)
			done <- err
		}
	}()
	joined := false
	defer func() {
		cancel()
		if !joined {
			awaitRelay(t, done)
		}
	}()
	awaitSignal(t, closed)
	// Keep persistence pending across many ping ticks after the peer closes.
	// A ping fault must not cancel the context-aware sink during this drain.
	select {
	case <-sink.exited:
		t.Fatal("ping failure canceled the terminal-error drain")
	case <-time.After(50 * pingInterval):
	}
	close(sink.gate)
	if !reconnect {
		err := awaitRelay(t, done)
		joined = true
		var protocolErr *ErrorFrameError
		if !errors.As(err, &protocolErr) || protocolErr.Code != "FutureCursor" {
			t.Fatalf("session error=%v, want FutureCursor", err)
		}
	}
	wants := []string{"cursor=0"}
	if reconnect {
		wants = append(wants, "")
	}
	for _, want := range wants {
		select {
		case got := <-queries:
			if got != want {
				t.Fatalf("query=%q want=%q", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no reconnect")
		}
	}
	if calls := sink.snapshot(); len(calls) != 1 || calls[0].seq != 12 {
		t.Fatalf("calls=%v", calls)
	}
}

func TestSinkFailureDoesNotAdvanceCursor(t *testing.T) {
	sink := &memorySink{fail: true}
	s := &Stream{Sink: sink, DIDs: map[string]struct{}{"a": {}}}
	var b bytes.Buffer
	evt := Labels{Seq: 5, Src: "a", UpstreamSeq: 1}
	if err := evt.MarshalCBOR(&b); err != nil {
		t.Fatal(err)
	}
	if err := s.handleMessage(context.Background(), "#labels", &b); err == nil {
		t.Fatal("expected sink error")
	}
	if sink.cursor != nil {
		t.Fatal("cursor advanced")
	}
}
