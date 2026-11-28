package consumer

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/events"
	"github.com/gorilla/websocket"
)

type batchCall struct {
	host, did string
	seq       int64
	labels    []*comatproto.LabelDefs_Label
}

type fakeStore struct {
	cursor   *int64
	readErr  error
	batchErr error
	calls    []batchCall
}

func (s *fakeStore) ReadDirectCursor(context.Context, string, string) (*int64, error) {
	return s.cursor, s.readErr
}

func (s *fakeStore) ProcessLabelBatch(_ context.Context, host, did string, seq int64, labels []*comatproto.LabelDefs_Label) error {
	s.calls = append(s.calls, batchCall{host, did, seq, labels})
	return s.batchErr
}

func int64ptr(value int64) *int64 { return &value }

// The handler reads until the client closes unless a test explicitly emits data.
func testConsumer(t *testing.T, store Store, serve func(*websocket.Conn, *http.Request)) *Consumer {
	t.Helper()
	upgrader := websocket.Upgrader{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		defer conn.Close()
		serve(conn, r)
	}))
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	return &Consumer{
		Host: strings.TrimPrefix(server.URL, "https://"), LabelerDID: "did:plc:test",
		Store: store, Dialer: &websocket.Dialer{TLSClientConfig: &tls.Config{RootCAs: roots}},
	}
}

func waitForClose(conn *websocket.Conn) {
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
	}
}

type cborBody interface{ MarshalCBOR(io.Writer) error }

func frame(t *testing.T, kind string, body cborBody) []byte {
	t.Helper()
	var b bytes.Buffer
	header := events.EventHeader{Op: events.EvtKindMessage, MsgType: kind}
	if err := header.MarshalCBOR(&b); err != nil {
		t.Fatal(err)
	}
	if err := body.MarshalCBOR(&b); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func labelsFrame(t *testing.T, seq int64) []byte {
	t.Helper()
	return frame(t, "#labels", &comatproto.LabelSubscribeLabels_Labels{
		Seq: seq, Labels: []*comatproto.LabelDefs_Label{{Src: "did:plc:test", Uri: "at://did:plc:subject/app.bsky.feed.post/a", Val: "test", Cts: "2026-11-28T00:00:00Z"}},
	})
}

func runSession(t *testing.T, c *Consumer) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return c.Run(ctx)
}

func TestDialUsesCursorZeroWhenNoStoredCursor(t *testing.T) {
	testDialCursor(t, nil, nil, "0")
}

func TestDialUsesStoredCursor(t *testing.T) {
	testDialCursor(t, int64ptr(42), int64ptr(7), "42")
}

func TestDialUsesInitialCursorWhenNoStoredCursor(t *testing.T) {
	testDialCursor(t, nil, int64ptr(7), "7")
}

func testDialCursor(t *testing.T, stored, initial *int64, want string) {
	t.Helper()
	request := make(chan *http.Request, 1)
	data := labelsFrame(t, 1)
	c := testConsumer(t, &fakeStore{cursor: stored}, func(conn *websocket.Conn, r *http.Request) {
		request <- r
		conn.WriteMessage(websocket.BinaryMessage, data)
		waitForClose(conn)
	})
	c.InitialCursor, c.TargetSeq = initial, int64ptr(1)
	if err := runSession(t, c); err != nil {
		t.Fatal(err)
	}
	r := <-request
	if got := r.URL.Query().Get("cursor"); got != want {
		t.Fatalf("cursor=%q, want %q", got, want)
	}
	if r.URL.Path != "/xrpc/com.atproto.label.subscribeLabels" {
		t.Fatalf("path=%q", r.URL.Path)
	}
}

func TestDrainStopsAtTargetSeqAndPersistsCrossingBatch(t *testing.T) {
	store := &fakeStore{}
	frames := [][]byte{labelsFrame(t, 4), labelsFrame(t, 11), labelsFrame(t, 12)}
	c := testConsumer(t, store, func(conn *websocket.Conn, _ *http.Request) {
		for _, data := range frames {
			if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
				return
			}
		}
		waitForClose(conn)
	})
	c.TargetSeq = int64ptr(10)
	if err := runSession(t, c); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 2 || store.calls[0].seq != 4 || store.calls[1].seq != 11 {
		t.Fatalf("batches=%+v", store.calls)
	}
	if got := store.calls[1]; got.host != c.Host || got.did != c.LabelerDID || len(got.labels) != 1 || got.labels[0].Val != "test" {
		t.Fatalf("crossing batch arguments=%+v", got)
	}
}

func TestNilTargetNoSeqStop(t *testing.T) {
	store := &fakeStore{}
	frames := [][]byte{labelsFrame(t, 1), labelsFrame(t, 100)}
	c := testConsumer(t, store, func(conn *websocket.Conn, _ *http.Request) {
		for _, data := range frames {
			conn.WriteMessage(websocket.BinaryMessage, data)
		}
		waitForClose(conn)
	})
	c.IdleTimeout = 40 * time.Millisecond
	if err := runSession(t, c); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 2 {
		t.Fatalf("processed %d batches, want 2", len(store.calls))
	}
}

func TestIdleTimeoutDrainsWhenNoTarget(t *testing.T) {
	c := testConsumer(t, &fakeStore{}, func(conn *websocket.Conn, _ *http.Request) { waitForClose(conn) })
	c.IdleTimeout = 30 * time.Millisecond
	if err := runSession(t, c); err != nil {
		t.Fatal(err)
	}
}

func TestIdleTimeoutBelowTargetFails(t *testing.T) {
	store := &fakeStore{}
	data := labelsFrame(t, 1)
	c := testConsumer(t, store, func(conn *websocket.Conn, _ *http.Request) {
		conn.WriteMessage(websocket.BinaryMessage, data)
		waitForClose(conn)
	})
	c.TargetSeq, c.IdleTimeout = int64ptr(2), 30*time.Millisecond
	if err := runSession(t, c); err == nil || !strings.Contains(err.Error(), "timeout") {
		t.Fatalf("error=%v, want timeout below target", err)
	}
	if len(store.calls) != 1 {
		t.Fatalf("processed %d batches, want 1", len(store.calls))
	}
}

func TestContinuousEmissionNilTargetSessionEndsOnAttemptDeadline(t *testing.T) {
	store := &fakeStore{}
	data := labelsFrame(t, 1)
	c := testConsumer(t, store, func(conn *websocket.Conn, _ *http.Request) {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for range ticker.C {
			if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
				return
			}
		}
	})
	c.IdleTimeout = time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	if err := c.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error=%v, want deadline exceeded", err)
	}
	if len(store.calls) < 2 {
		t.Fatalf("only %d batches processed before deadline", len(store.calls))
	}
}

func TestDecodeErrorReturnsError(t *testing.T) {
	for _, kind := range []string{"header", "labels"} {
		t.Run(kind, func(t *testing.T) {
			data := []byte{0xff}
			if kind == "labels" {
				var b bytes.Buffer
				header := events.EventHeader{Op: events.EvtKindMessage, MsgType: "#labels"}
				if err := header.MarshalCBOR(&b); err != nil {
					t.Fatal(err)
				}
				data = append(b.Bytes(), 0xff)
			}
			store := &fakeStore{}
			c := testConsumer(t, store, func(conn *websocket.Conn, _ *http.Request) {
				conn.WriteMessage(websocket.BinaryMessage, data)
				waitForClose(conn)
			})
			if err := runSession(t, c); err == nil || !strings.Contains(err.Error(), "decoding") {
				t.Fatalf("error=%v, want decode error", err)
			}
			if len(store.calls) != 0 {
				t.Fatal("malformed event persisted")
			}
		})
	}
}

func TestInfoDoesNotSaveCursor(t *testing.T) {
	store := &fakeStore{}
	data := frame(t, "#info", &comatproto.LabelSubscribeLabels_Info{Name: "OutdatedCursor"})
	c := testConsumer(t, store, func(conn *websocket.Conn, _ *http.Request) {
		conn.WriteMessage(websocket.BinaryMessage, data)
		waitForClose(conn)
	})
	c.IdleTimeout = 30 * time.Millisecond
	if err := runSession(t, c); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 0 {
		t.Fatal("info saved a cursor")
	}
}

func TestSessionWatcherExitsAfterSession(t *testing.T) {
	data := labelsFrame(t, 1)
	c := testConsumer(t, &fakeStore{}, func(conn *websocket.Conn, _ *http.Request) {
		conn.WriteMessage(websocket.BinaryMessage, data)
		waitForClose(conn)
	})
	c.TargetSeq = int64ptr(1)
	ended := 0
	c.onSessionEnd = func() { ended++ }
	for i := 1; i <= 10; i++ {
		if err := runSession(t, c); err != nil {
			t.Fatal(err)
		}
		if ended != i {
			t.Fatalf("joined sessions=%d, want %d", ended, i)
		}
	}
}

func TestStoreFailureAtTargetReturnsError(t *testing.T) {
	want := errors.New("storage unavailable")
	store := &fakeStore{batchErr: want}
	data := labelsFrame(t, 10)
	c := testConsumer(t, store, func(conn *websocket.Conn, _ *http.Request) {
		conn.WriteMessage(websocket.BinaryMessage, data)
		waitForClose(conn)
	})
	c.TargetSeq = int64ptr(10)
	if err := runSession(t, c); !errors.Is(err, want) {
		t.Fatalf("error=%v, want storage error", err)
	}
}

func TestReadCursorFailurePreventsDial(t *testing.T) {
	want := errors.New("cursor unavailable")
	c := &Consumer{Store: &fakeStore{readErr: want}}
	if err := runSession(t, c); !errors.Is(err, want) {
		t.Fatalf("error=%v, want cursor error", err)
	}
}

func TestConsumerRequiresStore(t *testing.T) {
	if err := runSession(t, &Consumer{}); err == nil {
		t.Fatal("missing store accepted")
	}
}

func TestDecodedLabelsPreserved(t *testing.T) {
	labels := []*comatproto.LabelDefs_Label{{Src: "did:plc:test", Uri: "did:plc:subject", Val: "test", Cts: "2026-11-28T00:00:00Z"}}
	var body bytes.Buffer
	if err := (&comatproto.LabelSubscribeLabels_Labels{Seq: 3, Labels: labels}).MarshalCBOR(&body); err != nil {
		t.Fatal(err)
	}
	store := &fakeStore{}
	c := &Consumer{Host: "host", LabelerDID: "did:plc:test", Store: store, TargetSeq: int64ptr(3)}
	drained, err := c.handleMessage(context.Background(), "#labels", &body)
	if err != nil || !drained {
		t.Fatalf("drained=%v error=%v", drained, err)
	}
	if !reflect.DeepEqual(store.calls[0].labels, labels) {
		t.Fatalf("labels=%+v, want %+v", store.calls[0].labels, labels)
	}
}
