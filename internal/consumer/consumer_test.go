package consumer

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

func TestOnProgressFiresPerBatch(t *testing.T) {
	store := &fakeStore{}
	sequences := []int64{4, 4, 2, 8, 9, 10}
	frames := make([][]byte, len(sequences))
	for i, seq := range sequences {
		frames[i] = labelsFrame(t, seq)
	}
	c := testConsumer(t, store, func(conn *websocket.Conn, _ *http.Request) {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for _, data := range frames {
			<-ticker.C
			if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
				return
			}
		}
		waitForClose(conn)
	})
	c.IdleTimeout = 200 * time.Millisecond
	c.TargetSeq = int64ptr(10)
	var progress []int64
	c.OnProgress = func(seq int64) {
		progress = append(progress, seq)
		if len(store.calls) != len(progress) || store.calls[len(store.calls)-1].seq != seq {
			t.Errorf("progress=%v reported before corresponding batch: %+v", progress, store.calls)
		}
	}
	started := time.Now()
	if err := runSession(t, c); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed <= c.IdleTimeout {
		t.Fatalf("session lasted %s, want longer than idle timeout %s", elapsed, c.IdleTimeout)
	}
	if !reflect.DeepEqual(progress, sequences) {
		t.Fatalf("progress=%v, want %v", progress, sequences)
	}
	if len(progress) != len(store.calls) {
		t.Fatalf("progress callbacks=%d, persisted batches=%d", len(progress), len(store.calls))
	}
}

func TestConnectLogShowsCursorValue(t *testing.T) {
	var output bytes.Buffer
	previousOutput := log.Writer()
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(previousOutput) })

	data := labelsFrame(t, 43)
	c := testConsumer(t, &fakeStore{cursor: int64ptr(42)}, func(conn *websocket.Conn, _ *http.Request) {
		if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
			return
		}
		waitForClose(conn)
	})
	c.InitialCursor, c.TargetSeq = int64ptr(7), int64ptr(43)
	if err := runSession(t, c); err != nil {
		t.Fatal(err)
	}
	if got := output.String(); !strings.Contains(got, "connected, cursor=42\n") {
		t.Fatalf("log=%q, want resolved cursor value", got)
	}
}

func TestCursorValueNil(t *testing.T) {
	if got := cursorValue(nil); got != 0 {
		t.Fatalf("nil cursor value=%d, want 0", got)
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
	progressCalls := 0
	c.OnProgress = func(int64) { progressCalls++ }
	if err := runSession(t, c); !errors.Is(err, want) {
		t.Fatalf("error=%v, want storage error", err)
	}
	if progressCalls != 0 {
		t.Fatalf("progress callbacks=%d after failed persistence, want 0", progressCalls)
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

type rawCBORBody []byte

func (body rawCBORBody) MarshalCBOR(w io.Writer) error {
	_, err := w.Write(body)
	return err
}

func directEnvelopeConsumer(t *testing.T, store Store, body []byte) *Consumer {
	t.Helper()
	data := frame(t, "#labels", rawCBORBody(body))
	c := testConsumer(t, store, func(conn *websocket.Conn, _ *http.Request) {
		if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
			t.Errorf("write labels: %v", err)
			return
		}
		waitForClose(conn)
	})
	c.TargetSeq = int64ptr(0)
	return c
}

func TestMissingSeqFieldRejected(t *testing.T) {
	// {"labels": []}
	body := []byte{0xa1, 0x66, 'l', 'a', 'b', 'e', 'l', 's', 0x80}
	testRejectedDirectEnvelope(t, body, "missing required field seq")
}

func TestMissingLabelsFieldRejected(t *testing.T) {
	// {"seq": 7}
	body := []byte{0xa1, 0x63, 's', 'e', 'q', 0x07}
	testRejectedDirectEnvelope(t, body, "missing required field labels")
}

func testRejectedDirectEnvelope(t *testing.T, body []byte, wantError string) {
	t.Helper()
	store := &fakeStore{cursor: int64ptr(4)}
	c := directEnvelopeConsumer(t, store, body)
	if err := runSession(t, c); err == nil || !strings.Contains(err.Error(), wantError) {
		t.Fatalf("error=%v, want %q", err, wantError)
	}
	if len(store.calls) != 0 {
		t.Fatalf("invalid envelope persisted: %+v", store.calls)
	}
	if *store.cursor != 4 {
		t.Fatalf("cursor=%d, want unchanged cursor 4", *store.cursor)
	}
}

func TestExplicitEmptyLabelsArrayAccepted(t *testing.T) {
	// {"seq": 7, "labels": []}
	body := []byte{0xa2, 0x63, 's', 'e', 'q', 0x07, 0x66, 'l', 'a', 'b', 'e', 'l', 's', 0x80}
	store := &fakeStore{}
	if err := runSession(t, directEnvelopeConsumer(t, store, body)); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 1 || store.calls[0].seq != 7 || len(store.calls[0].labels) != 0 {
		t.Fatalf("batches=%+v, want one empty batch at seq 7", store.calls)
	}
}

func TestUnknownEnvelopeFieldsStillSkipped(t *testing.T) {
	// {"extra": {"x": [1, true]}, "seq": 7, "labels": []}
	body := []byte{0xa3, 0x65, 'e', 'x', 't', 'r', 'a', 0xa1, 0x61, 'x', 0x82, 0x01, 0xf5,
		0x63, 's', 'e', 'q', 0x07, 0x66, 'l', 'a', 'b', 'e', 'l', 's', 0x80}
	store := &fakeStore{}
	if err := runSession(t, directEnvelopeConsumer(t, store, body)); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 1 || store.calls[0].seq != 7 || len(store.calls[0].labels) != 0 {
		t.Fatalf("batches=%+v, want one empty batch at seq 7", store.calls)
	}
}

func TestMalformedDirectLabelsRejected(t *testing.T) {
	for _, tc := range []struct {
		name string
		body []byte
	}{
		{"truncated map", []byte{0xa2, 0x63, 's', 'e', 'q', 0x07}},
		{"non-integer seq", []byte{0xa2, 0x63, 's', 'e', 'q', 0xf5, 0x66, 'l', 'a', 'b', 'e', 'l', 's', 0x80}},
		{"wrong-typed labels", []byte{0xa2, 0x63, 's', 'e', 'q', 0x07, 0x66, 'l', 'a', 'b', 'e', 'l', 's', 0xf6}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testRejectedDirectEnvelope(t, tc.body, "decoding #labels")
		})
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
