package storage

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/skywatch-bsky/label-consumer/internal/metrics"
)

type storageTest struct {
	ctx              context.Context
	pool             *pgxpool.Pool
	did, relay, host string
}

func newStorageTest(t *testing.T) *storageTest {
	t.Helper()
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("start PostgreSQL with `docker compose up -d --wait postgres`, then set TEST_POSTGRES_DSN to its connection URL and run `go test ./internal/storage`")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	pool, err := Connect(ctx, dsn)
	if err != nil {
		// pgx errors can include connection credentials; do not echo them.
		t.Fatal("could not connect using TEST_POSTGRES_DSN")
	}
	t.Cleanup(pool.Close)
	if err := EnsureSchema(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	s := &storageTest{ctx: ctx, pool: pool, did: fmt.Sprintf("did:plc:test-%x", id), relay: fmt.Sprintf("relay-test-%x", id), host: fmt.Sprintf("host-test-%x", id)}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		for _, query := range []string{
			"DELETE FROM labels WHERE src = $1", "DELETE FROM labeler_progress WHERE did = $1", "DELETE FROM labeler_backfill_status WHERE did = $1",
			"DELETE FROM direct_labeler_cursors WHERE labeler_did = $1",
		} {
			if _, err := pool.Exec(cleanupCtx, query, s.did); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM relay_cursors WHERE relay_host = $1", s.relay); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM label_consumer_cursors WHERE labeler_host = $1", s.host); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		metrics.LabelsProcessed.DeleteLabelValues(s.did, "upsert")
		metrics.LabelsProcessed.DeleteLabelValues(s.did, "delete")
		metrics.CursorValue.DeleteLabelValues(s.relay)
		metrics.CursorValue.DeleteLabelValues(s.host)
	})
	return s
}

func (s *storageTest) label(neg bool) *comatproto.LabelDefs_Label {
	return &comatproto.LabelDefs_Label{Src: s.did, Uri: "at://did:plc:subject/app.bsky.feed.post/test", Val: "test", Cts: "2026-01-01T00:00:00Z", Neg: &neg}
}

func requireOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (s *storageTest) assertState(t *testing.T, count int, progress, relayCursor int64) {
	t.Helper()
	var got int
	requireOK(t, s.pool.QueryRow(s.ctx, "SELECT count(*) FROM labels WHERE src = $1", s.did).Scan(&got))
	if got != count {
		t.Fatalf("label count = %d, want %d", got, count)
	}
	seq, err := ReadProgress(s.ctx, s.pool, s.did)
	requireOK(t, err)
	if seq != progress {
		t.Fatalf("progress = %d, want %d", seq, progress)
	}
	cursor, err := ReadRelayCursor(s.ctx, s.pool, s.relay)
	requireOK(t, err)
	if cursor == nil || *cursor != relayCursor {
		t.Fatalf("relay cursor = %v, want %d", cursor, relayCursor)
	}
}

func TestEnsureSchemaCreatesNewTables(t *testing.T) {
	s := newStorageTest(t)
	requireOK(t, EnsureSchema(s.ctx, s.pool))
	for _, table := range []string{"relay_cursors", "labeler_backfill_status", "labeler_progress"} {
		var exists bool
		requireOK(t, s.pool.QueryRow(s.ctx, "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = $1)", table).Scan(&exists))
		if !exists {
			t.Errorf("missing table %s", table)
		}
	}
}

func TestProcessRelayLabelBatchCommitsLabelsAndCursor(t *testing.T) {
	s := newStorageTest(t)
	requireOK(t, (&RelayStore{Pool: s.pool}).ProcessRelayLabelBatch(s.ctx, s.relay, s.did, 10, 100, []*comatproto.LabelDefs_Label{s.label(false)}))
	s.assertState(t, 1, 10, 100)
}

func TestProcessRelayLabelBatchRollback(t *testing.T) {
	s := newStorageTest(t)
	requireOK(t, ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, 5, 50, []*comatproto.LabelDefs_Label{s.label(false)}))
	bad := s.label(false)
	bad.Cts = "invalid"
	if err := ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, 10, 100, []*comatproto.LabelDefs_Label{s.label(true), bad}); err == nil {
		t.Fatal("invalid timestamp accepted")
	}
	s.assertState(t, 1, 5, 50)
}

func TestProcessRelayLabelBatchRollbackAbsentProgress(t *testing.T) {
	s := newStorageTest(t)
	bad := s.label(false)
	bad.Cts = "invalid"
	if err := ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, 10, 100, []*comatproto.LabelDefs_Label{s.label(false), bad}); err == nil {
		t.Fatal("invalid timestamp accepted")
	}
	var count int
	requireOK(t, s.pool.QueryRow(s.ctx, "SELECT count(*) FROM labeler_progress WHERE did = $1", s.did).Scan(&count))
	if count != 0 {
		t.Fatal("initial progress row survived rollback")
	}
	cursor, err := ReadRelayCursor(s.ctx, s.pool, s.relay)
	requireOK(t, err)
	if cursor != nil {
		t.Fatal("cursor survived rollback")
	}
	requireOK(t, s.pool.QueryRow(s.ctx, "SELECT count(*) FROM labels WHERE src = $1", s.did).Scan(&count))
	if count != 0 {
		t.Fatal("labels survived rollback")
	}
}

func staleRelayScenario(t *testing.T) {
	t.Helper()
	s := newStorageTest(t)
	requireOK(t, ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, 20, 100, []*comatproto.LabelDefs_Label{s.label(true)}))
	for _, seq := range []int64{10, 20} {
		requireOK(t, ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, seq, 101, []*comatproto.LabelDefs_Label{s.label(false)}))
		s.assertState(t, 0, 20, 101)
	}
	requireOK(t, ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, 25, 102, []*comatproto.LabelDefs_Label{s.label(false)}))
	s.assertState(t, 1, 25, 102)
}

func TestStaleRelayBatchSkippedNoResurrection(t *testing.T) { staleRelayScenario(t) }
func TestStaleBatchScenarioRepeatable(t *testing.T)         { staleRelayScenario(t); staleRelayScenario(t) }

func metricValue(t *testing.T, metric prometheus.Metric) float64 {
	t.Helper()
	var value dto.Metric
	requireOK(t, metric.Write(&value))
	if value.Counter != nil {
		return value.Counter.GetValue()
	}
	return value.Gauge.GetValue()
}

func TestMetricsUpdatedOnAppliedAndStaleBatches(t *testing.T) {
	s := newStorageTest(t)
	upserts := metrics.LabelsProcessed.WithLabelValues(s.did, "upsert")
	deletes := metrics.LabelsProcessed.WithLabelValues(s.did, "delete")
	before := metricValue(t, upserts)
	requireOK(t, ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, 20, 100, []*comatproto.LabelDefs_Label{s.label(false)}))
	if got := metricValue(t, upserts); got != before+1 {
		t.Fatalf("upserts = %v", got)
	}
	requireOK(t, ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, 10, 101, []*comatproto.LabelDefs_Label{s.label(false), s.label(true)}))
	if got := metricValue(t, upserts); got != before+1 {
		t.Fatalf("stale upserts = %v", got)
	}
	if got := metricValue(t, deletes); got != 0 {
		t.Fatalf("stale deletes = %v", got)
	}
	if got := metricValue(t, metrics.CursorValue.WithLabelValues(s.relay)); got != 101 {
		t.Fatalf("cursor gauge = %v", got)
	}
	requireOK(t, ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, 25, 102, []*comatproto.LabelDefs_Label{s.label(true)}))
	if got := metricValue(t, deletes); got != 1 {
		t.Fatalf("applied deletes = %v", got)
	}
	if got := metricValue(t, metrics.CursorValue.WithLabelValues(s.relay)); got != 102 {
		t.Fatalf("applied cursor gauge = %v", got)
	}
	// Metrics are observed only after successful commits here. Production updates
	// them before commit and they are not evidence that a transaction committed.
}

func TestUpdateRelayCursorUpserts(t *testing.T) {
	s := newStorageTest(t)
	store := &RelayStore{Pool: s.pool}
	for _, seq := range []int64{0, 42} {
		requireOK(t, store.UpdateRelayCursor(s.ctx, s.relay, seq))
		got, err := store.ReadRelayCursor(s.ctx, s.relay)
		requireOK(t, err)
		if got == nil || *got != seq {
			t.Fatalf("cursor = %v, want %d", got, seq)
		}
	}
}

func TestReadRelayCursorAbsentNil(t *testing.T) {
	s := newStorageTest(t)
	got, err := ReadRelayCursor(s.ctx, s.pool, s.relay)
	requireOK(t, err)
	if got != nil {
		t.Fatalf("absent cursor = %v", got)
	}
}

func TestBackfillStatusRoundTrip(t *testing.T) {
	s := newStorageTest(t)
	store := &BackfillStore{Pool: s.pool}
	got, err := store.GetBackfillStatus(s.ctx, s.did)
	requireOK(t, err)
	if got != nil {
		t.Fatalf("absent status = %+v", got)
	}
	for _, endpoint := range []string{s.host, s.host + "-changed"} {
		requireOK(t, store.MarkBackfillComplete(s.ctx, s.did, endpoint))
		got, err = store.GetBackfillStatus(s.ctx, s.did)
		requireOK(t, err)
		if got == nil || !got.Complete || got.Endpoint != endpoint {
			t.Fatalf("status = %+v", got)
		}
	}
	cursor, err := store.ReadDirectCursor(s.ctx, s.did, s.host)
	requireOK(t, err)
	if cursor != nil {
		t.Fatal("marking complete changed direct cursor")
	}
}

func TestReadProgressAbsent(t *testing.T) {
	s := newStorageTest(t)
	got, err := ReadProgress(s.ctx, s.pool, s.did)
	requireOK(t, err)
	if got != -1 {
		t.Fatalf("absent progress = %d", got)
	}
}

func TestProcessLabelBatchRollback(t *testing.T) {
	s := newStorageTest(t)
	requireOK(t, ProcessLabelBatch(s.ctx, s.pool, s.host, s.did, 5, []*comatproto.LabelDefs_Label{s.label(false)}))
	bad := s.label(false)
	bad.Cts = "invalid"
	if err := ProcessLabelBatch(s.ctx, s.pool, s.host, s.did, 10, []*comatproto.LabelDefs_Label{s.label(true), bad}); err == nil {
		t.Fatal("invalid timestamp accepted")
	}
	cursor, err := ReadDirectCursor(s.ctx, s.pool, s.did, s.host)
	requireOK(t, err)
	if cursor == nil || *cursor != 5 {
		t.Fatalf("direct cursor = %v", cursor)
	}
	progress, err := ReadProgress(s.ctx, s.pool, s.did)
	requireOK(t, err)
	if progress != 5 {
		t.Fatalf("progress = %d", progress)
	}
	var count int
	requireOK(t, s.pool.QueryRow(s.ctx, "SELECT count(*) FROM labels WHERE src = $1", s.did).Scan(&count))
	if count != 1 {
		t.Fatalf("label count = %d", count)
	}
}

func TestStaleDirectBatchSkippedNoResurrection(t *testing.T) {
	s := newStorageTest(t)
	store := &LabelStore{Pool: s.pool}
	requireOK(t, ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, 20, 100, []*comatproto.LabelDefs_Label{s.label(true)}))
	requireOK(t, store.ProcessLabelBatch(s.ctx, s.host, s.did, 10, []*comatproto.LabelDefs_Label{s.label(false)}))
	s.assertState(t, 0, 20, 100)
	cursor, err := store.ReadDirectCursor(s.ctx, s.did, s.host)
	requireOK(t, err)
	if cursor == nil || *cursor != 10 {
		t.Fatalf("stale direct cursor = %v", cursor)
	}
	requireOK(t, store.ProcessLabelBatch(s.ctx, s.host, s.did, 25, []*comatproto.LabelDefs_Label{s.label(false)}))
	s.assertState(t, 1, 25, 100)
}

func TestDeferredBackfillGapRemainsSkippedAfterRelayProgress(t *testing.T) {
	s := newStorageTest(t)
	requireOK(t, ProcessLabelBatch(s.ctx, s.pool, s.host, s.did, 10, nil))
	requireOK(t, ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, 20, 100, nil))
	requireOK(t, ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, 30, 101, nil))
	for attempt := 0; attempt < 2; attempt++ {
		for seq := int64(11); seq < 20; seq++ {
			requireOK(t, ProcessLabelBatch(s.ctx, s.pool, s.host, s.did, seq, []*comatproto.LabelDefs_Label{s.label(false)}))
		}
		s.assertState(t, 0, 30, 101)
	}
}

func TestLabelBatchesRejectInvalidSourcesAtomically(t *testing.T) {
	for _, path := range []string{"direct", "relay"} {
		for _, state := range []string{"absent", "fresh", "equal", "stale"} {
			for _, invalid := range []string{"nil", "empty-source", "foreign-positive", "foreign-negation"} {
				t.Run(path+"/"+state+"/"+invalid, func(t *testing.T) {
					s := newStorageTest(t)
					foreign := newStorageTest(t)
					requireOK(t, ProcessLabelBatch(foreign.ctx, foreign.pool, foreign.host, foreign.did, 1, []*comatproto.LabelDefs_Label{foreign.label(false)}))

					apply := func(seq, cursor int64, labels []*comatproto.LabelDefs_Label) error {
						if path == "direct" {
							return ProcessLabelBatch(s.ctx, s.pool, s.host, s.did, seq, labels)
						}
						return ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, seq, cursor, labels)
					}
					readCursor := func() (*int64, error) {
						if path == "direct" {
							return ReadDirectCursor(s.ctx, s.pool, s.did, s.host)
						}
						return ReadRelayCursor(s.ctx, s.pool, s.relay)
					}
					if state != "absent" {
						requireOK(t, apply(20, 100, []*comatproto.LabelDefs_Label{s.label(false)}))
					}
					beforeCursor, err := readCursor()
					requireOK(t, err)

					var bad *comatproto.LabelDefs_Label
					switch invalid {
					case "empty-source":
						bad = s.label(false)
						bad.Src = ""
					case "foreign-positive", "foreign-negation":
						bad = foreign.label(invalid == "foreign-negation")
						if invalid == "foreign-positive" {
							bad.Val = "injected"
						}
					}
					seq := int64(21)
					if state == "equal" {
						seq = 20
					} else if state == "stale" {
						seq = 19
					}
					if err := apply(seq, 101, []*comatproto.LabelDefs_Label{s.label(true), bad}); err == nil {
						t.Fatal("invalid label batch accepted")
					}

					wantCount, wantProgress := 1, int64(20)
					if state == "absent" {
						wantCount, wantProgress = 0, -1
					}
					for _, subject := range []struct {
						did   string
						count int
					}{{s.did, wantCount}, {foreign.did, 1}, {"", 0}} {
						var count int
						requireOK(t, s.pool.QueryRow(s.ctx, "SELECT count(*) FROM labels WHERE src = $1", subject.did).Scan(&count))
						if count != subject.count {
							t.Errorf("label count for %q = %d, want %d", subject.did, count, subject.count)
						}
					}
					progress, err := ReadProgress(s.ctx, s.pool, s.did)
					requireOK(t, err)
					if progress != wantProgress {
						t.Errorf("progress = %d, want %d", progress, wantProgress)
					}
					var progressRows int
					requireOK(t, s.pool.QueryRow(s.ctx, "SELECT count(*) FROM labeler_progress WHERE did = $1", s.did).Scan(&progressRows))
					if state == "absent" && progressRows != 0 {
						t.Error("invalid batch created progress row")
					}
					afterCursor, err := readCursor()
					requireOK(t, err)
					if (beforeCursor == nil) != (afterCursor == nil) || (beforeCursor != nil && afterCursor != nil && *beforeCursor != *afterCursor) {
						t.Errorf("invalid batch changed cursor: before %v, after %v", beforeCursor, afterCursor)
					}
				})
			}
		}
	}
}

func TestConcurrentAbsentProgressDoesNotRegress(t *testing.T) {
	s := newStorageTest(t)
	const writers = 16
	start := make(chan struct{})
	results := make(chan error, writers)
	var workers sync.WaitGroup
	for seq := int64(0); seq < writers; seq++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			label := s.label(seq == writers-1)
			// The shared cursor does not matter here. This test checks only per-DID
			// sequence monotonicity.
			if seq%2 == 0 {
				results <- ProcessLabelBatch(s.ctx, s.pool, s.host, s.did, seq, []*comatproto.LabelDefs_Label{label})
			} else {
				results <- ProcessRelayLabelBatch(s.ctx, s.pool, s.relay, s.did, seq, seq, []*comatproto.LabelDefs_Label{label})
			}
		}()
	}
	close(start)
	workers.Wait()
	close(results)
	for err := range results {
		requireOK(t, err)
	}
	progress, err := ReadProgress(s.ctx, s.pool, s.did)
	requireOK(t, err)
	if progress != writers-1 {
		t.Fatalf("progress = %d", progress)
	}
	var count int
	requireOK(t, s.pool.QueryRow(s.ctx, "SELECT count(*) FROM labels WHERE src = $1", s.did).Scan(&count))
	if count != 0 {
		t.Fatal("concurrent older positive resurrected negated label")
	}
}
