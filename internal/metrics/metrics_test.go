package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestReconnectsRegisteredWithSourceLabel(t *testing.T) {
	const source = "metrics-registration-test"
	Reconnects.WithLabelValues(source).Inc()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "label_consumer_reconnects_total" {
			continue
		}
		for _, metric := range family.Metric {
			if len(metric.Label) == 1 && metric.Label[0].GetName() == "source" && metric.Label[0].GetValue() == source {
				if metric.Counter.GetValue() < 1 {
					t.Fatal("counter did not increment")
				}
				return
			}
		}
	}
	t.Fatal("reconnect counter with source label not registered")
}
