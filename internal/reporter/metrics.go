package reporter

import (
	"fmt"
	"net/http"
	"sync/atomic"

	"cd-snoop/internal/incident"
)

// All labels have a fixed finite vocabulary; incident IDs, endpoints, logs and
// credentials never appear as metric labels.
type Metrics struct {
	Records, Matched, Updates, Rejected                                     atomic.Uint64
	JSONSent, JSONFailed, JSONDropped, SlackSent, SlackFailed, SlackDropped atomic.Uint64
	ActiveStreams                                                           atomic.Int64
	StreamErrors                                                            atomic.Uint64
	Stats                                                                   func() incident.Stats
}

func (m *Metrics) Notice(state string) {
	switch state {
	case "stream_opened":
		m.ActiveStreams.Add(1)
	case "stream_closed":
		m.ActiveStreams.Add(-1)
	case "stream_reconnecting":
		m.StreamErrors.Add(1)
	}
}
func (m *Metrics) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok\n")) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ready\n")) })
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		for _, c := range []struct {
			name  string
			value uint64
		}{{"records_received", m.Records.Load()}, {"events_detected", m.Matched.Load()}, {"observation_updates", m.Updates.Load()}, {"observations_rejected", m.Rejected.Load()}, {"log_stream_errors", m.StreamErrors.Load()}} {
			fmt.Fprintf(w, "# TYPE cd_snoop_%s_total counter\ncd_snoop_%s_total %d\n", c.name, c.name, c.value)
		}
		fmt.Fprintf(w, "# TYPE cd_snoop_log_streams_active gauge\ncd_snoop_log_streams_active %d\n", m.ActiveStreams.Load())
		fmt.Fprintln(w, "# TYPE cd_snoop_reports_total counter")
		for _, v := range []struct {
			dest, outcome string
			n             uint64
		}{{"json", "sent", m.JSONSent.Load()}, {"json", "failed", m.JSONFailed.Load()}, {"json", "dropped", m.JSONDropped.Load()}, {"slack", "sent", m.SlackSent.Load()}, {"slack", "failed", m.SlackFailed.Load()}, {"slack", "dropped", m.SlackDropped.Load()}} {
			fmt.Fprintf(w, "cd_snoop_reports_total{destination=%q,outcome=%q} %d\n", v.dest, v.outcome, v.n)
		}
		if m.Stats != nil {
			s := m.Stats()
			fmt.Fprintln(w, "# TYPE cd_snoop_incidents gauge")
			for _, state := range []string{"queued", "investigating", "completed", "partial", "cancelled"} {
				fmt.Fprintf(w, "cd_snoop_incidents{state=%q} %d\n", state, s.States[state])
			}
			fmt.Fprintf(w, "# TYPE cd_snoop_queue_depth gauge\ncd_snoop_queue_depth %d\n# TYPE cd_snoop_investigations_started_total counter\ncd_snoop_investigations_started_total %d\n# TYPE cd_snoop_investigations_completed_total counter\ncd_snoop_investigations_completed_total %d\n", s.Queue, s.Started, s.Completed)
		}
	})
	return mux
}
