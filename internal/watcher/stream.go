package watcher

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"strings"
	"time"

	"cd-snoop/internal/config"
	"cd-snoop/internal/models"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// OpenLogs is the transport seam; production uses the real pods/log subresource.
type OpenLogs func(context.Context, kubernetes.Interface, string, string, *corev1.PodLogOptions) (io.ReadCloser, error)

func KubernetesLogs(ctx context.Context, c kubernetes.Interface, ns, pod string, o *corev1.PodLogOptions) (io.ReadCloser, error) {
	return c.CoreV1().Pods(ns).GetLogs(pod, o).Stream(ctx)
}

type Sink func(context.Context, models.LogRecord) error

// Notice emits safe lifecycle labels, never raw messages, endpoints or transport errors.
type Notice func(string)

type cursor struct {
	second time.Time
	seen   map[[32]byte]int
}

func (c *cursor) options(container string, tail int64) *corev1.PodLogOptions {
	o := &corev1.PodLogOptions{Container: container, Follow: true, Timestamps: true}
	if c.second.IsZero() {
		o.TailLines = &tail
	} else {
		t := metav1.NewTime(c.second)
		o.SinceTime = &t
	}
	return o
}
func copyCounts(m map[[32]byte]int) map[[32]byte]int {
	n := make(map[[32]byte]int, len(m))
	for k, v := range m {
		n[k] = v
	}
	return n
}

var errLongLine = errors.New("log line exceeds limit")

// readLine drains oversize lines without allocating an unbounded buffer or
// abandoning the stream at the same poison line on every reconnect.
func readLine(r *bufio.Reader, limit int) (string, error) {
	b := make([]byte, 0, min(limit, 4096))
	overflow := false
	for {
		part, prefix, err := r.ReadLine()
		if len(b)+len(part) > limit {
			overflow = true
		} else if !overflow {
			b = append(b, part...)
		}
		if err != nil {
			if len(b) > 0 && err == io.EOF && !overflow {
				return string(b), nil
			}
			return "", err
		}
		if !prefix {
			if overflow {
				return "", errLongLine
			}
			return string(b), nil
		}
	}
}
func (c *cursor) consume(ctx context.Context, body io.Reader, base models.LogRecord, w config.Watcher, sink Sink, notice Notice) (int, error) {
	replay := copyCounts(c.seen)
	reader := bufio.NewReaderSize(body, 4096)
	delivered := 0
	overflowNoticed := false
	for {
		line, err := readLine(reader, w.MaxLineBytes)
		if errors.Is(err, errLongLine) {
			notice("oversize_line_discarded")
			continue
		}
		if err != nil {
			return delivered, err
		}
		stamp, msg, ok := strings.Cut(line, " ")
		if !ok {
			notice("invalid_timestamp_discarded")
			continue
		}
		ts, err := time.Parse(time.RFC3339Nano, stamp)
		if err != nil {
			notice("invalid_timestamp_discarded")
			continue
		}
		second := ts.Truncate(time.Second)
		if !c.second.IsZero() && second.Before(c.second) {
			continue
		}
		if second.After(c.second) {
			c.second = second
			c.seen = map[[32]byte]int{}
			replay = map[[32]byte]int{}
		}
		key := sha256.Sum256([]byte(line))
		if replay[key] > 0 {
			replay[key]--
			continue
		}
		record := base
		record.Timestamp = ts
		record.Message = msg
		if err := sink(ctx, record); err != nil {
			return delivered, err
		}
		delivered++
		if _, ok := c.seen[key]; ok || len(c.seen) < w.ReplayLimit {
			c.seen[key]++
		} else if !overflowNoticed {
			notice("replay_capacity_exceeded")
			overflowNoticed = true
		}
	}
}
func tail(ctx context.Context, client kubernetes.Interface, base models.LogRecord, w config.Watcher, open OpenLogs, sink Sink, notice Notice) {
	checkpoint := cursor{seen: map[[32]byte]int{}}
	delay := w.RetryMin.Value()
	for ctx.Err() == nil {
		body, err := open(ctx, client, base.Namespace, base.Pod, checkpoint.options(base.Container, w.InitialTailLines))
		delivered := 0
		if err == nil {
			notice("stream_opened")
			// Closing on cancellation also unblocks custom transports/readers in tests.
			stop := context.AfterFunc(ctx, func() { _ = body.Close() })
			delivered, err = checkpoint.consume(ctx, body, base, w, sink, notice)
			stop()
			_ = body.Close()
			notice("stream_closed")
		}
		if ctx.Err() != nil {
			return
		}
		if delivered > 0 {
			delay = w.RetryMin.Value()
		}
		notice("stream_reconnecting")
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(delay*2, w.RetryMax.Value())
	}
}
