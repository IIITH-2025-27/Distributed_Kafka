// Package metrics provides lightweight counters, gauges and timers exposed as
// JSON over HTTP, plus a JSONL event log used by the benchmark harness (FR-28).
package metrics

import (
	"encoding/json"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Counter is a monotonically increasing count.
type Counter struct{ v atomic.Int64 }

func (c *Counter) Add(n int64) { c.v.Add(n) }
func (c *Counter) Inc()        { c.v.Add(1) }
func (c *Counter) Value() int64 {
	return c.v.Load()
}

// Gauge is a value that can go up and down.
type Gauge struct{ v atomic.Int64 }

func (g *Gauge) Set(n int64)  { g.v.Store(n) }
func (g *Gauge) Value() int64 { return g.v.Load() }

// Timer summarises durations in milliseconds.
type Timer struct {
	mu    sync.Mutex
	count int64
	sum   float64
	min   float64
	max   float64
	last  float64
}

// Observe records one duration.
func (t *Timer) Observe(d time.Duration) {
	ms := float64(d.Microseconds()) / 1000
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.count == 0 || ms < t.min {
		t.min = ms
	}
	if ms > t.max {
		t.max = ms
	}
	t.count++
	t.sum += ms
	t.last = ms
}

type timerSnapshot struct {
	Count  int64   `json:"count"`
	MeanMs float64 `json:"mean_ms"`
	MinMs  float64 `json:"min_ms"`
	MaxMs  float64 `json:"max_ms"`
	LastMs float64 `json:"last_ms"`
}

func (t *Timer) snapshot() timerSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := timerSnapshot{Count: t.count, MinMs: t.min, MaxMs: t.max, LastMs: t.last}
	if t.count > 0 {
		s.MeanMs = math.Round(t.sum/float64(t.count)*1000) / 1000
	}
	return s
}

// Registry holds named metrics.
type Registry struct {
	mu       sync.Mutex
	counters map[string]*Counter
	gauges   map[string]*Gauge
	timers   map[string]*Timer
	start    time.Time
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{
		counters: map[string]*Counter{}, gauges: map[string]*Gauge{}, timers: map[string]*Timer{},
		start: time.Now(),
	}
}

// Default is the process-wide registry.
var Default = NewRegistry()

// Counter returns (creating if needed) the named counter.
func (r *Registry) Counter(name string) *Counter {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.counters[name]
	if !ok {
		c = &Counter{}
		r.counters[name] = c
	}
	return c
}

// Gauge returns (creating if needed) the named gauge.
func (r *Registry) Gauge(name string) *Gauge {
	r.mu.Lock()
	defer r.mu.Unlock()
	g, ok := r.gauges[name]
	if !ok {
		g = &Gauge{}
		r.gauges[name] = g
	}
	return g
}

// Timer returns (creating if needed) the named timer.
func (r *Registry) Timer(name string) *Timer {
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.timers[name]
	if !ok {
		t = &Timer{}
		r.timers[name] = t
	}
	return t
}

// Snapshot returns every metric as a JSON-friendly map.
func (r *Registry) Snapshot() map[string]interface{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]interface{}{"uptime_s": int64(time.Since(r.start).Seconds())}
	cs, gs, ts := map[string]interface{}{}, map[string]interface{}{}, map[string]interface{}{}
	for k, c := range r.counters {
		cs[k] = c.Value()
	}
	for k, g := range r.gauges {
		gs[k] = g.Value()
	}
	for k, t := range r.timers {
		ts[k] = t.snapshot()
	}
	out["counters"] = cs
	out["gauges"] = gs
	out["timers"] = ts
	return out
}

// Handler serves the registry as JSON.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		enc.Encode(r.Snapshot())
	})
}
