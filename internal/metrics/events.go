package metrics

import (
	"encoding/json"
	"os"
	"sync"
	"time"
)

// EventLog appends timestamped JSON events, one per line. Each write goes
// straight to the OS (no user-space buffer), so events survive a kill -9.
// A nil *EventLog is valid and discards everything.
type EventLog struct {
	mu sync.Mutex
	f  *os.File
}

// OpenEventLog opens path for appending. An empty path returns nil.
func OpenEventLog(path string) (*EventLog, error) {
	if path == "" {
		return nil, nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &EventLog{f: f}, nil
}

// Emit writes one event with the current time in unix milliseconds.
func (e *EventLog) Emit(eventType string, fields map[string]interface{}) {
	if e == nil {
		return
	}
	m := make(map[string]interface{}, len(fields)+2)
	for k, v := range fields {
		m[k] = v
	}
	m["ts_ms"] = time.Now().UnixMilli()
	m["type"] = eventType
	b, err := json.Marshal(m)
	if err != nil {
		return
	}
	b = append(b, '\n')
	e.mu.Lock()
	e.f.Write(b)
	e.mu.Unlock()
}

// Close closes the file.
func (e *EventLog) Close() error {
	if e == nil {
		return nil
	}
	return e.f.Close()
}

// Event is a decoded event line.
type Event map[string]interface{}

// Type returns the event type.
func (e Event) Type() string { s, _ := e["type"].(string); return s }

// TS returns the event time in unix milliseconds.
func (e Event) TS() int64 { return e.Int("ts_ms") }

// Int returns a numeric field.
func (e Event) Int(k string) int64 {
	switch v := e[k].(type) {
	case float64:
		return int64(v)
	case int64:
		return v
	}
	return 0
}

// Str returns a string field.
func (e Event) Str(k string) string { s, _ := e[k].(string); return s }
