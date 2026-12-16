package swift

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Event is one line in an events file: something that happened to one MT103 message.
// Kind is one of "sent", "dropped_at_source", "acked", "sla_breach" or "duplicate".
// Raw (the MT103 text) and Fault (the deliberately injected defect, if any) are set on
// "sent" events only. Fault is the answer key for the lakehouse's data-quality checks:
// it never travels over Kafka, so the checks cannot cheat by reading it.
type Event struct {
	Kind  string `json:"event"`
	TxID  string `json:"tx_id"`
	Raw   string `json:"raw,omitempty"`
	Fault string `json:"injected_fault,omitempty"`
	TS    string `json:"ts"`
}

// EventWriter appends events as JSON lines to current.jsonl.part in dir. Once the file
// is older than every, it is renamed to events-<start time>.jsonl, so any file named
// events-*.jsonl is complete and safe to upload. A nil *EventWriter does nothing.
type EventWriter struct {
	dir     string
	every   time.Duration
	mu      sync.Mutex
	f       *os.File
	started time.Time
	now     func() time.Time
}

// partName is the file currently being written. It is never uploaded.
const partName = "current.jsonl.part"

// TimeLayout is the event timestamp format: UTC with exactly 6 fractional digits, so Spark
// can parse it with one fixed pattern (Spark timestamps stop at microseconds).
const TimeLayout = "2006-01-02T15:04:05.000000Z07:00"

// NewEventWriter creates dir if needed and returns a writer that rolls files every interval.
func NewEventWriter(dir string, every time.Duration) (*EventWriter, error) {
	if every <= 0 {
		return nil, fmt.Errorf("event file interval must be positive, got %s", every)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &EventWriter{dir: dir, every: every, now: time.Now}, nil
}

// Write records one event. Errors are printed, not returned: losing an event file must
// not stop the payment simulation.
func (w *EventWriter) Write(kind, txID, raw, fault string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	if w.f == nil {
		f, err := os.OpenFile(filepath.Join(w.dir, partName), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			fmt.Printf("[EVENTS] open: %v\n", err)
			return
		}
		w.f, w.started = f, now
	}
	line, err := json.Marshal(Event{Kind: kind, TxID: txID, Raw: raw, Fault: fault, TS: now.UTC().Format(TimeLayout)})
	if err != nil {
		fmt.Printf("[EVENTS] encode: %v\n", err)
		return
	}
	if _, err := w.f.Write(append(line, '\n')); err != nil {
		fmt.Printf("[EVENTS] write: %v\n", err)
	}
	if now.Sub(w.started) >= w.every {
		if err := w.rotateLocked(); err != nil {
			fmt.Printf("[EVENTS] rotate: %v\n", err)
		}
	}
}

// Close finishes the current file so it becomes uploadable.
func (w *EventWriter) Close() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.rotateLocked()
}

func (w *EventWriter) rotateLocked() error {
	if w.f == nil {
		return nil
	}
	if err := w.f.Close(); err != nil {
		return err
	}
	w.f = nil
	done := filepath.Join(w.dir, "events-"+w.started.UTC().Format("20060102T150405.000000000Z")+".jsonl")
	return os.Rename(filepath.Join(w.dir, partName), done)
}

// events is where the producer and monitor record what happens. Nil (the default) means
// event files are switched off. Set it once, before the producer and monitor start.
var events *EventWriter

// SetEventWriter turns event files on. Call it before StartProducer and StartMonitor.
func SetEventWriter(w *EventWriter) { events = w }
