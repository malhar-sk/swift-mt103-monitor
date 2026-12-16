package swift

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// fakeClock lets a test move time forward by hand.
func fakeClock(w *EventWriter, start time.Time) *time.Time {
	cur := start
	w.now = func() time.Time { return cur }
	return &cur
}

func readEvents(t *testing.T, path string) []Event {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []Event
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var e Event
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			t.Fatalf("line is not JSON: %q: %v", sc.Text(), err)
		}
		out = append(out, e)
	}
	return out
}

func doneFiles(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "events-*.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestEventWriterWritesJSONLines(t *testing.T) {
	dir := t.TempDir()
	w, err := NewEventWriter(dir, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	fakeClock(w, time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC))
	w.Write("sent", "TXN1", "{1:F01DEUTDEDB}", "bad_bic")
	w.Write("acked", "TXN1", "", "")
	if got := doneFiles(t, dir); len(got) != 0 {
		t.Fatalf("file finished too early: %v", got)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	files := doneFiles(t, dir)
	if len(files) != 1 {
		t.Fatalf("want 1 finished file, got %v", files)
	}
	if _, err := os.Stat(filepath.Join(dir, partName)); !os.IsNotExist(err) {
		t.Fatalf("part file should be gone after Close")
	}
	evs := readEvents(t, files[0])
	if len(evs) != 2 {
		t.Fatalf("want 2 events, got %d", len(evs))
	}
	if evs[0].Kind != "sent" || evs[0].Raw == "" || evs[0].Fault != "bad_bic" {
		t.Fatalf("bad sent event: %+v", evs[0])
	}
	if evs[1].Kind != "acked" || evs[1].Raw != "" || evs[1].Fault != "" {
		t.Fatalf("bad acked event: %+v", evs[1])
	}
	if !regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$`).MatchString(evs[0].TS) {
		t.Fatalf("timestamp %q is not UTC with 6 fractional digits", evs[0].TS)
	}
	if _, err := time.Parse(TimeLayout, evs[0].TS); err != nil {
		t.Fatalf("bad timestamp %q", evs[0].TS)
	}
}

func TestEventWriterRollsFiles(t *testing.T) {
	dir := t.TempDir()
	w, err := NewEventWriter(dir, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	now := fakeClock(w, time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC))
	w.Write("sent", "TXN1", "raw", "")
	*now = now.Add(61 * time.Second)
	w.Write("sent", "TXN2", "raw", "")
	if got := doneFiles(t, dir); len(got) != 1 {
		t.Fatalf("want 1 finished file after a minute, got %v", got)
	}
	*now = now.Add(time.Second)
	w.Write("sent", "TXN3", "raw", "")
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	files := doneFiles(t, dir)
	if len(files) != 2 {
		t.Fatalf("want 2 finished files, got %v", files)
	}
	total := 0
	for _, f := range files {
		total += len(readEvents(t, f))
	}
	if total != 3 {
		t.Fatalf("want 3 events across files, got %d", total)
	}
}

func TestNilEventWriterIsSafe(t *testing.T) {
	var w *EventWriter
	w.Write("sent", "TXN1", "raw", "")
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestNewEventWriterRejectsBadInterval(t *testing.T) {
	if _, err := NewEventWriter(t.TempDir(), 0); err == nil {
		t.Fatal("want an error for a zero interval")
	}
}

func TestApplyFault(t *testing.T) {
	base := MT103{TxID: "TXN7", Sender: "DEUTDEDB", Receiver: "CHASUS33", Amount: 12.5, Currency: "USD",
		Timestamp: time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)}
	cases := map[string]string{
		"":                    `^\{1:F01DEUTDEDB\}\{2:I103CHASUS33X\}\{4::32A:261210USD12\.50-\}$`,
		"bad_bic":             `^\{1:F01BANK1\}`,
		"bad_currency":        `:32A:261210ZZZ12\.50-`,
		"non_positive_amount": `:32A:261210USD-13\.50-`,
		"bad_date":            `:32A:991399USD12\.50-`,
	}
	for kind, pattern := range cases {
		_, raw := ApplyFault(base, kind)
		if !regexp.MustCompile(pattern).MatchString(raw) {
			t.Errorf("fault %q: raw %q does not match %s", kind, raw, pattern)
		}
	}
	if _, raw := ApplyFault(base, ""); raw != base.Serialize() {
		t.Errorf("no fault should equal Serialize: %q", raw)
	}
}

func TestMaybeFaultRates(t *testing.T) {
	for i := 0; i < 1000; i++ {
		if f := maybeFault(0); f != "" {
			t.Fatalf("bad rate 0 injected %q", f)
		}
	}
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		f := maybeFault(1)
		if f == "" {
			t.Fatal("bad rate 1 injected nothing")
		}
		seen[f] = true
	}
	if len(seen) != len(faultKinds) {
		t.Fatalf("want all %d fault kinds over 1000 draws, saw %v", len(faultKinds), seen)
	}
	for k := range seen {
		if !strings.Contains(strings.Join(faultKinds, ","), k) {
			t.Fatalf("unknown fault kind %q", k)
		}
	}
}
