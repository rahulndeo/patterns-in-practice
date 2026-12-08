package experiment

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func readCSV(t *testing.T, path string) [][]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return rows
}

func TestAppendCSVWritesTheHeaderOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "results.csv")
	row := Row{
		Timestamp: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC),
		RunID:     "run-1",
		Config:    Config{Mode: Outbox, Orders: 10, BatchSize: 100, PollInterval: 500 * time.Millisecond},
		FailRate:  0.01,
		Seed:      3,
		Result: Result{
			Report:   Report{Committed: 10, Deliveries: 12, Duplicate: 2, Delays: durations(1, 2, 3)},
			Injected: 1, Acked: 12, Restarts: 1, LongestClaim: 40 * time.Millisecond,
			LongestPlaceOrder: 500 * time.Microsecond,
		},
	}
	for range 2 {
		if err := AppendCSV(path, row); err != nil {
			t.Fatalf("AppendCSV: %v", err)
		}
	}

	rows := readCSV(t, path)
	if len(rows) != 3 {
		t.Fatalf("file has %d rows, want a header and two runs", len(rows))
	}
	if !slices.Equal(rows[0], CSVHeader) {
		t.Errorf("header = %q, want %q", rows[0], CSVHeader)
	}
	want := []string{
		"2026-11-29T12:00:00Z", "run-1", "outbox", "10", "0.01", "100", "500.000", "3",
		"1", "12", "1", "10", "12", "0", "0", "2", "2.000", "3.000", "false",
		"1", "", "", "40.000", "3.000",
		"0.500", "",
		"", "",
	}
	if !slices.Equal(rows[1], want) {
		t.Errorf("row = %q\nwant  %q", rows[1], want)
	}
}

func TestRowLeavesUnmeasuredCellsBlank(t *testing.T) {
	r := Row{Config: Config{Mode: SaveThenSend, Orders: 5, BatchSize: 100, PollInterval: time.Second}}
	got := map[string]string{}
	for i, f := range r.Fields() {
		got[CSVHeader[i]] = f
	}
	for _, col := range []string{"batch", "poll_interval_ms", "p50_ms", "p99_ms",
		"relays", "hang_ms", "hangs", "max_claim_ms", "max_delay_ms"} {
		if got[col] != "" {
			t.Errorf("%s = %q for a naive run with no deliveries, want blank", col, got[col])
		}
	}
	if len(r.Fields()) != len(CSVHeader) {
		t.Errorf("Fields() has %d cells, header has %d", len(r.Fields()), len(CSVHeader))
	}
}

func TestRowFillsTheHangColumnsForNaiveHang(t *testing.T) {
	r := Row{
		Config: Config{Mode: NaiveHang, Orders: 5, BatchSize: 100, PollInterval: time.Second, Relays: 2, Hang: time.Second},
		Result: Result{Hangs: 2, LongestPlaceOrder: 1200 * time.Millisecond},
	}
	got := map[string]string{}
	for i, f := range r.Fields() {
		got[CSVHeader[i]] = f
	}
	want := map[string]string{
		"hang_ms": "1000.000", "hangs": "2", "max_place_order_ms": "1200.000",
		// No relay, so its settings are blank even if passed in.
		"relays": "", "batch": "", "max_claim_ms": "",
	}
	for col, v := range want {
		if got[col] != v {
			t.Errorf("%s = %q, want %q", col, got[col], v)
		}
	}
}

func TestRowFillsTheHangColumnsOnlyForOutboxHang(t *testing.T) {
	cfg := Config{Mode: OutboxHang, Orders: 5, BatchSize: 100, PollInterval: time.Second, Relays: 2, Hang: 1500 * time.Millisecond}
	r := Row{Config: cfg, Result: Result{Hangs: 3, LongestClaim: 1600 * time.Millisecond}}
	got := map[string]string{}
	for i, f := range r.Fields() {
		got[CSVHeader[i]] = f
	}
	want := map[string]string{"relays": "2", "hang_ms": "1500.000", "hangs": "3", "max_claim_ms": "1600.000"}
	for col, v := range want {
		if got[col] != v {
			t.Errorf("%s = %q, want %q", col, got[col], v)
		}
	}

	cfg.Mode = Outbox
	r.Config = cfg
	got = map[string]string{}
	for i, f := range r.Fields() {
		got[CSVHeader[i]] = f
	}
	if got["hang_ms"] != "" || got["hangs"] != "" {
		t.Errorf("outbox row has hang_ms=%q hangs=%q, want both blank", got["hang_ms"], got["hangs"])
	}
}

func TestRowRecordsThePlaceTimeoutOnlyWhenSet(t *testing.T) {
	col := slices.Index(CSVHeader, "place_timeout_ms")
	if col < 0 {
		t.Fatal("CSVHeader has no place_timeout_ms column")
	}
	r := Row{Config: Config{Mode: NaiveHang, Orders: 1, Hang: 10 * time.Second}}
	if got := r.Fields()[col]; got != "" {
		t.Errorf("place_timeout_ms with no deadline = %q, want blank", got)
	}
	r.Config.PlaceTimeout = 5 * time.Second
	if got := r.Fields()[col]; got != "5000.000" {
		t.Errorf("place_timeout_ms = %q, want %q", got, "5000.000")
	}
}

func TestCSVHeaderKeepsTheOriginalColumnsFirst(t *testing.T) {
	// Results files written before the hang columns existed must still line up.
	original := []string{
		"timestamp", "run_id", "mode", "orders", "fail_rate", "batch", "poll_interval_ms", "seed",
		"injected", "acked", "restarts", "committed", "deliveries",
		"lost", "ghost", "duplicate", "p50_ms", "p99_ms", "consume_timed_out",
	}
	if !slices.Equal(CSVHeader[:len(original)], original) {
		t.Errorf("CSVHeader starts %q, want %q", CSVHeader[:len(original)], original)
	}
}

func TestRowRecordsTheRelayTimeoutsOnlyForRelayModes(t *testing.T) {
	pass, idle := slices.Index(CSVHeader, "pass_timeout_ms"), slices.Index(CSVHeader, "relay_idle_timeout_ms")
	if pass < 0 || idle < 0 {
		t.Fatal("CSVHeader is missing pass_timeout_ms or relay_idle_timeout_ms")
	}
	cfg := Config{Mode: OutboxHang, Orders: 1, BatchSize: 100, PollInterval: time.Second, Hang: time.Second}
	r := Row{Config: cfg}
	if f := r.Fields(); f[pass] != "" || f[idle] != "" {
		t.Errorf("unset timeouts = %q, %q; want both blank", f[pass], f[idle])
	}
	r.Config.PassTimeout, r.Config.RelayIdleTimeout = 5*time.Second, time.Minute
	if f := r.Fields(); f[pass] != "5000.000" || f[idle] != "60000.000" {
		t.Errorf("timeouts = %q, %q; want 5000.000 and 60000.000", f[pass], f[idle])
	}
	r.Config.Mode = NaiveHang
	if f := r.Fields(); f[pass] != "" || f[idle] != "" {
		t.Errorf("naive-hang timeouts = %q, %q; want both blank: there is no relay", f[pass], f[idle])
	}
}

func TestAppendCSVRefusesAFileWithAnOlderHeader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "results.csv")
	older := strings.Join(CSVHeader[:len(CSVHeader)-2], ",") + "\n"
	if err := os.WriteFile(path, []byte(older), 0o644); err != nil {
		t.Fatal(err)
	}
	row := Row{Config: Config{Mode: SaveThenSend, Orders: 1}}
	if err := AppendCSV(path, row); err == nil || !strings.Contains(err.Error(), "new file") {
		t.Fatalf("AppendCSV() error = %v, want a refusal that names a new file", err)
	}
	if b, _ := os.ReadFile(path); string(b) != older {
		t.Errorf("file changed after a refused append:\n%s", b)
	}
}
