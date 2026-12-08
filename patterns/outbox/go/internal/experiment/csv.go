package experiment

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"time"
)

// CSVHeader is the first line of a results file. EXPERIMENTS.md describes
// each column; change the two together. New columns go on the end, so older
// results files keep lining up with the ones before them.
var CSVHeader = []string{
	"timestamp", "run_id", "mode", "orders", "fail_rate", "batch", "poll_interval_ms", "seed",
	"injected", "acked", "restarts", "committed", "deliveries",
	"lost", "ghost", "duplicate", "p50_ms", "p99_ms", "consume_timed_out",
	"relays", "hang_ms", "hangs", "max_claim_ms", "max_delay_ms",
	"max_place_order_ms", "place_timeout_ms",
	"pass_timeout_ms", "relay_idle_timeout_ms",
}

// Row is one run, as written to the results file.
type Row struct {
	Timestamp time.Time
	RunID     string
	Config    Config
	FailRate  float64
	Seed      int64
	Result    Result
}

// Fields renders r in CSVHeader order. Relay settings and the claim time are
// blank for the modes that have no relay, the hang columns are blank outside
// the hang modes, the place timeout is blank when no deadline was set, and the delays are blank when nothing was delivered, so an empty
// cell never reads as a measured zero.
func (r Row) Fields() []string {
	batch, poll, relays, maxClaim := "", "", "", ""
	if r.Config.Mode.HasRelay() {
		batch = strconv.Itoa(r.Config.BatchSize)
		poll = ms(r.Config.PollInterval)
		relays = strconv.Itoa(max(r.Config.Relays, 1))
		maxClaim = ms(r.Result.LongestClaim)
	}
	hang, hangs := "", ""
	if r.Config.Mode.Hangs() {
		hang = ms(r.Config.Hang)
		hangs = strconv.Itoa(r.Result.Hangs)
	}
	placeTimeout := ""
	if r.Config.PlaceTimeout > 0 {
		placeTimeout = ms(r.Config.PlaceTimeout)
	}
	passTimeout, idleTimeout := "", ""
	if r.Config.Mode.HasRelay() && r.Config.PassTimeout > 0 {
		passTimeout = ms(r.Config.PassTimeout)
	}
	if r.Config.Mode.HasRelay() && r.Config.RelayIdleTimeout > 0 {
		idleTimeout = ms(r.Config.RelayIdleTimeout)
	}
	maxDelay := ""
	if d, ok := Percentile(r.Result.Delays, 100); ok {
		maxDelay = ms(d)
	}
	p50, p99 := "", ""
	if d, ok := Percentile(r.Result.Delays, 50); ok {
		p50 = ms(d)
	}
	if d, ok := Percentile(r.Result.Delays, 99); ok {
		p99 = ms(d)
	}
	res := r.Result
	return []string{
		r.Timestamp.UTC().Format(time.RFC3339),
		r.RunID,
		string(r.Config.Mode),
		strconv.Itoa(r.Config.Orders),
		strconv.FormatFloat(r.FailRate, 'g', -1, 64),
		batch,
		poll,
		strconv.FormatInt(r.Seed, 10),
		strconv.Itoa(res.Injected),
		strconv.Itoa(res.Acked),
		strconv.Itoa(res.Restarts),
		strconv.Itoa(res.Committed),
		strconv.Itoa(res.Deliveries),
		strconv.Itoa(res.Lost),
		strconv.Itoa(res.Ghost),
		strconv.Itoa(res.Duplicate),
		p50,
		p99,
		strconv.FormatBool(res.ConsumeTimedOut),
		relays,
		hang,
		hangs,
		maxClaim,
		maxDelay,
		ms(r.Result.LongestPlaceOrder),
		placeTimeout,
		passTimeout,
		idleTimeout,
	}
}

// checkHeader returns an error if path exists, is not empty, and does not start
// with CSVHeader.
func checkHeader(path string) error {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open results file: %w", err)
	}
	defer f.Close()
	got, err := csv.NewReader(f).Read()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read results file header: %w", err)
	}
	if !slices.Equal(got, CSVHeader) {
		return fmt.Errorf("results file %s has %d columns, this version writes %d: write to a new file (-results)",
			path, len(got), len(CSVHeader))
	}
	return nil
}

func ms(d time.Duration) string {
	return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 3, 64)
}

// AppendCSV appends r to the file at path, creating it with CSVHeader first if
// it does not exist or is empty. The directory must already exist.
//
// A file whose header is not CSVHeader was written by an earlier version with
// fewer columns. AppendCSV refuses it rather than add rows that do not line up
// with that header; write to a new file instead.
func AppendCSV(path string, r Row) (err error) {
	if err := checkHeader(path); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open results file: %w", err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil && err == nil {
			err = fmt.Errorf("close results file: %w", cerr)
		}
	}()
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat results file: %w", err)
	}

	w := csv.NewWriter(f)
	if info.Size() == 0 {
		if err := w.Write(CSVHeader); err != nil {
			return fmt.Errorf("write header: %w", err)
		}
	}
	if err := w.Write(r.Fields()); err != nil {
		return fmt.Errorf("write row: %w", err)
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return fmt.Errorf("flush results file: %w", err)
	}
	return nil
}
