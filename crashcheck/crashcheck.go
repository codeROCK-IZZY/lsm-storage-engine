// Package crashcheck runs a random workload against the store on a CrashFS, cuts the power
// at a random filesystem operation, reopens the database from what a restarted machine
// would find on disk, and checks it against the writes that were acknowledged.
//
// A trial can fail in four ways:
//
//   - lost: an acknowledged write is missing or an older value came back;
//   - corrupt: a value came back that was never written for that key;
//   - torn batch: part of a batch is visible and part is not;
//   - unopenable: Open fails, so the whole database is unavailable.
//
// The write in flight at the crash was not acknowledged, so either outcome is allowed for
// it, as long as its batch is all or nothing.
package crashcheck

import (
	"bytes"
	"fmt"
	"math/rand/v2"

	"github.com/codeROCK-IZZY/lsm-storage-engine/lsm"
	"github.com/codeROCK-IZZY/lsm-storage-engine/vfs"
)

// SmallOptions makes flushes and compactions happen every few dozen writes, so a crash
// lands in the middle of them often.
func SmallOptions() lsm.Options {
	return lsm.Options{
		MemtableSize:        4 << 10,
		BlockSize:           512,
		L0CompactionTrigger: 2,
		LevelBaseBytes:      24 << 10,
		LevelMultiplier:     4,
		TargetFileSize:      8 << 10,
	}
}

// Outcome is the result of one trial.
type Outcome struct {
	Seed         uint64
	CrashAt      int // filesystem operation the power was cut at
	Acked        int // batches acknowledged before the crash
	Lost         int // keys whose acknowledged value is missing or older
	Corrupt      int // keys holding a value never written for them
	TornBatch    bool
	OpenErr      error
	ScanMismatch int // keys where Scan and Get disagree
}

// Failed reports whether the trial broke any guarantee.
func (o Outcome) Failed() bool {
	return o.Lost > 0 || o.Corrupt > 0 || o.TornBatch || o.OpenErr != nil || o.ScanMismatch > 0
}

func (o Outcome) String() string {
	return fmt.Sprintf("seed=%d crashAt=%d acked=%d lost=%d corrupt=%d torn=%v open=%v scan=%d",
		o.Seed, o.CrashAt, o.Acked, o.Lost, o.Corrupt, o.TornBatch, o.OpenErr, o.ScanMismatch)
}

const keySpace = 200

type workload struct {
	batches []*lsm.Batch
	writes  []map[string]*string // per batch: key -> value (nil = delete)
}

func newWorkload(seed uint64, n int) *workload {
	rng := rand.New(rand.NewPCG(seed, 7))
	w := &workload{}
	for i := 0; i < n; i++ {
		size := 1
		if rng.IntN(20) == 0 {
			size = 2 + rng.IntN(4)
		}
		var b lsm.Batch
		writes := map[string]*string{}
		for j := 0; j < size; j++ {
			key := fmt.Sprintf("key-%04d", rng.IntN(keySpace))
			if rng.IntN(7) == 0 {
				b.Delete([]byte(key))
				writes[key] = nil
				continue
			}
			v := fmt.Sprintf("%s=v%d.%d;", key, i, j)
			v += string(bytes.Repeat([]byte{'a' + byte(rng.IntN(26))}, rng.IntN(180)))
			b.Set([]byte(key), []byte(v))
			writes[key] = &v
		}
		w.batches = append(w.batches, &b)
		w.writes = append(w.writes, writes)
	}
	return w
}

// run applies the workload until an error and returns how many batches were acknowledged.
func (w *workload) run(fs vfs.FS, opts lsm.Options) int {
	db, err := lsm.Open(fs, opts)
	if err != nil {
		return 0
	}
	for i, b := range w.batches {
		if err := db.Apply(b); err != nil {
			return i
		}
	}
	_ = db.Close()
	return len(w.batches)
}

// Trial runs one crash trial with a workload of n batches.
func Trial(opts lsm.Options, seed uint64, n int) Outcome {
	w := newWorkload(seed, n)
	// Dry run without a crash to count the filesystem operations the workload performs.
	dry := vfs.NewCrashFS(seed)
	w.run(dry, opts)
	total := dry.Ops()

	rng := rand.New(rand.NewPCG(seed, 11))
	fs := vfs.NewCrashFS(seed)
	out := Outcome{Seed: seed, CrashAt: 1 + rng.IntN(total)}
	fs.CrashAfter(out.CrashAt)
	out.Acked = w.run(fs, opts)
	if !fs.Crashed() {
		fs.CrashNow()
	}

	acked := map[string]*string{}
	ever := map[string]map[string]bool{}
	for i := range w.writes {
		for k, v := range w.writes[i] {
			if v != nil {
				if ever[k] == nil {
					ever[k] = map[string]bool{}
				}
				ever[k][*v] = true
			}
			if i < out.Acked {
				acked[k] = v
			}
		}
	}
	var inflight map[string]*string
	if out.Acked < len(w.writes) {
		inflight = w.writes[out.Acked]
	}

	db, err := lsm.Open(fs.Image(), opts)
	if err != nil {
		out.OpenErr = err
		return out
	}
	defer db.Close()
	got := map[string]*string{}
	for i := 0; i < keySpace; i++ {
		k := fmt.Sprintf("key-%04d", i)
		v, ok, err := db.Get([]byte(k))
		if err != nil {
			out.OpenErr = fmt.Errorf("get %s: %w", k, err)
			return out
		}
		if ok {
			s := string(v)
			got[k] = &s
		}
	}
	scanned := map[string]string{}
	if err := db.Scan(nil, nil, func(k, v []byte) bool {
		scanned[string(k)] = string(v)
		return true
	}); err != nil {
		out.OpenErr = fmt.Errorf("scan: %w", err)
		return out
	}
	for k, v := range got {
		if s, ok := scanned[k]; !ok || s != *v {
			out.ScanMismatch++
		}
	}
	for k := range scanned {
		if _, ok := got[k]; !ok {
			out.ScanMismatch++
		}
	}

	eq := func(a, b *string) bool { return (a == nil && b == nil) || (a != nil && b != nil && *a == *b) }
	applied, notApplied := 0, 0
	for i := 0; i < keySpace; i++ {
		k := fmt.Sprintf("key-%04d", i)
		g, want := got[k], acked[k]
		if fly, ok := inflight[k]; ok {
			switch {
			case eq(g, fly) && eq(g, want):
			case eq(g, fly):
				applied++
				continue
			case eq(g, want):
				notApplied++
				continue
			}
		}
		if eq(g, want) {
			continue
		}
		if g != nil && !ever[k][*g] {
			out.Corrupt++
		} else {
			out.Lost++
		}
	}
	out.TornBatch = applied > 0 && notApplied > 0
	return out
}

// Summary aggregates trials of one configuration.
type Summary struct {
	Name        string `json:"name"`
	Trials      int    `json:"trials"`
	Failed      int    `json:"failed_trials"`
	LostTrials  int    `json:"trials_with_lost_writes"`
	LostKeys    int    `json:"lost_keys"`
	Corrupt     int    `json:"trials_with_corrupt_values"`
	TornBatches int    `json:"torn_batches"`
	Unopenable  int    `json:"unopenable"`
	ScanErrors  int    `json:"scan_mismatch_trials"`
	Example     string `json:"example_failure,omitempty"`
}

// Run executes trials of one configuration with seeds base, base+1, ...
func Run(name string, opts lsm.Options, trials int, base uint64, batches int) Summary {
	s := Summary{Name: name, Trials: trials}
	for i := 0; i < trials; i++ {
		o := Trial(opts, base+uint64(i), batches)
		if !o.Failed() {
			continue
		}
		s.Failed++
		if s.Example == "" {
			s.Example = o.String()
		}
		if o.Lost > 0 {
			s.LostTrials++
			s.LostKeys += o.Lost
		}
		if o.Corrupt > 0 {
			s.Corrupt++
		}
		if o.TornBatch {
			s.TornBatches++
		}
		if o.OpenErr != nil {
			s.Unopenable++
		}
		if o.ScanMismatch > 0 {
			s.ScanErrors++
		}
	}
	return s
}

// RotOutcome is the result of flipping one bit in one table file.
type RotOutcome int

const (
	// RotHarmless: every key still reads back its correct value.
	RotHarmless RotOutcome = iota
	// RotDetected: Open, Get or Scan returned an error instead of an answer.
	RotDetected
	// RotSilent: a wrong value, a missing key or an extra key, with no error.
	RotSilent
)

// BitRot writes the workload, closes the database, flips one random bit in one random table
// file, reopens it and reads every key back.
func BitRot(opts lsm.Options, seed uint64, n int) RotOutcome {
	w := newWorkload(seed, n)
	fs := vfs.NewCrashFS(seed)
	w.run(fs, opts)
	final := map[string]*string{}
	for _, writes := range w.writes {
		for k, v := range writes {
			final[k] = v
		}
	}
	rng := rand.New(rand.NewPCG(seed, 13))
	names, _ := fs.List()
	var tables []string
	for _, name := range names {
		if len(name) > 4 && name[len(name)-4:] == ".sst" {
			tables = append(tables, name)
		}
	}
	if len(tables) == 0 {
		return RotHarmless
	}
	name := tables[rng.IntN(len(tables))]
	f, err := fs.Open(name)
	if err != nil {
		return RotDetected
	}
	size, _ := f.Size()
	if err := fs.FlipBit(name, rng.Int64N(size), uint(rng.IntN(8))); err != nil {
		return RotDetected
	}
	db, err := lsm.Open(fs, opts)
	if err != nil {
		return RotDetected
	}
	defer db.Close()
	silent := false
	for i := 0; i < keySpace; i++ {
		k := fmt.Sprintf("key-%04d", i)
		v, ok, err := db.Get([]byte(k))
		if err != nil {
			return RotDetected
		}
		want := final[k]
		if ok != (want != nil) || (ok && string(v) != *want) {
			silent = true
		}
	}
	err = db.Scan(nil, nil, func(k, v []byte) bool {
		if want := final[string(k)]; want == nil || *want != string(v) {
			silent = true
		}
		return true
	})
	if err != nil {
		return RotDetected
	}
	if silent {
		return RotSilent
	}
	return RotHarmless
}

// RotSummary counts bit-rot trials by outcome.
type RotSummary struct {
	Name     string `json:"name"`
	Trials   int    `json:"trials"`
	Harmless int    `json:"harmless"`
	Detected int    `json:"detected"`
	Silent   int    `json:"silent_wrong_answers"`
}

// RunBitRot executes trials with seeds base, base+1, ...
func RunBitRot(name string, opts lsm.Options, trials int, base uint64, batches int) RotSummary {
	s := RotSummary{Name: name, Trials: trials}
	for i := 0; i < trials; i++ {
		switch BitRot(opts, base+uint64(i), batches) {
		case RotHarmless:
			s.Harmless++
		case RotDetected:
			s.Detected++
		case RotSilent:
			s.Silent++
		}
	}
	return s
}
