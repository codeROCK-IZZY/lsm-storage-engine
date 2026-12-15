// Command evaluate measures the store and writes eval/reports/results.json and summary.md.
//
//  1. Crash safety: random workloads on a simulated disk, power cut at a random filesystem
//     operation, reopened and checked against acknowledged writes. Once with every safety
//     measure, then with each one switched off.
//  2. Bit rot: one flipped bit in one table file, with and without block checksums.
//  3. Bloom filters: block reads per lookup of missing and present keys.
//  4. Compaction: write, read and space amplification, leveled vs no compaction.
//  5. Group commit: fsynced write throughput with 1 to 64 concurrent writers.
//
// Parts 3 to 5 run on the real disk in a temporary directory. With -gate the command exits 1
// if the full configuration has any crash or silent-corruption failure, or if an ablation
// fails to break (which would mean the test cannot see the failure it is meant to catch).
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/codeROCK-IZZY/lsm-storage-engine/crashcheck"
	"github.com/codeROCK-IZZY/lsm-storage-engine/lsm"
	"github.com/codeROCK-IZZY/lsm-storage-engine/vfs"
)

type report struct {
	Machine     string                  `json:"machine"`
	Crash       []crashcheck.Summary    `json:"crash"`
	BitRot      []crashcheck.RotSummary `json:"bit_rot"`
	Bloom       []bloomResult           `json:"bloom"`
	Compaction  []ampResult             `json:"compaction"`
	GroupCommit []commitResult          `json:"group_commit"`
}

func main() {
	trials := flag.Int("trials", 500, "crash and bit-rot trials per configuration")
	quick := flag.Bool("quick", false, "smaller disk workloads (CI)")
	gate := flag.Bool("gate", false, "exit 1 if a guarantee is broken or an ablation shows nothing")
	out := flag.String("out", "eval/reports", "output directory")
	flag.Parse()

	r := report{Machine: fmt.Sprintf("%s/%s, %d CPUs, Go %s", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())}
	small := crashcheck.SmallOptions()
	with := func(f func(*lsm.Options)) lsm.Options { o := small; f(&o); return o }
	configs := []struct {
		name string
		opts lsm.Options
	}{
		{"all safety measures", small},
		{"log not fsynced (SyncNever)", with(func(o *lsm.Options) { o.Sync = lsm.SyncNever })},
		{"no checksums", with(func(o *lsm.Options) { o.Unsafe.NoChecksums = true })},
		{"manifest overwritten in place", with(func(o *lsm.Options) { o.Unsafe.InPlaceManifest = true })},
		{"new tables not fsynced", with(func(o *lsm.Options) { o.Unsafe.NoTableSync = true })},
		{"directory not fsynced", with(func(o *lsm.Options) { o.Unsafe.NoDirSync = true })},
	}
	fmt.Println("crash trials:")
	for _, c := range configs {
		s := crashcheck.Run(c.name, c.opts, *trials, 1_000_000, 600)
		r.Crash = append(r.Crash, s)
		fmt.Printf("  %-32s failed %4d/%d  lost-write trials %4d (%d keys)  corrupt %d  torn batches %d  unopenable %d\n",
			s.Name, s.Failed, s.Trials, s.LostTrials, s.LostKeys, s.Corrupt, s.TornBatches, s.Unopenable)
	}
	fmt.Println("bit rot in table files:")
	for _, c := range configs[:3:3] {
		if c.name == configs[1].name {
			continue
		}
		s := crashcheck.RunBitRot(c.name, c.opts, *trials, 2_000_000, 600)
		r.BitRot = append(r.BitRot, s)
		fmt.Printf("  %-32s harmless %4d  detected %4d  silent wrong answers %4d\n", s.Name, s.Harmless, s.Detected, s.Silent)
	}

	dir, err := os.MkdirTemp("", "lsm-eval-")
	check(err)
	defer os.RemoveAll(dir)
	keys, writes := 200_000, 500_000
	if *quick {
		keys, writes = 40_000, 100_000
	}
	r.Bloom = bloomBench(dir, keys)
	r.Compaction = ampBench(dir, writes, writes/10)
	r.GroupCommit = commitBench(dir, *quick)

	check(os.MkdirAll(*out, 0o755))
	b, err := json.MarshalIndent(r, "", "  ")
	check(err)
	check(os.WriteFile(filepath.Join(*out, "results.json"), append(b, '\n'), 0o644))
	check(os.WriteFile(filepath.Join(*out, "summary.md"), []byte(summary(r)), 0o644))

	if *gate {
		var problems []string
		full := r.Crash[0]
		if full.Failed > 0 {
			problems = append(problems, fmt.Sprintf("full configuration failed %d crash trials: %s", full.Failed, full.Example))
		}
		if r.BitRot[0].Silent > 0 {
			problems = append(problems, fmt.Sprintf("full configuration gave %d silent wrong answers under bit rot", r.BitRot[0].Silent))
		}
		for _, s := range r.Crash[1:] {
			if s.Name != "no checksums" && s.Failed == 0 {
				problems = append(problems, "ablation showed no failure: "+s.Name)
			}
		}
		if r.BitRot[1].Silent == 0 {
			problems = append(problems, "bit rot without checksums showed no silent failure")
		}
		if len(problems) > 0 {
			fmt.Println("GATE FAILED:\n  " + strings.Join(problems, "\n  "))
			os.Exit(1)
		}
		fmt.Println("gate: passed")
	}
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func key(i int) []byte { return []byte(fmt.Sprintf("user%012d", i)) }

func value(rng *rand.Rand) []byte {
	v := make([]byte, 100)
	for i := range v {
		v[i] = 'a' + byte(rng.IntN(26))
	}
	return v
}

func openOS(dir string, o lsm.Options) *lsm.DB {
	check(os.RemoveAll(dir))
	fs, err := vfs.NewOS(dir)
	check(err)
	db, err := lsm.Open(fs, o)
	check(err)
	return db
}

func diskOptions() lsm.Options {
	return lsm.Options{MemtableSize: 1 << 20, TargetFileSize: 1 << 20, LevelBaseBytes: 4 << 20, Sync: lsm.SyncNever}
}

type bloomResult struct {
	Config                string  `json:"config"`
	Keys                  int     `json:"keys"`
	Tables                int     `json:"tables"`
	MissingBlockReads     float64 `json:"block_reads_per_missing_lookup"`
	MissingMicros         float64 `json:"us_per_missing_lookup"`
	PresentBlockReads     float64 `json:"block_reads_per_present_lookup"`
	PresentMicros         float64 `json:"us_per_present_lookup"`
	MeasuredFalsePositive float64 `json:"false_positive_rate"`
}

func bloomBench(dir string, n int) []bloomResult {
	var out []bloomResult
	for _, bits := range []int{-1, 5, 10, 16} {
		o := diskOptions()
		o.BloomBitsPerKey = bits
		o.DisableCompaction = true // many overlapping L0 tables: the case filters exist for
		db := openOS(filepath.Join(dir, "bloom"), o)
		rng := rand.New(rand.NewPCG(1, 1))
		var b lsm.Batch
		// Random order, so every table spans the whole key range and a lookup has to consider
		// all of them.
		for _, i := range rng.Perm(n) {
			b.Set(key(i*2), value(rng)) // even keys exist, odd keys do not
			if b.Len() == 100 {
				check(db.Apply(&b))
				b = lsm.Batch{}
			}
		}
		check(db.Apply(&b))
		check(db.Close())
		db = openOS2(filepath.Join(dir, "bloom"), o)
		tables := 0
		for _, l := range db.Levels() {
			tables += l.Files
		}
		measure := func(odd bool) (float64, float64, lsm.Stats) {
			before := db.Stats()
			lookups := 20_000
			start := time.Now()
			for i := 0; i < lookups; i++ {
				k := rng.IntN(n) * 2
				if odd {
					k++
				}
				_, _, err := db.Get(key(k))
				check(err)
			}
			el := time.Since(start)
			after := db.Stats()
			d := lsm.Stats{BlockReads: after.BlockReads - before.BlockReads, TablesProbed: after.TablesProbed - before.TablesProbed}
			return float64(d.BlockReads) / float64(lookups), float64(el.Microseconds()) / float64(lookups), d
		}
		mr, mus, md := measure(true)
		pr, pus, _ := measure(false)
		name := "no bloom filter"
		if bits > 0 {
			name = fmt.Sprintf("%d bits per key", bits)
		}
		res := bloomResult{Config: name, Keys: n, Tables: tables, MissingBlockReads: mr, MissingMicros: mus, PresentBlockReads: pr, PresentMicros: pus}
		if bits > 0 && md.TablesProbed > 0 {
			res.MeasuredFalsePositive = float64(md.BlockReads) / float64(md.TablesProbed)
		}
		out = append(out, res)
		fmt.Printf("bloom %-16s %3d tables  missing: %.2f block reads, %.1f us  present: %.2f block reads, %.1f us  FP %.4f\n",
			name, tables, mr, mus, pr, pus, res.MeasuredFalsePositive)
		check(db.Close())
	}
	return out
}

// openOS2 reopens without wiping the directory.
func openOS2(dir string, o lsm.Options) *lsm.DB {
	fs, err := vfs.NewOS(dir)
	check(err)
	db, err := lsm.Open(fs, o)
	check(err)
	return db
}

type ampResult struct {
	Config            string  `json:"config"`
	Writes            int     `json:"writes"`
	DistinctKeys      int     `json:"distinct_keys"`
	WriteAmp          float64 `json:"write_amplification"`
	SpaceAmp          float64 `json:"space_amplification"`
	TablesPerGet      float64 `json:"tables_probed_per_get"`
	BlockReadsPerGet  float64 `json:"block_reads_per_get"`
	MicrosPerGet      float64 `json:"us_per_get"`
	BlockReadsPerScan float64 `json:"block_reads_per_100_key_scan"`
	MicrosPerScan     float64 `json:"us_per_100_key_scan"`
	Tables            int     `json:"tables"`
	Seconds           float64 `json:"load_seconds"`
}

func ampBench(dir string, writes, distinct int) []ampResult {
	var out []ampResult
	for _, disable := range []bool{false, true} {
		o := diskOptions()
		o.DisableCompaction = disable
		db := openOS(filepath.Join(dir, "amp"), o)
		rng := rand.New(rand.NewPCG(2, 2))
		start := time.Now()
		var b lsm.Batch
		for i := 0; i < writes; i++ {
			b.Set(key(rng.IntN(distinct)), value(rng))
			if b.Len() == 100 {
				check(db.Apply(&b))
				b = lsm.Batch{}
			}
		}
		check(db.Apply(&b))
		load := time.Since(start)
		s := db.Stats()
		var disk int64
		tables := 0
		for _, l := range db.Levels() {
			disk += l.Bytes
			tables += l.Files
		}
		live := int64(distinct) * int64(len(key(0))+100)
		before := db.Stats()
		gets := 20_000
		t0 := time.Now()
		for i := 0; i < gets; i++ {
			_, _, err := db.Get(key(rng.IntN(distinct)))
			check(err)
		}
		el := time.Since(t0)
		after := db.Stats()
		scans := 2_000
		t1 := time.Now()
		for i := 0; i < scans; i++ {
			n := 0
			check(db.Scan(key(rng.IntN(distinct)), nil, func(k, v []byte) bool { n++; return n < 100 }))
		}
		elScan := time.Since(t1)
		afterScan := db.Stats()
		name := "leveled compaction"
		if disable {
			name = "no compaction (flush only)"
		}
		r := ampResult{
			Config: name, Writes: writes, DistinctKeys: distinct,
			WriteAmp:          float64(s.WALBytes+s.TableBytesWritten) / float64(s.UserBytes),
			SpaceAmp:          float64(disk) / float64(live),
			TablesPerGet:      float64(after.TablesProbed-before.TablesProbed) / float64(gets),
			BlockReadsPerGet:  float64(after.BlockReads-before.BlockReads) / float64(gets),
			MicrosPerGet:      float64(el.Microseconds()) / float64(gets),
			BlockReadsPerScan: float64(afterScan.BlockReads-after.BlockReads) / float64(scans),
			MicrosPerScan:     float64(elScan.Microseconds()) / float64(scans),
			Tables:            tables, Seconds: load.Seconds(),
		}
		out = append(out, r)
		fmt.Printf("amp %-28s write %.2fx  space %.2fx  tables/get %.2f  blocks/get %.2f  %.1f us/get  scan: %.1f blocks %.0f us  %d tables  load %.1fs\n",
			name, r.WriteAmp, r.SpaceAmp, r.TablesPerGet, r.BlockReadsPerGet, r.MicrosPerGet, r.BlockReadsPerScan, r.MicrosPerScan, tables, r.Seconds)
		check(db.Close())
	}
	return out
}

type commitResult struct {
	Mode          string  `json:"mode"`
	Writers       int     `json:"writers"`
	WritesPerSec  float64 `json:"writes_per_sec"`
	WritesPerSync float64 `json:"writes_per_fsync"`
}

func commitBench(dir string, quick bool) []commitResult {
	var out []commitResult
	dur := 3 * time.Second
	if quick {
		dur = time.Second
	}
	modes := []struct {
		name string
		f    func(*lsm.Options)
	}{
		{"fsync per write", func(o *lsm.Options) { o.DisableGroupCommit = true }},
		{"group commit", func(o *lsm.Options) {}},
		{"no fsync (SyncNever)", func(o *lsm.Options) { o.Sync = lsm.SyncNever }},
	}
	for _, m := range modes {
		for _, writers := range []int{1, 4, 16, 64} {
			o := diskOptions()
			o.Sync = lsm.SyncAlways
			m.f(&o)
			db := openOS(filepath.Join(dir, "commit"), o)
			var n atomic.Int64
			stop := time.Now().Add(dur)
			var wg sync.WaitGroup
			for w := 0; w < writers; w++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					rng := rand.New(rand.NewPCG(uint64(w), 3))
					for i := 0; time.Now().Before(stop); i++ {
						check(db.Set(key(w*10_000_000+i), value(rng)))
						n.Add(1)
					}
				}(w)
			}
			wg.Wait()
			s := db.Stats()
			r := commitResult{Mode: m.name, Writers: writers, WritesPerSec: float64(n.Load()) / dur.Seconds()}
			if s.WALSyncs > 0 {
				r.WritesPerSync = float64(n.Load()) / float64(s.WALSyncs)
			}
			out = append(out, r)
			fmt.Printf("commit %-22s %2d writers  %9.0f writes/s  %.1f writes per fsync\n", m.name, writers, r.WritesPerSec, r.WritesPerSync)
			check(db.Close())
		}
	}
	return out
}

func summary(r report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Evaluation results\n\nMachine: %s\n\n", r.Machine)
	b.WriteString("## Crash safety\n\n| Configuration | Failed trials | Trials losing acknowledged writes (keys) | Values never written | Torn batches | Database won't open |\n|---|---|---|---|---|---|\n")
	for _, s := range r.Crash {
		fmt.Fprintf(&b, "| %s | %d / %d | %d (%d) | %d | %d | %d |\n", s.Name, s.Failed, s.Trials, s.LostTrials, s.LostKeys, s.Corrupt, s.TornBatches, s.Unopenable)
	}
	b.WriteString("\n## Bit rot (one flipped bit in one table file)\n\n| Configuration | Harmless | Detected (error returned) | Silent wrong answer |\n|---|---|---|---|\n")
	for _, s := range r.BitRot {
		fmt.Fprintf(&b, "| %s | %d | %d | %d |\n", s.Name, s.Harmless, s.Detected, s.Silent)
	}
	b.WriteString("\n## Bloom filters\n\n| Filter | Tables | Block reads per missing-key lookup | us | Block reads per present-key lookup | us | False positive rate |\n|---|---|---|---|---|---|---|\n")
	for _, x := range r.Bloom {
		fmt.Fprintf(&b, "| %s | %d | %.2f | %.1f | %.2f | %.1f | %.4f |\n", x.Config, x.Tables, x.MissingBlockReads, x.MissingMicros, x.PresentBlockReads, x.PresentMicros, x.MeasuredFalsePositive)
	}
	b.WriteString("\n## Compaction\n\n| Configuration | Write amplification | Space amplification | Tables probed per get | Block reads per get | us per get | Block reads per 100-key scan | us per scan | Tables |\n|---|---|---|---|---|---|---|---|---|\n")
	for _, x := range r.Compaction {
		fmt.Fprintf(&b, "| %s | %.2f | %.2f | %.2f | %.2f | %.1f | %.1f | %.0f | %d |\n", x.Config, x.WriteAmp, x.SpaceAmp, x.TablesPerGet, x.BlockReadsPerGet, x.MicrosPerGet, x.BlockReadsPerScan, x.MicrosPerScan, x.Tables)
	}
	b.WriteString("\n## Group commit (log fsynced before each write returns)\n\n| Mode | Writers | Writes per second | Writes per fsync |\n|---|---|---|---|\n")
	for _, x := range r.GroupCommit {
		fmt.Fprintf(&b, "| %s | %d | %.0f | %.1f |\n", x.Mode, x.Writers, x.WritesPerSec, x.WritesPerSync)
	}
	return b.String()
}
