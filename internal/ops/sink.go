package ops

import (
	"bufio"
	"encoding/json"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"

	"streamengine/internal/ckpt"
	"streamengine/internal/rt"
	"streamengine/internal/wire"
)

type SinkState struct {
	Epoch uint64 `json:"epoch"`
}

type Sink struct {
	st       SinkState
	work     string
	name     string

	f        *os.File
	bw       *bufio.Writer
	curPath  string

	lastBarrier uint64

	latMu      sync.Mutex
	latSamples map[uint64][]uint64
	latAll     []uint64

	doneCommit chan struct{}
	finishOnce sync.Once
}

func NewSink() *Sink {
	return &Sink{latSamples: map[uint64][]uint64{}}
}

func (s *Sink) Configure(json.RawMessage) error { return nil }

func (s *Sink) SetIdentity(name, work string) {
	s.name = name
	s.work = work
}

func (s *Sink) Restore(b []byte) error {
	s.st = SinkState{}
	if len(b) > 0 {
		json.Unmarshal(b, &s.st)
	}
	return nil
}

func (s *Sink) Snapshot() ([]byte, error) { return json.Marshal(s.st) }

func (s *Sink) Booted(recovered uint64) {
	upto := ckpt.ReadCommittedUpto(s.work)
	for k := upto + 1; k <= recovered; k++ {
		s.commitEpoch(k)
	}
	ckpt.GCStagedAbove(s.work, recovered)
	s.st.Epoch = recovered + 1
	s.openStaged(s.st.Epoch)
	s.doneCommit = make(chan struct{})
	go s.commitLoop()
}

func (s *Sink) openStaged(epoch uint64) {
	p := ckpt.StagedPath(s.work, epoch)
	f, err := os.OpenFile(p, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		rt.Fatalf("sink open staged: %v", err)
		return
	}
	s.f = f
	s.bw = bufio.NewWriterSize(f, 1<<16)
	s.curPath = p
}

func (s *Sink) Handle(env rt.Env) {
	switch env.Kind {
	case wire.KRaw:
		s.bw.Write(env.Bytes)
		s.bw.WriteByte('\n')
		s.latMu.Lock()
		s.latSamples[s.st.Epoch] = append(s.latSamples[s.st.Epoch], env.IngestNS)
		s.latMu.Unlock()
	}
}

func (s *Sink) BeforeCheckpoint(c uint64) {
	if c != s.st.Epoch {
		rt.Fatal("sink epoch mismatch: barrier %d but staging %d", c, s.st.Epoch)
		return
	}
	if err := s.bw.Flush(); err != nil {
		rt.Fatal("sink flush: %v", err)
	}
	if err := s.f.Sync(); err != nil {
		rt.Fatal("sink sync: %v", err)
	}
	s.f.Close()
	s.f = nil
	s.lastBarrier = c
}

func (s *Sink) AfterEOS() {
	if s.f != nil {
		s.bw.Flush()
		s.f.Sync()
		s.f.Close()
		s.f = nil
	}
	<-s.doneCommit

	upto := ckpt.ReadCommittedUpto(s.work)
	stats := s.buildStats(upto)
	b, _ := json.Marshal(stats)
	ckpt.AtomicWrite(ckpt.DonePath(s.work), b)
}

type sinkStats struct {
	CommittedUpto uint64 `json:"committed_upto"`
	Records       int    `json:"records"`
	P50NS         int64  `json:"p50_ns"`
	P99NS         int64  `json:"p99_ns"`
	MaxNS         int64  `json:"max_ns"`
}

func (s *Sink) buildStats(upto uint64) sinkStats {
	sort.Slice(s.latAll, func(i, j int) bool { return s.latAll[i] < s.latAll[j] })
	n := len(s.latAll)
	st := sinkStats{CommittedUpto: upto, Records: n}
	if n > 0 {
		st.P50NS = int64(s.latAll[n*50/100])
		st.P99NS = int64(s.latAll[(n*99)/100])
		st.MaxNS = int64(s.latAll[n-1])
	}
	return st
}

func (s *Sink) commitLoop() {
	for {
		mc, err := ckpt.MaxComplete(s.work)
		if err == nil {
			upto := ckpt.ReadCommittedUpto(s.work)
			for upto < mc {
				k := upto + 1
				s.commitEpoch(k)
				upto = k
			}
			if s.lastBarrier != 0 && upto >= s.lastBarrier {
				s.finishOnce.Do(func() { close(s.doneCommit) })
				return
			}
		}
		time.Sleep(3 * time.Millisecond)
	}
}

func (s *Sink) commitEpoch(k uint64) {
	staged := ckpt.StagedPath(s.work, k)
	committed := ckpt.CommittedPath(s.work, k)
	switch {
	case fileExists(staged):
		if err := os.Rename(staged, committed); err != nil && !fileExists(committed) {
			rt.Fatal("sink commit rename: %v", err)
			return
		}
		syncCommittedDir(s.work)
	case fileExists(committed):
	default:
		rt.Fatal("sink invariant violation: neither staged nor committed output for checkpoint %d", k)
		return
	}
	ckpt.AtomicWrite(ckpt.CommittedUptoPath(s.work), []byte(strconv.FormatUint(k, 10)))

	s.latMu.Lock()
	for e, samples := range s.latSamples {
		if e <= k {
			now := uint64(time.Now().UnixNano())
			for _, ing := range samples {
				s.latAll = append(s.latAll, now-ing)
			}
			delete(s.latSamples, e)
		}
	}
	s.latMu.Unlock()

	ckpt.GCCkptDirs(s.work, belowGC(k))
}

func belowGC(k uint64) uint64 {
	if k <= 2 {
		return 0
	}
	return k - 2
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

func syncCommittedDir(work string) {
	d, err := os.Open(ckpt.CommittedDir(work))
	if err == nil {
		d.Sync()
		d.Close()
	}
}
