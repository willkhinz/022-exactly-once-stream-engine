package rt

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"streamengine/internal/ckpt"
	"streamengine/internal/wire"
)

type Env struct {
	From     int
	Kind     wire.Kind
	Data     wire.Data
	Wm       int64
	CkptID   uint64
	Bytes    []byte
	IngestNS uint64
}

type Ctx struct {
	Name string
	Work string

	EmitData func(wire.Data)
	EmitWm   func(int64)
	EmitRaw  func([]byte)

	Fatal func(format string, args ...any)

	Checkpoint func(c uint64)
}

type BarrierHook interface {
	BeforeCheckpoint(c uint64)
}

type Finisher interface {
	AfterEOS()
}

type Driver interface {
	Drive(ctx *Ctx)
}

type Operator interface {
	Restore(b []byte) error
	Snapshot() ([]byte, error)
	Handle(env Env)
	Booted(recovered uint64)
}

type OpConfig struct {
	Role             string          `json:"role"`
	Name             string          `json:"name"`
	Work             string          `json:"work"`
	Upstreams        int             `json:"upstreams"`
	DownstreamAddrs  []string        `json:"-"`
	Params           json.RawMessage `json:"params"`
}

var (
	faultPoint string
	faultCkpt  uint64
)

func init() {
	faultPoint = os.Getenv("STREAMD_FAULT_POINT")
	if v := os.Getenv("STREAMD_FAULT_CKPT"); v != "" {
		faultCkpt, _ = strconv.ParseUint(v, 10, 64)
	}
}

func fault(name string, c uint64) {
	if faultPoint != "" && faultPoint == name && faultCkpt == c {
		fmt.Printf("FAULT %s %d\n", name, c)
		os.Exit(99)
	}
}

type outChannel struct {
	w    *bufio.Writer
	conn net.Conn
	ch   chan wire.Frame
}

const (
	inboxCap  = 4096
	outBufCap = 8192
	stashCap  = 1 << 20
)

func newOutChannel(c net.Conn) *outChannel {
	oc := &outChannel{
		w:    bufio.NewWriterSize(c, 1<<16),
		conn: c,
		ch:   make(chan wire.Frame, outBufCap),
	}
	go oc.run()
	return oc
}

func writeFrame(w *bufio.Writer, f wire.Frame) error {
	switch f.Kind {
	case wire.KData:
		return wire.WriteData(w, f.Data)
	case wire.KWm:
		return wire.WriteWm(w, f.Wm)
	case wire.KBarrier:
		return wire.WriteBarrier(w, f.CkptID)
	case wire.KEos:
		return wire.WriteEos(w)
	case wire.KRaw:
		return wire.WriteRaw(w, f.Bytes)
	}
	return fmt.Errorf("bad frame kind %d", f.Kind)
}

func (oc *outChannel) run() {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case f := <-oc.ch:
			if err := writeFrame(oc.w, f); err != nil {
				return
			}
			drain:
			for i := 0; i < 512; i++ {
				select {
				case f2 := <-oc.ch:
					if err := writeFrame(oc.w, f2); err != nil {
						return
					}
				default:
					break drain
				}
			}
			if err := oc.w.Flush(); err != nil {
				return
			}
		case <-ticker.C:
			if err := oc.w.Flush(); err != nil {
				return
			}
		}
	}
}

type inChannel struct {
	idx     int
	r       *bufio.Reader
	blocked bool
	stash   []wire.Frame
}

type operator struct {
	cfg OpConfig
	op  Operator

	metaOps []string

	ln   net.Listener
	ins  []*inChannel
	outs []*outChannel

	inbox chan Env

	stateMu   sync.Mutex
	alignMu   sync.Mutex
	alignCond *sync.Cond

	alignActive bool
	alignC      uint64
	got         []bool
	eosSeen     []bool
	stash       [][]wire.Frame

	recovered uint64

	nIn  atomic.Uint64
	nOut atomic.Uint64
}

func RunOp(cfg OpConfig, op Operator) error {
	o := &operator{cfg: cfg, op: op}
	o.alignCond = sync.NewCond(&o.alignMu)
	meta, err := ckpt.LoadMeta(cfg.Work)
	if err != nil {
		return fmt.Errorf("load meta: %w", err)
	}
	o.metaOps = meta.Ops

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	o.ln = ln
	port := ln.Addr().(*net.TCPAddr).Port
	fmt.Printf("LISTEN %d\n", port)

	maxC, err := ckpt.MaxComplete(cfg.Work)
	if err != nil {
		return err
	}
	if maxC > 0 {
		b, sc, err := ckpt.RestoreSnapshot(cfg.Work, cfg.Name, maxC)
		if err != nil {
			return err
		}
		if b != nil {
			if err := op.Restore(b); err != nil {
				return fmt.Errorf("restore: %w", err)
			}
			o.recovered = sc
		}
	}
	ckpt.GCSnapshots(cfg.Work, cfg.Name, o.recovered)
	fmt.Printf("RECOVERED %s %d\n", cfg.Name, o.recovered)
	op.Booted(o.recovered)

	o.inbox = make(chan Env, inboxCap)
	for i := 0; i < cfg.Upstreams; i++ {
		o.ins = append(o.ins, &inChannel{idx: i})
		o.got = append(o.got, false)
		o.eosSeen = append(o.eosSeen, false)
		o.stash = append(o.stash, nil)
	}

	ctx := &Ctx{Name: cfg.Name, Work: cfg.Work, Fatal: ctxFatal}
	ctx.EmitData = func(d wire.Data) {
		o.nOut.Add(1)
		o.enqueue(wire.Frame{Kind: wire.KData, Data: d})
	}
	ctx.EmitWm = func(wm int64) {
		o.enqueue(wire.Frame{Kind: wire.KWm, Wm: wm})
	}
	ctx.EmitRaw = func(b []byte) {
		o.nOut.Add(1)
		o.enqueue(wire.Frame{Kind: wire.KRaw, Bytes: b})
	}
	ctx.Checkpoint = func(c uint64) {
		o.sourceCheckpoint(c)
	}

	go o.statLoop()

	for connsDown := 0; connsDown < cfg.Upstreams; {
		c, err := ln.Accept()
		if err != nil {
			return err
		}
		in := &inChannel{idx: connsDown, r: bufio.NewReaderSize(c, 1<<16)}
		o.ins[connsDown].r = in.r
		o.ins[connsDown].idx = connsDown
		go o.pump(o.ins[connsDown])
		connsDown++
	}

	var outConns []net.Conn
	for _, addr := range cfg.DownstreamAddrs {
		conn, err := dialRetry(addr, 60*time.Second)
		if err != nil {
			return err
		}
		outConns = append(outConns, conn)
	}
	for _, conn := range outConns {
		o.outs = append(o.outs, newOutChannel(conn))
	}

	if cfg.Upstreams == 0 {
		if d, ok := op.(Driver); ok {
			d.Drive(ctx)
			o.finish()
			return nil
		}
	}

	o.mainLoop()
	return nil
}

func dialRetry(addr string, timeout time.Duration) (net.Conn, error) {
	deadline := time.Now().Add(timeout)
	for {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			return c, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("dial %s: %w", addr, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func Fatal(format string, args ...any) {
	log.Printf("FATAL "+format, args...)
	os.Exit(3)
}

// Fatalf is the variadic form of Fatal for use by operators.
func Fatalf(format string, args ...any) { Fatal(format, args...) }

func (o *operator) Fatalf(format string, args ...any) {
	Fatal(format, args...)
}

// CtxFatal is attached to Ctx so operators can abort the process.
func ctxFatal(format string, args ...any) { Fatal(format, args...) }

func (o *operator) statLoop() {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for range t.C {
		fmt.Printf("STATS {\"op\":%q,\"in\":%d,\"out\":%d,\"ts_ns\":%d}\n",
			o.cfg.Name, o.nIn.Load(), o.nOut.Load(), time.Now().UnixNano())
	}
}

func (o *operator) enqueue(f wire.Frame) {
	for _, oc := range o.outs {
		oc.ch <- f
	}
}

func (o *operator) enqueueSync(f wire.Frame) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		o.enqueue(f)
	}()
	<-done
}

func (o *operator) pump(in *inChannel) {
	for {
		o.alignMu.Lock()
		for in.blocked {
			o.alignCond.Wait()
		}
		o.alignMu.Unlock()

		f, err := wire.ReadFrame(in.r)
		if err != nil {
			return
		}
		if f.Kind == wire.KBarrier {
			o.onBarrier(in, f)
			continue
		}
		o.nIn.Add(1)
		env := Env{From: in.idx, Kind: f.Kind, Data: f.Data, Wm: f.Wm, Bytes: f.Bytes, IngestNS: f.IngestNS}
		o.inbox <- env
	}
}

func (o *operator) onBarrier(in *inChannel, f wire.Frame) {
	c := f.CkptID
	o.alignMu.Lock()
	if !o.alignActive {
		o.alignActive = true
		o.alignC = c
	}
	if c < o.alignC {
		v := o.alignC
		o.alignMu.Unlock()
		o.Fatalf("barrier regression: got %d while aligning %d", c, v)
		return
	}
	if len(in.stash)+1 > stashCap {
		v := len(in.stash)
		o.alignMu.Unlock()
		o.Fatalf("stash overflow: %d", v)
		return
	}
	in.stash = append(in.stash, f)
	in.blocked = true
	first := false
	if c == o.alignC {
		o.got[in.idx] = true
		first = true
	}
	all := true
	for _, g := range o.got {
		if !g {
			all = false
			break
		}
	}
	multi := len(o.ins) > 1
	o.alignMu.Unlock()

	if multi && first && !all {
		fault("join_mid_align", c)
	}
	if all && c == o.alignC {
		o.completeAlignment(c)
	}
}

func (o *operator) sourceCheckpoint(c uint64) {
	o.stateMu.Lock()
	fault("src_pre_snap", c)
	state, err := o.op.Snapshot()
	if err != nil {
		o.Fatalf("source snapshot: %v", err)
	}
	if err := ckpt.SaveSnapshot(o.cfg.Work, o.cfg.Name, c, state); err != nil {
		o.Fatalf("save snapshot: %v", err)
	}
	if err := ckpt.WriteAck(o.cfg.Work, c, o.cfg.Name); err != nil {
		o.Fatalf("write ack: %v", err)
	}
	fault("src_post_ack", c)
	o.enqueueSync(wire.Frame{Kind: wire.KBarrier, CkptID: c})
	o.stateMu.Unlock()
	_, _ = ckpt.MarkComplete(o.cfg.Work, c, o.metaOps)
}

func (o *operator) completeAlignment(c uint64) {
	o.stateMu.Lock()
	if bh, ok := o.op.(BarrierHook); ok {
		bh.BeforeCheckpoint(c)
	}
	fault("op_pre_snap", c)
	state, err := o.op.Snapshot()
	if err != nil {
		o.Fatalf("snapshot: %v", err)
	}
	if err := ckpt.SaveSnapshot(o.cfg.Work, o.cfg.Name, c, state); err != nil {
		o.Fatalf("save snapshot: %v", err)
	}
	if err := ckpt.WriteAck(o.cfg.Work, c, o.cfg.Name); err != nil {
		o.Fatalf("write ack: %v", err)
	}
	if o.cfg.Role == "sink" {
		fault("sink_post_ack", c)
	}
	fault("op_post_ack", c)
	o.enqueueSync(wire.Frame{Kind: wire.KBarrier, CkptID: c})
	o.stateMu.Unlock()

	_, _ = ckpt.MarkComplete(o.cfg.Work, c, o.metaOps)

	o.replayStashes()
}

func (o *operator) replayStashes() {
	for {
		o.alignMu.Lock()
		stashes := make([][]wire.Frame, len(o.ins))
		any := false
		for i, in := range o.ins {
			if len(in.stash) > 0 {
				stashes[i] = in.stash
				in.stash = nil
				any = true
			}
		}
		o.alignActive = false
		o.alignC = 0
		for i := range o.got {
			o.got[i] = false
		}
		for _, in := range o.ins {
			in.blocked = false
		}
		o.alignCond.Broadcast()
		o.alignMu.Unlock()

		if !any {
			return
		}
		for i := range o.ins {
			for _, f := range stashes[i] {
				if f.Kind == wire.KBarrier {
					o.onBarrier(o.ins[i], f)
				} else {
					o.nIn.Add(1)
					o.inbox <- Env{From: i, Kind: f.Kind, Data: f.Data, Wm: f.Wm, Bytes: f.Bytes, IngestNS: f.IngestNS}
				}
			}
		}
	}
}

func ParseParams(raw json.RawMessage, v any) error {
	if len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, v)
}

func (o *operator) mainLoop() {
	eosCount := 0
	for env := range o.inbox {
		switch env.Kind {
		case wire.KEos:
			o.eosSeen[env.From] = true
			eosCount++
			if eosCount == len(o.ins) {
				o.finish()
				return
			}
		default:
			o.stateMu.Lock()
			o.op.Handle(env)
			o.stateMu.Unlock()
		}
	}
}

func (o *operator) finish() {
	if f, ok := o.op.(Finisher); ok {
		f.AfterEOS()
	}
	o.enqueueSync(wire.Frame{Kind: wire.KEos})
	for _, oc := range o.outs {
		oc.conn.Close()
	}
	fmt.Printf("OPDONE %s\n", o.cfg.Name)
}
