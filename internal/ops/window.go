package ops

import (
	"encoding/json"
	"os"
	"path/filepath"

	"streamengine/internal/rt"
	"streamengine/internal/wire"
)

type WindowParams struct {
	Kind     string `json:"kind"`
	SizeMs   int64  `json:"size_ms"`
	SlideMs  int64  `json:"slide_ms"`
	GapMs    int64  `json:"gap_ms"`
	Lateness string `json:"lateness"`
}

type WinAgg struct {
	Start    int64  `json:"ws"`
	N        int64  `json:"n"`
	Sum      int64  `json:"s"`
	H        uint64 `json:"h"`
	MinIngest uint64 `json:"mi"`
}

type Sess struct {
	Start     int64  `json:"ss"`
	Last      int64  `json:"sl"`
	N         int64  `json:"n"`
	Sum       int64  `json:"s"`
	H         uint64 `json:"h"`
	MinIngest uint64 `json:"mi"`
}

type WindowState struct {
	Wm        int64                `json:"wm"`
	Wins      map[string][]WinAgg  `json:"wins,omitempty"`
	Sessions  map[string][]Sess    `json:"sess,omitempty"`
	LateDrop  uint64               `json:"late_drop"`
	LateSide  uint64               `json:"late_side"`
}

type WindowOp struct {
	params WindowParams
	st     WindowState
	ctx    *rt.Ctx
	lateF  *os.File
	name   string
	work   string
}

func NewWindow() *WindowOp {
	return &WindowOp{st: WindowState{Wm: minInt64, Wins: map[string][]WinAgg{}, Sessions: map[string][]Sess{}}}
}

const minInt64 = -1 << 63

func (w *WindowOp) Configure(raw json.RawMessage) error {
	if err := rt.ParseParams(raw, &w.params); err != nil {
		return err
	}
	if w.params.Lateness == "" {
		w.params.Lateness = "drop"
	}
	return nil
}

func (w *WindowOp) SetIdentity(name, work string) {
	w.name = name
	w.work = work
}

func (w *WindowOp) openLate() {
	if w.params.Lateness != "side_output" || w.lateF != nil {
		return
	}
	p := filepath.Join(w.work, "sink")
	os.MkdirAll(p, 0o755)
	f, err := os.OpenFile(filepath.Join(p, "late.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		w.ctx.Fatal("late file: %v", err)
		return
	}
	w.lateF = f
}

func (w *WindowOp) Restore(b []byte) error {
	w.st = WindowState{Wm: minInt64, Wins: map[string][]WinAgg{}, Sessions: map[string][]Sess{}}
	return json.Unmarshal(b, &w.st)
}

func (w *WindowOp) Snapshot() ([]byte, error) { return json.Marshal(w.st) }

func (w *WindowOp) Booted(recovered uint64) {}

func (w *WindowOp) Handle(env rt.Env) {
	switch env.Kind {
	case wire.KWm:
		if env.Wm > w.st.Wm {
			w.st.Wm = env.Wm
			w.fireDue()
		}
	case wire.KData:
		d := env.Data
		if d.Ts < w.st.Wm {
			if w.params.Lateness == "side_output" {
				w.openLate()
				rec := map[string]any{"t": "late", "k": d.Key, "ts": d.Ts, "id": d.ID, "wm": w.st.Wm}
				b, _ := json.Marshal(rec)
				w.lateF.Write(append(b, '\n'))
			} else {
				w.st.LateDrop++
			}
			return
		}
		w.insert(d.Key, d.Ts, d.Val, d.ID, d.IngestNS)
	}
}

func (w *WindowOp) insert(key string, ts int64, val int64, id uint64, ingest uint64) {
	switch w.params.Kind {
	case "session":
		ss := append(w.st.Sessions[key], Sess{Start: ts, Last: ts, N: 1, Sum: val, H: mixID(id), MinIngest: ingest})
		w.st.Sessions[key] = mergeSessions(ss, w.params.GapMs)
	default:
		size := w.params.SizeMs
		slide := w.params.SlideMs
		if slide <= 0 {
			slide = size
		}
		lastK := floorDiv(ts, slide)
		firstK := floorDiv(ts-size, slide) + 1
		for k := firstK; k <= lastK; k++ {
			start := k * slide
			if start+size <= ts || start > ts {
				continue
			}
			w.addToBucket(key, WinAgg{Start: start, N: 1, Sum: val, H: mixID(id), MinIngest: ingest})
		}
	}
}

func (w *WindowOp) addToBucket(key string, a WinAgg) {
	list := w.st.Wins[key]
	for i := range list {
		if list[i].Start == a.Start {
			list[i].N += a.N
			list[i].Sum += a.Sum
			list[i].H += a.H
			if a.MinIngest < list[i].MinIngest {
				list[i].MinIngest = a.MinIngest
			}
			return
		}
	}
	w.st.Wins[key] = append(list, a)
}

func mergeSessions(in []Sess, gap int64) []Sess {
	sortSessByStart(in)
	out := make([]Sess, 0, len(in))
	for i := range in {
		s := in[i]
		if n := len(out); n > 0 && s.Start <= out[n-1].Last+gap {
			if s.Last > out[n-1].Last {
				out[n-1].Last = s.Last
			}
			out[n-1].N += s.N
			out[n-1].Sum += s.Sum
			out[n-1].H += s.H
			if s.MinIngest < out[n-1].MinIngest {
				out[n-1].MinIngest = s.MinIngest
			}
		} else {
			out = append(out, s)
		}
	}
	return out
}

func sortSessByStart(s []Sess) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j].Start < s[j-1].Start; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func (w *WindowOp) fireDue() {
	wm := w.st.Wm
	for key, list := range w.st.Wins {
		keep := list[:0]
		for _, a := range list {
			if a.Start+w.params.SizeMs <= wm {
				w.emitWindow(key, a)
			} else {
				keep = append(keep, a)
			}
		}
		if len(keep) == 0 {
			delete(w.st.Wins, key)
		} else {
			w.st.Wins[key] = keep
		}
	}
	for key, list := range w.st.Sessions {
		keep := list[:0]
		for _, s := range list {
			if s.Last+w.params.GapMs <= wm {
				w.emitSession(key, s)
			} else {
				keep = append(keep, s)
			}
		}
		if len(keep) == 0 {
			delete(w.st.Sessions, key)
		} else {
			w.st.Sessions[key] = keep
		}
	}
}

type winRecord struct {
	T   string `json:"t"`
	K   string `json:"k"`
	WS  int64  `json:"ws"`
	WE  int64  `json:"we"`
	N   int64  `json:"n"`
	S   int64  `json:"s"`
	H   uint64 `json:"h"`
	Ingest uint64 `json:"ing"`
}

func (w *WindowOp) emitWindow(key string, a WinAgg) {
	rec := winRecord{T: "w", K: key, WS: a.Start, WE: a.Start + w.params.SizeMs, N: a.N, S: a.Sum, H: a.H, Ingest: a.MinIngest}
	b, _ := json.Marshal(rec)
	w.ctx.EmitRaw(b)
}

func (w *WindowOp) emitSession(key string, s Sess) {
	rec := winRecord{T: "w", K: key, WS: s.Start, WE: s.Last + w.params.GapMs, N: s.N, S: s.Sum, H: s.H, Ingest: s.MinIngest}
	b, _ := json.Marshal(rec)
	w.ctx.EmitRaw(b)
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

func mixID(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}
