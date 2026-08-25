package ops

import (
	"encoding/json"

	"streamengine/internal/rt"
	"streamengine/internal/wire"
)

type JoinParams struct {
	BoundMs  int64  `json:"bound_ms"`
	Lateness string `json:"lateness"`
}

type Ent struct {
	Ts int64  `json:"ts"`
	ID uint64 `json:"id"`
}

type JoinState struct {
	Wm       int64             `json:"wm"`
	A        map[string][]Ent  `json:"a"`
	B        map[string][]Ent  `json:"b"`
	LateDrop uint64            `json:"late_drop"`
}

type JoinOp struct {
	params JoinParams
	st     JoinState
	ctx    *rt.Ctx
}

func NewJoin() *JoinOp {
	return &JoinOp{st: JoinState{Wm: minInt64, A: map[string][]Ent{}, B: map[string][]Ent{}}}
}

func (j *JoinOp) Configure(raw json.RawMessage) error {
	if err := rt.ParseParams(raw, &j.params); err != nil {
		return err
	}
	if j.params.Lateness == "" {
		j.params.Lateness = "drop"
	}
	return nil
}

func (j *JoinOp) Restore(b []byte) error {
	j.st = JoinState{Wm: minInt64, A: map[string][]Ent{}, B: map[string][]Ent{}}
	return json.Unmarshal(b, &j.st)
}

func (j *JoinOp) Snapshot() ([]byte, error) { return json.Marshal(j.st) }
func (j *JoinOp) Booted(recovered uint64)   {}

type joinRecord struct {
	T   string `json:"t"`
	K   string `json:"k"`
	A   uint64 `json:"a"`
	B   uint64 `json:"b"`
	TA  int64  `json:"ta"`
	TB  int64  `json:"tb"`
	Ingest uint64 `json:"ing"`
}

func (j *JoinOp) Handle(env rt.Env) {
	switch env.Kind {
	case wire.KWm:
		if env.Wm > j.st.Wm {
			j.st.Wm = env.Wm
			j.prune()
		}
	case wire.KData:
		d := env.Data
		if d.Ts < j.st.Wm {
			j.st.LateDrop++
			return
		}
		side := env.From
		e := Ent{Ts: d.Ts, ID: d.ID}
		var opp []Ent
		if side == 0 {
			opp = j.st.B[d.Key]
		} else {
			opp = j.st.A[d.Key]
		}
		for _, o := range opp {
			diff := d.Ts - o.Ts
			if diff < -j.params.BoundMs || diff > j.params.BoundMs {
				continue
			}
			rec := joinRecord{T: "j", K: d.Key, A: e.ID, B: o.ID, TA: 0, TB: 0, Ingest: d.IngestNS}
			if side == 0 {
				rec.A = e.ID
				rec.B = o.ID
			} else {
				rec.A = o.ID
				rec.B = e.ID
			}
			b, _ := json.Marshal(rec)
			j.ctx.EmitRaw(b)
		}
		if side == 0 {
			j.st.A[d.Key] = append(j.st.A[d.Key], e)
		} else {
			j.st.B[d.Key] = append(j.st.B[d.Key], e)
		}
	}
}

func (j *JoinOp) prune() {
	cutoff := j.st.Wm - j.params.BoundMs
	pruneSide := func(m map[string][]Ent) {
		for k, list := range m {
			keep := list[:0]
			for _, e := range list {
				if e.Ts >= cutoff {
					keep = append(keep, e)
				}
			}
			if len(keep) == 0 {
				delete(m, k)
			} else {
				m[k] = keep
			}
		}
	}
	pruneSide(j.st.A)
	pruneSide(j.st.B)
}
