package ops

import (
	"encoding/json"

	"streamengine/internal/rt"
	"streamengine/internal/wire"
)

type MapOp struct {
	ctx *rt.Ctx
}

func NewMap() *MapOp { return &MapOp{} }

func (m *MapOp) Restore(b []byte) error          { return nil }
func (m *MapOp) Snapshot() ([]byte, error)       { return []byte("{}"), nil }
func (m *MapOp) Booted(recovered uint64)         {}
func (m *MapOp) Configure(json.RawMessage) error { return nil }

func (m *MapOp) Handle(env rt.Env) {
	switch env.Kind {
	case wire.KData:
		m.ctx.EmitData(env.Data)
	case wire.KRaw:
		m.ctx.EmitRaw(env.Bytes)
	}
}
