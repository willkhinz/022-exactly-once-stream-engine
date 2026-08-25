package ops

import (
	"bufio"
	"encoding/json"
	"os"
	"strings"
	"time"

	"streamengine/internal/rt"
	"streamengine/internal/wire"
)

func nowNS() int64 { return time.Now().UnixNano() }

type Event struct {
	ID  uint64 `json:"id"`
	TS  int64  `json:"ts"`
	Key string `json:"key"`
	Val int64  `json:"val"`
}

type SourceParams struct {
	Path            string `json:"path"`
	OODMs           int64  `json:"ood_ms"`
	CkptEveryEvents int    `json:"ckpt_every_events"`
}

type SourceState struct {
	Offset   int64  `json:"offset"`
	NextCkpt uint64 `json:"next_ckpt"`
	MaxTs    int64  `json:"max_ts"`
	SeenAny  bool   `json:"seen_any"`
}

type Source struct {
	params SourceParams
	state  SourceState
	ctx    *rt.Ctx
}

func NewSource() *Source { return &Source{} }

func (s *Source) Configure(p SourceParams) error {
	s.params = p
	if s.params.CkptEveryEvents <= 0 {
		s.params.CkptEveryEvents = 500
	}
	return nil
}

func (s *Source) Restore(b []byte) error { return json.Unmarshal(b, &s.state) }

func (s *Source) Snapshot() ([]byte, error) { return json.Marshal(s.state) }

func (s *Source) Booted(recovered uint64) {}

func (s *Source) Drive(ctx *rt.Ctx) {
	s.ctx = ctx
	f, err := os.Open(s.params.Path)
	if err != nil {
		ctx.Fatal("source open: %v", err)
		return
	}
	defer f.Close()
	if s.state.Offset > 0 {
		if _, err := f.Seek(s.state.Offset, 0); err != nil {
			ctx.Fatal("source seek: %v", err)
			return
		}
	}
	r := bufio.NewReaderSize(f, 1<<16)
	sinceCkpt := 0
	for {
		line, rerr := r.ReadString('\n')
		if line == "" && rerr != nil {
			break
		}
		line = strings.TrimRight(line, "\r\n")
		var ev Event
		if jerr := json.Unmarshal([]byte(line), &ev); jerr != nil {
			ctx.Fatal("source parse: %v", jerr)
			return
		}

		if s.state.SeenAny {
			wm := s.state.MaxTs - s.params.OODMs
			ctx.EmitWm(wm)
		}
		d := wire.Data{Key: ev.Key, Ts: ev.TS, ID: ev.ID, Val: ev.Val, IngestNS: uint64(nowNS())}
		ctx.EmitData(d)

		if ev.TS > s.state.MaxTs || !s.state.SeenAny {
			s.state.MaxTs = ev.TS
			s.state.SeenAny = true
		}
		s.state.Offset += int64(len(line)) + 1
		sinceCkpt++
		if sinceCkpt >= s.params.CkptEveryEvents {
			ctx.Checkpoint(s.state.NextCkpt + 1)
			s.state.NextCkpt++
			sinceCkpt = 0
		}
		if rerr != nil {
			break
		}
	}
	if s.state.SeenAny {
		ctx.EmitWm(s.state.MaxTs + s.params.OODMs)
	}
	ctx.Checkpoint(s.state.NextCkpt + 1)
	s.state.NextCkpt++
}

func trimNL(b []byte) []byte {
	for len(b) > 0 && (b[len(b)-1] == '\n' || b[len(b)-1] == '\r') {
		b = b[:len(b)-1]
	}
	return b
}

var _ = trimNL
