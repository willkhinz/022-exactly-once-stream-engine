package wire

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

type Kind byte

const (
	KData    Kind = 1
	KWm      Kind = 2
	KBarrier Kind = 3
	KEos     Kind = 4
	KRaw     Kind = 5
)

const MaxFrame = 1 << 24

type Frame struct {
	Kind Kind
	Data
	Wm     int64
	CkptID uint64
	Bytes  []byte
}

type Data struct {
	Key      string
	Ts       int64
	ID       uint64
	Val      int64
	IngestNS uint64
}

var ErrEOF = io.EOF

func ReadFrame(r *bufio.Reader) (Frame, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Frame{}, err
	}
	n := binary.LittleEndian.Uint32(hdr[0:4])
	k := Kind(hdr[4])
	if n > MaxFrame {
		return Frame{}, fmt.Errorf("frame too large: %d", n)
	}
	f := Frame{Kind: k}
	switch k {
	case KData:
		var kl uint16
		var b [8 * 4]byte
		if _, err := io.ReadFull(r, b[:2]); err != nil {
			return f, err
		}
		kl = binary.LittleEndian.Uint16(b[0:2])
		key := make([]byte, kl)
		if _, err := io.ReadFull(r, key); err != nil {
			return f, err
		}
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return f, err
		}
		f.Key = string(key)
		f.Ts = int64(binary.LittleEndian.Uint64(b[0:8]))
		f.ID = binary.LittleEndian.Uint64(b[8:16])
		f.Val = int64(binary.LittleEndian.Uint64(b[16:24]))
		f.IngestNS = binary.LittleEndian.Uint64(b[24:32])
	case KWm:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return f, err
		}
		f.Wm = int64(binary.LittleEndian.Uint64(b[:]))
	case KBarrier:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return f, err
		}
		f.CkptID = binary.LittleEndian.Uint64(b[:])
	case KRaw:
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return f, err
		}
		f.Bytes = payload
	case KEos:
	default:
		return f, errors.New("unknown frame kind")
	}
	return f, nil
}

func writeAll(w *bufio.Writer, kind Kind, payload []byte) error {
	var hdr [5]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	hdr[4] = byte(kind)
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.Write(payload); err != nil {
		return err
	}
	return nil
}

func WriteData(w *bufio.Writer, d Data) error {
	payload := make([]byte, 2+len(d.Key)+32)
	binary.LittleEndian.PutUint16(payload[0:2], uint16(len(d.Key)))
	copy(payload[2:], d.Key)
	o := 2 + len(d.Key)
	binary.LittleEndian.PutUint64(payload[o:], uint64(d.Ts))
	binary.LittleEndian.PutUint64(payload[o+8:], d.ID)
	binary.LittleEndian.PutUint64(payload[o+16:], uint64(d.Val))
	binary.LittleEndian.PutUint64(payload[o+24:], d.IngestNS)
	return writeAll(w, KData, payload)
}

func WriteWm(w *bufio.Writer, wm int64) error {
	var p [8]byte
	binary.LittleEndian.PutUint64(p[:], uint64(wm))
	return writeAll(w, KWm, p[:])
}

func WriteBarrier(w *bufio.Writer, c uint64) error {
	var p [8]byte
	binary.LittleEndian.PutUint64(p[:], c)
	return writeAll(w, KBarrier, p[:])
}

func WriteEos(w *bufio.Writer) error {
	return writeAll(w, KEos, nil)
}

func WriteRaw(w *bufio.Writer, payload []byte) error {
	return writeAll(w, KRaw, payload)
}
