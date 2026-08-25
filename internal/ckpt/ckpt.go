package ckpt

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

type Meta struct {
	Ops []string `json:"ops"`
}

func Dirs(work string) (state, ckpts, sink string) {
	return filepath.Join(work, "state"), filepath.Join(work, "ckpt"), filepath.Join(work, "sink")
}

func stateDir(work string) string     { s, _, _ := Dirs(work); return s }
func ckptsDir(work string) string     { _, c, _ := Dirs(work); return c }
func sinkDir(work string) string      { _, _, s := Dirs(work); return s }

func StateDir(work, op string) string { return filepath.Join(stateDir(work), op) }
func CkptDir(work string, c uint64) string {
	return filepath.Join(ckptsDir(work), strconv.FormatUint(c, 10))
}
func SnapPath(work, op string, c uint64) string {
	return filepath.Join(StateDir(work, op), "snap-"+strconv.FormatUint(c, 10)+".json")
}
func AckPath(work string, c uint64, op string) string {
	return filepath.Join(CkptDir(work, c), "ack-"+op)
}
func CompletePath(work string, c uint64) string {
	return filepath.Join(CkptDir(work, c), "COMPLETE")
}
func StagedPath(work string, c uint64) string {
	return filepath.Join(sinkDir(work), "staged-"+strconv.FormatUint(c, 10)+".jsonl")
}
func CommittedDir(work string) string { return filepath.Join(sinkDir(work), "committed") }
func CommittedPath(work string, c uint64) string {
	return filepath.Join(CommittedDir(work), "out-"+strconv.FormatUint(c, 10)+".jsonl")
}
func CommittedUptoPath(work string) string {
	return filepath.Join(stateDir(work), "committed_upto")
}
func DonePath(work string) string { return filepath.Join(stateDir(work), "done") }
func MetaPath(work string) string { return filepath.Join(work, "meta.json") }

var dirSyncMu sync.Mutex

func syncDir(dir string) error {
	dirSyncMu.Lock()
	defer dirSyncMu.Unlock()
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func EnsureTree(work string, ops []string) error {
	for _, d := range []string{work, stateDir(work), ckptsDir(work), sinkDir(work), CommittedDir(work)} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return err
		}
	}
	for _, op := range ops {
		if err := os.MkdirAll(StateDir(work, op), 0o755); err != nil {
			return err
		}
	}
	b, _ := json.Marshal(Meta{Ops: ops})
	return AtomicWrite(MetaPath(work), b)
}

func LoadMeta(work string) (Meta, error) {
	b, err := os.ReadFile(MetaPath(work))
	if err != nil {
		return Meta{}, err
	}
	var m Meta
	err = json.Unmarshal(b, &m)
	return m, err
}

var tmpCounter atomicUint64

type atomicUint64 struct{ mu sync.Mutex; v uint64 }

func (a *atomicUint64) next() uint64 { a.mu.Lock(); defer a.mu.Unlock(); a.v++; return a.v }

func AtomicWrite(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp := filepath.Join(dir, fmt.Sprintf(".tmp-%d-%d", os.Getpid(), tmpCounter.next()))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return syncDir(dir)
}

func TryCreateExclusive(path string, data []byte) (bool, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		if os.IsExist(err) {
			return false, nil
		}
		return false, err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return false, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return false, err
	}
	if err := f.Close(); err != nil {
		return false, err
	}
	if err := syncDir(filepath.Dir(path)); err != nil {
		return false, err
	}
	return true, nil
}

func Exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func WriteAck(work string, c uint64, op string) error {
	if err := os.MkdirAll(CkptDir(work, c), 0o755); err != nil {
		return err
	}
	ok, err := TryCreateExclusive(AckPath(work, c, op), []byte("ok"))
	if err != nil {
		return err
	}
	_ = ok
	return nil
}

func AcksPresent(work string, c uint64, ops []string) bool {
	for _, op := range ops {
		if !Exists(AckPath(work, c, op)) {
			return false
		}
	}
	return true
}

// MarkComplete atomically creates the COMPLETE marker if all acks exist.
// Returns true if this call (or a prior one) made it complete.
func MarkComplete(work string, c uint64, ops []string) (bool, error) {
	if Exists(CompletePath(work, c)) {
		return true, nil
	}
	if !AcksPresent(work, c, ops) {
		return false, nil
	}
	return TryCreateExclusive(CompletePath(work, c), []byte("ok"))
}

func MaxComplete(work string) (uint64, error) {
	entries, err := os.ReadDir(ckptsDir(work))
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	var max uint64
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		c, err := strconv.ParseUint(e.Name(), 10, 64)
		if err != nil {
			continue
		}
		if Exists(filepath.Join(ckptsDir(work), e.Name(), "COMPLETE")) && c > max {
			max = c
		}
	}
	return max, nil
}

func SaveSnapshot(work, op string, c uint64, state []byte) error {
	if err := os.MkdirAll(StateDir(work, op), 0o755); err != nil {
		return err
	}
	return AtomicWrite(SnapPath(work, op, c), state)
}

// RestoreSnapshot returns the newest snapshot <= maxC, or nil if none.
func RestoreSnapshot(work, op string, maxC uint64) ([]byte, uint64, error) {
	entries, err := os.ReadDir(StateDir(work, op))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, nil
		}
		return nil, 0, err
	}
	var best uint64 = 0
	found := false
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, "snap-") || !strings.HasSuffix(name, ".json") {
			continue
		}
		mid := strings.TrimSuffix(strings.TrimPrefix(name, "snap-"), ".json")
		c, err := strconv.ParseUint(mid, 10, 64)
		if err != nil || c > maxC {
			continue
		}
		if !found || c > best {
			best = c
			found = true
		}
	}
	if !found {
		return nil, 0, nil
	}
	b, err := os.ReadFile(SnapPath(work, op, best))
	if err != nil {
		return nil, 0, err
	}
	return b, best, nil
}

// GCSnapshots deletes snapshots > keepC and stale tmp files.
func GCSnapshots(work, op string, keepC uint64) error {
	dir := StateDir(work, op)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, ".tmp-") {
			os.Remove(filepath.Join(dir, name))
			continue
		}
		if !strings.HasPrefix(name, "snap-") || !strings.HasSuffix(name, ".json") {
			continue
		}
		mid := strings.TrimSuffix(strings.TrimPrefix(name, "snap-"), ".json")
		c, err := strconv.ParseUint(mid, 10, 64)
		if err == nil && c > keepC {
			os.Remove(filepath.Join(dir, name))
		}
	}
	return syncDir(dir)
}

func ListStaged(work string) ([]uint64, error) {
	entries, err := os.ReadDir(sinkDir(work))
	if err != nil {
		return nil, err
	}
	var out []uint64
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), "staged-") || !strings.HasSuffix(e.Name(), ".jsonl") {
			continue
		}
		mid := strings.TrimSuffix(strings.TrimPrefix(e.Name(), "staged-"), ".jsonl")
		if c, err := strconv.ParseUint(mid, 10, 64); err == nil {
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func ListCommitted(work string) ([]uint64, error) {
	entries, err := os.ReadDir(CommittedDir(work))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []uint64
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), "out-") || !strings.HasSuffix(e.Name(), ".jsonl") {
			continue
		}
		mid := strings.TrimSuffix(strings.TrimPrefix(e.Name(), "out-"), ".jsonl")
		if c, err := strconv.ParseUint(mid, 10, 64); err == nil {
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func ReadCommittedUpto(work string) uint64 {
	b, err := os.ReadFile(CommittedUptoPath(work))
	if err != nil {
		return 0
	}
	c, _ := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	return c
}

func GCStagedAbove(work string, keepC uint64) error {
	staged, err := ListStaged(work)
	if err != nil {
		return err
	}
	for _, c := range staged {
		if c > keepC {
			if err := os.Remove(StagedPath(work, c)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return syncDir(sinkDir(work))
}

// GCCkptDirs removes checkpoint bookkeeping dirs fully committed and old enough.
func GCCkptDirs(work string, belowC uint64) error {
	entries, err := os.ReadDir(ckptsDir(work))
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		c, err := strconv.ParseUint(e.Name(), 10, 64)
		if err != nil || c >= belowC {
			continue
		}
		os.RemoveAll(filepath.Join(ckptsDir(work), e.Name()))
	}
	return nil
}
