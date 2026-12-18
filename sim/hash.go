package sim

import "encoding/binary"

const (
	fnvOffset uint64 = 14695981039346656037
	fnvPrime  uint64 = 1099511628211
)

// runHash is FNV-1a 64 over a fixed binary encoding of the records.
type runHash struct {
	sum uint64
	buf []byte // scratch, reused so hashing a record does not allocate
}

func newRunHash() runHash {
	return runHash{sum: fnvOffset, buf: make([]byte, 0, 256)}
}

func (h *runHash) write(b []byte) {
	for _, c := range b {
		h.sum ^= uint64(c)
		h.sum *= fnvPrime
	}
}

// record folds in one record: Kind as 1 byte, then At, Event and Parent as 8
// bytes little-endian each, then Proc, Peer, Name, Object, Detail and Data,
// each length-prefixed. N is not hashed: it counts notes.
func (h *runHash) record(r *Record) {
	b := append(h.buf[:0], byte(r.Kind))
	b = binary.LittleEndian.AppendUint64(b, uint64(r.At))
	b = binary.LittleEndian.AppendUint64(b, r.Event)
	b = binary.LittleEndian.AppendUint64(b, r.Parent)
	b = appendString(b, r.Proc)
	b = appendString(b, r.Peer)
	b = appendString(b, r.Name)
	b = appendString(b, r.Object)
	b = appendString(b, r.Detail)
	b = appendBytes(b, r.Data)
	h.write(b)
	h.buf = b
}

// appendString appends s length-prefixed, so "ab"+"c" and "a"+"bc" differ.
func appendString(b []byte, s string) []byte {
	b = binary.LittleEndian.AppendUint64(b, uint64(len(s)))
	return append(b, s...)
}

func appendBytes(b []byte, d []byte) []byte {
	b = binary.LittleEndian.AppendUint64(b, uint64(len(d)))
	return append(b, d...)
}
