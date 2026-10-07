package flux

import (
	"encoding/binary"
	"fmt"
)

// Bitmap tracks which chunks of a file have been received. It is safe for
// single-goroutine mutation; callers serialize access per file.
type Bitmap struct {
	n     uint64 // total number of bits
	count uint64 // number of set bits
	words []uint64
}

// NewBitmap returns a bitmap sized for n chunks, all unset.
func NewBitmap(n uint64) *Bitmap {
	return &Bitmap{n: n, words: make([]uint64, (n+63)/64)}
}

// Set marks chunk i as received. Setting an already-set bit is a no-op.
func (b *Bitmap) Set(i uint64) {
	if i >= b.n {
		return
	}
	w, mask := i/64, uint64(1)<<(i%64)
	if b.words[w]&mask == 0 {
		b.words[w] |= mask
		b.count++
	}
}

// Get reports whether chunk i has been received.
func (b *Bitmap) Get(i uint64) bool {
	if i >= b.n {
		return false
	}
	return b.words[i/64]&(uint64(1)<<(i%64)) != 0
}

// Count returns the number of set bits.
func (b *Bitmap) Count() uint64 { return b.count }

// Len returns the total number of chunks the bitmap tracks.
func (b *Bitmap) Len() uint64 { return b.n }

// Complete reports whether every chunk has been received. A zero-length bitmap
// is vacuously complete.
func (b *Bitmap) Complete() bool { return b.count == b.n }

// MarshalBinary encodes the bitmap as [n uint64][words...].
func (b *Bitmap) MarshalBinary() ([]byte, error) {
	out := make([]byte, 8+8*len(b.words))
	binary.LittleEndian.PutUint64(out, b.n)
	for i, w := range b.words {
		binary.LittleEndian.PutUint64(out[8+8*i:], w)
	}
	return out, nil
}

// UnmarshalBinary restores a bitmap from MarshalBinary output.
func (b *Bitmap) UnmarshalBinary(data []byte) error {
	if len(data) < 8 {
		return fmt.Errorf("flux: bitmap data too short: %d bytes", len(data))
	}
	n := binary.LittleEndian.Uint64(data)
	words := make([]uint64, (n+63)/64)
	if len(data) != 8+8*len(words) {
		return fmt.Errorf("flux: bitmap data length %d inconsistent with n=%d", len(data), n)
	}
	var count uint64
	for i := range words {
		words[i] = binary.LittleEndian.Uint64(data[8+8*i:])
		count += popcount(words[i])
	}
	b.n, b.words, b.count = n, words, count
	return nil
}

// NeededChunks returns the indices in [0,total) not set in have, in order.
func NeededChunks(have *Bitmap, total uint64) []uint64 {
	var out []uint64
	for i := uint64(0); i < total; i++ {
		if !have.Get(i) {
			out = append(out, i)
		}
	}
	return out
}

func popcount(x uint64) uint64 {
	var c uint64
	for x != 0 {
		x &= x - 1
		c++
	}
	return c
}
