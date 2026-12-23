package lazy

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"math/bits"
)

// Bitset is a fixed-size set of bit positions [0, Len). It is not safe for
// concurrent use; the Fetcher guards its own with a lock and hands out copies.
//
// JSON form: {"n": <bits>, "bits": "<base64>"}, bit i being bit i%8 (least
// significant first) of byte i/8, trailing bits zero.
type Bitset struct {
	n     uint64
	count uint64
	b     []byte
}

// NewBitset returns an empty set of n bits.
func NewBitset(n uint64) *Bitset {
	return &Bitset{n: n, b: make([]byte, (n+7)/8)}
}

// Len is the number of bit positions.
func (s *Bitset) Len() uint64 { return s.n }

// Count is the number of bits set.
func (s *Bitset) Count() uint64 { return s.count }

// Has reports whether bit i is set; positions past Len are never set.
func (s *Bitset) Has(i uint64) bool {
	return i < s.n && s.b[i/8]&(1<<(i%8)) != 0
}

// Set sets bit i and reports whether it was clear before. An i past Len is a
// programmer error and panics.
func (s *Bitset) Set(i uint64) bool {
	if i >= s.n {
		panic(fmt.Sprintf("lazy: Bitset.Set(%d) past length %d", i, s.n))
	}
	m := byte(1) << (i % 8)
	if s.b[i/8]&m != 0 {
		return false
	}
	s.b[i/8] |= m
	s.count++
	return true
}

// Clone returns an independent copy.
func (s *Bitset) Clone() *Bitset {
	c := *s
	c.b = append([]byte(nil), s.b...)
	return &c
}

type bitsetJSON struct {
	N    uint64 `json:"n"`
	Bits []byte `json:"bits"`
}

// MarshalJSON implements json.Marshaler.
func (s Bitset) MarshalJSON() ([]byte, error) {
	return json.Marshal(bitsetJSON{N: s.n, Bits: s.b})
}

// UnmarshalJSON implements json.Unmarshaler. It rejects a byte string of the
// wrong length and set bits past n.
func (s *Bitset) UnmarshalJSON(data []byte) error {
	var v bitsetJSON
	if err := json.Unmarshal(data, &v, json.RejectUnknownMembers(true)); err != nil {
		return fmt.Errorf("lazy: bitset: %w", err)
	}
	// Compare as n/8 rounded up without overflow: n is bounded by the bytes
	// actually present.
	if uint64(len(v.Bits)) != v.N/8+min(v.N%8, 1) {
		return fmt.Errorf("lazy: bitset of %d bits has %d bytes", v.N, len(v.Bits))
	}
	if rem := v.N % 8; rem != 0 && v.Bits[len(v.Bits)-1]>>rem != 0 {
		return errors.New("lazy: bitset has bits set past its length")
	}
	var count uint64
	for _, c := range v.Bits {
		count += uint64(bits.OnesCount8(c))
	}
	*s = Bitset{n: v.N, count: count, b: v.Bits}
	return nil
}
