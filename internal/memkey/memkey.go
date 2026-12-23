// Package memkey seals a memory snapshot's key to one node (node.proto,
// "Memory snapshots"). The server makes a random key per snapshot, keeps it
// sealed in its own database, and sends it to the node sealed with Seal to
// the node's memory key pair. Only the node's short-lived helper process
// holds the private key and calls Open; bbraft-node itself passes the
// sealed bytes on and never sees the plain key.
//
// The construction is HPKE (RFC 9180, crypto/hpke) in base mode with
// DHKEM(X25519, HKDF-SHA256), HKDF-SHA256 and AES-256-GCM. The sandbox id
// and the memory id are the associated data, so a sealed key opens only for
// the snapshot it was made for and can't be replayed for another one.
//
// Keys are raw bytes: a private key as RFC 9180 SerializePrivateKey (32
// bytes), a public key as SerializePublicKey (32 bytes), so either can live
// in a file of its own. No function here logs or quotes a key, and errors
// never hold key material.
package memkey

import (
	"crypto/ecdh"
	"crypto/hpke"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
)

const (
	// KeySize is the size of a memory snapshot key (AES-256).
	KeySize = 32
	// PublicKeySize and PrivateKeySize are the sizes of a node's memory key
	// pair halves (X25519).
	PublicKeySize  = 32
	PrivateKeySize = 32
	// SealedSize is the size of a sealed key: the encapsulated key, the
	// encrypted key and the GCM tag.
	SealedSize = 32 + KeySize + 16
	// MaxSealedSize bounds MemoryKey.sealed_key in the node contract, with
	// room for another suite later.
	MaxSealedSize = 256
	// MaxMemoryIDLen bounds a memory id (MemoryKey.memory_id).
	MaxMemoryIDLen = 64
	// MaxSandboxIDLen bounds the sandbox id a key is sealed for.
	MaxSandboxIDLen = 255
)

// ErrOpen is Open's error for a sealed key that does not open: another key
// pair, another sandbox or memory id, or bytes that were cut or altered.
var ErrOpen = errors.New("memkey: the sealed key does not open")

// info separates these seals from any other use of the same key pair.
const info = "bbraft memory snapshot key v1"

func suite() (hpke.KEM, hpke.KDF, hpke.AEAD) {
	return hpke.DHKEM(ecdh.X25519()), hpke.HKDFSHA256(), hpke.AES256GCM()
}

// GenerateKey makes a node's memory key pair.
func GenerateKey() (private, public []byte, err error) {
	kem, _, _ := suite()
	k, err := kem.GenerateKey()
	if err != nil {
		return nil, nil, fmt.Errorf("memkey: generate: %w", err)
	}
	private, err = k.Bytes()
	if err != nil {
		return nil, nil, fmt.Errorf("memkey: generate: %w", err)
	}
	return private, k.PublicKey().Bytes(), nil
}

// PublicKey returns the public half of a private key made by GenerateKey.
func PublicKey(private []byte) ([]byte, error) {
	k, err := privateKey(private)
	if err != nil {
		return nil, err
	}
	return k.PublicKey().Bytes(), nil
}

// KeyID names a public key: 16 hex digits of its SHA-256. The server sends
// it with every sealed key (MemoryKey.key_id), so a node can tell a key sealed
// to a pair it no longer has from a damaged one.
func KeyID(public []byte) string {
	sum := sha256.Sum256(public)
	return hex.EncodeToString(sum[:8])
}

// Seal seals key, a memory snapshot key of KeySize bytes, to a node's public
// key, for one sandbox and memory id. Each call gives other bytes.
func Seal(public []byte, sandboxID, memoryID string, key []byte) ([]byte, error) {
	if len(key) != KeySize {
		return nil, fmt.Errorf("memkey: seal: the key has %d bytes, want %d", len(key), KeySize)
	}
	if sandboxID == "" || len(sandboxID) > MaxSandboxIDLen || !ValidMemoryID(memoryID) {
		return nil, errors.New("memkey: seal: a sandbox id and a valid memory id are required")
	}
	kem, kdf, aead := suite()
	pk, err := kem.NewPublicKey(public)
	if err != nil {
		return nil, fmt.Errorf("memkey: seal: bad public key: %w", err)
	}
	enc, s, err := hpke.NewSender(pk, kdf, aead, []byte(info))
	if err != nil {
		return nil, fmt.Errorf("memkey: seal: %w", err)
	}
	ct, err := s.Seal(aad(sandboxID, memoryID), key)
	if err != nil {
		return nil, fmt.Errorf("memkey: seal: %w", err)
	}
	return append(enc, ct...), nil
}

// Open opens a key sealed by Seal with the node's private key, for the same
// sandbox and memory id. Any mismatch is ErrOpen; a malformed private key is
// another error.
func Open(private []byte, sandboxID, memoryID string, sealed []byte) ([]byte, error) {
	k, err := privateKey(private)
	if err != nil {
		return nil, err
	}
	if len(sealed) != SealedSize || len(sandboxID) > MaxSandboxIDLen || len(memoryID) > MaxMemoryIDLen {
		return nil, ErrOpen
	}
	_, kdf, aead := suite()
	r, err := hpke.NewRecipient(sealed[:32], k, kdf, aead, []byte(info))
	if err != nil {
		return nil, ErrOpen
	}
	key, err := r.Open(aad(sandboxID, memoryID), sealed[32:])
	if err != nil || len(key) != KeySize {
		return nil, ErrOpen
	}
	return key, nil
}

// ValidMemoryID reports whether id is 1 to MaxMemoryIDLen characters of
// [A-Za-z0-9_-] (MemoryKey.memory_id).
func ValidMemoryID(id string) bool {
	if id == "" || len(id) > MaxMemoryIDLen {
		return false
	}
	for i := range len(id) {
		c := id[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func privateKey(private []byte) (hpke.PrivateKey, error) {
	if len(private) != PrivateKeySize {
		return nil, fmt.Errorf("memkey: the private key has %d bytes, want %d", len(private), PrivateKeySize)
	}
	kem, _, _ := suite()
	k, err := kem.NewPrivateKey(private)
	if err != nil {
		return nil, errors.New("memkey: bad private key")
	}
	return k, nil
}

// aad binds a seal to its sandbox and memory id, each length-prefixed so
// that no two pairs give the same bytes.
func aad(sandboxID, memoryID string) []byte {
	b := make([]byte, 0, 4+len(sandboxID)+len(memoryID))
	b = binary.BigEndian.AppendUint16(b, uint16(len(sandboxID)))
	b = append(b, sandboxID...)
	b = binary.BigEndian.AppendUint16(b, uint16(len(memoryID)))
	return append(b, memoryID...)
}
