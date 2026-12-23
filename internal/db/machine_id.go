package db

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
)

// machineIDBytes is the size of a machine id before hex encoding.
const machineIDBytes = 16

// newMachineID returns a fresh machine id: 16 bytes from crypto/rand as 32
// lowercase hex characters. An all-zero draw is refused (the node and the
// column's CHECK refuse it) and drawn again. It is never derived from the
// sandbox id.
func newMachineID() (string, error) {
	return machineIDFrom(rand.Reader)
}

// machineIDFrom is [newMachineID] reading from r, so a test can feed it a
// reader that yields zeros first.
func machineIDFrom(r io.Reader) (string, error) {
	var b [machineIDBytes]byte
	for {
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return "", fmt.Errorf("db: machine id: %w", err)
		}
		if b != [machineIDBytes]byte{} {
			return hex.EncodeToString(b[:]), nil
		}
	}
}
