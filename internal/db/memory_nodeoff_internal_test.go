package db

import "testing"

// TestNodeMemoryErase: the erase an inventory report decides (B13). Feature
// off and nothing held erases all; feature off with files held erases nothing,
// whatever key it reports; feature on is the other-key rule.
func TestNodeMemoryErase(t *testing.T) {
	on := []string{FeatureMemorySnapshots}
	for _, tc := range []struct {
		name  string
		info  NodeInfo
		erase memoryErase
	}{
		{"off, none held", NodeInfo{MemoryKeyID: "k"}, memoryEraseAll},
		{"off, none held, no key", NodeInfo{}, memoryEraseAll},
		{"off, other feature only", NodeInfo{Features: []string{FeatureHealth}}, memoryEraseAll},
		{"off, files held, same key", NodeInfo{MemoryKeyID: "k", MemorySnapshotBytes: 1}, memoryEraseNone},
		{"off, files held, no key", NodeInfo{MemorySnapshotBytes: 1}, memoryEraseNone},
		{"on, none held", NodeInfo{Features: on}, memoryEraseOtherKey},
		{"on, files held", NodeInfo{Features: on, MemorySnapshotBytes: 1}, memoryEraseOtherKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := nodeMemoryErase(tc.info); got != tc.erase {
				t.Fatalf("got %d, want %d", got, tc.erase)
			}
		})
	}
}
