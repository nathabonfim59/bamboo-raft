package nodev1_test

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestSecretFieldsRedacted pins debug_redact on the fields that carry a
// secret (Phase 5: the sealed memory snapshot key, the resume's random seed).
//
// The option is a marker only: protobuf-go's String() and prototext still
// print such a field, as the second half shows. So no code may format a
// message that carries one; if this half starts to fail, protobuf-go began
// to redact and the rule can be relaxed.
func TestSecretFieldsRedacted(t *testing.T) {
	const secret = "bbraft-redact-test-secret-bytes!"
	for _, tc := range []struct {
		field protoreflect.FieldDescriptor
		text  string
	}{
		{
			(&nodev1.MemoryKey{}).ProtoReflect().Descriptor().Fields().ByName("sealed_key"),
			(&nodev1.StartVMRequest{Memory: &nodev1.MemoryKey{MemoryId: "m1", SealedKey: []byte(secret)}}).String(),
		},
		{
			(&guestv1.ResumedRequest{}).ProtoReflect().Descriptor().Fields().ByName("random_seed"),
			(&guestv1.ResumedRequest{RandomSeed: []byte(secret)}).String(),
		},
	} {
		if tc.field == nil {
			t.Fatal("field not found")
		}
		if opts, _ := tc.field.Options().(*descriptorpb.FieldOptions); !opts.GetDebugRedact() {
			t.Errorf("%s is not debug_redact", tc.field.FullName())
		}
		if !strings.Contains(tc.text, secret) {
			t.Errorf("%s: String() now redacts; the rule in node.proto (MemoryKey) can be relaxed", tc.field.FullName())
		}
	}
}
