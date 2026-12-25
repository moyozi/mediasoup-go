package mediasoup

import (
	"slices"
	"testing"

	rtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP/Types"
)

// Go randomizes map iteration order, so serializing a codec parameter map
// directly yields a different byte sequence for the same input on every call.
// The keys are sorted to make it deterministic, which keeps dumps, negotiated
// parameters and test expectations comparable between runs.
func TestToFBSParametersOrderIsDeterministic(t *testing.T) {
	p := map[string]any{
		"packetization-mode":      1,
		"profile-level-id":        "42e01f",
		"level-asymmetry-allowed": 1,
		"apt":                     100,
	}

	first := parameterNames(ToFBSParameters(p))

	for i := 0; i < 50; i++ {
		if got := parameterNames(ToFBSParameters(p)); !slices.Equal(got, first) {
			t.Fatalf("iteration %d: order %v, want %v", i, got, first)
		}
	}

	if !slices.IsSorted(first) {
		t.Errorf("parameter order %v is not sorted by key", first)
	}
}

// An empty or nil map must not panic and must yield no parameter.
func TestToFBSParametersEmptyInput(t *testing.T) {
	if got := ToFBSParameters(nil); len(got) != 0 {
		t.Errorf("ToFBSParameters(nil) = %d entries, want 0", len(got))
	}
	if got := ToFBSParameters(map[string]any{}); len(got) != 0 {
		t.Errorf("ToFBSParameters(empty) = %d entries, want 0", len(got))
	}
}

func parameterNames(in []*rtptypes.KeyValueParametersEntryT) []string {
	out := make([]string, 0, len(in))
	for _, v := range in {
		out = append(out, v.Key)
	}

	return out
}
