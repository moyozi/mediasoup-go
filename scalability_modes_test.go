package mediasoupgo

import "testing"

// TestParseScalabilityMode covers parseScalabilityMode(), which mirrors the
// Node.js scalabilityModes.ts helper. It is used to compute the
// scalabilityMode of a simulcast Consumer.
func TestParseScalabilityMode(t *testing.T) {
	tests := []struct {
		name     string
		mode     string
		spatial  int
		temporal int
		ksvc     bool
	}{
		{name: "empty", mode: "", spatial: 1, temporal: 1},
		{name: "L1T3", mode: "L1T3", spatial: 1, temporal: 3},
		{name: "L2T3", mode: "L2T3", spatial: 2, temporal: 3},
		{name: "L3T5_KEY", mode: "L3T5_KEY", spatial: 3, temporal: 5, ksvc: true},
		{name: "S1T3", mode: "S1T3", spatial: 1, temporal: 3},
		{name: "S2T3", mode: "S2T3", spatial: 2, temporal: 3},
		{name: "S3T3_KEY", mode: "S3T3_KEY", spatial: 3, temporal: 3, ksvc: true},
		{name: "two digit temporal layers", mode: "L1T15", spatial: 1, temporal: 15},
		{name: "invalid falls back to 1x1", mode: "bogus", spatial: 1, temporal: 1},
		{name: "zero temporal is rejected", mode: "L1T0", spatial: 1, temporal: 1},
		{name: "suffix after KEY is not matched", mode: "L1T3_FOO", spatial: 1, temporal: 3},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := parseScalabilityMode(tc.mode)

			if got.SpatialLayers != tc.spatial {
				t.Errorf("SpatialLayers = %d, want %d", got.SpatialLayers, tc.spatial)
			}

			if got.TemporalLayers != tc.temporal {
				t.Errorf("TemporalLayers = %d, want %d", got.TemporalLayers, tc.temporal)
			}

			if got.Ksvc != tc.ksvc {
				t.Errorf("Ksvc = %v, want %v", got.Ksvc, tc.ksvc)
			}
		})
	}
}
