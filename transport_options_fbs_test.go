package mediasoup

import (
	"testing"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	sctptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/SCTP/Types"
)

// TestSctpOptionDefaultsAreTheNodeOnes verifies the default values applied
// when no SCTP option is given, mirroring the Node.js Router.ts defaults.
func TestSctpOptionDefaultsAreTheNodeOnes(t *testing.T) {
	// Guard the constants themselves against the Node.js ones.
	if defaultMaxSendMessageSize != 262144 {
		t.Errorf("defaultMaxSendMessageSize = %d, want 262144", defaultMaxSendMessageSize)
	}

	if defaultMaxReceiveMessageSize != 262144 {
		t.Errorf("defaultMaxReceiveMessageSize = %d, want 262144", defaultMaxReceiveMessageSize)
	}

	if defaultSctpSendBufferSize != 2000000 {
		t.Errorf("defaultSctpSendBufferSize = %d, want 2000000", defaultSctpSendBufferSize)
	}

	if defaultSctpPerStreamSendQueueLimit != 2000000 {
		t.Errorf("defaultSctpPerStreamSendQueueLimit = %d, want 2000000", defaultSctpPerStreamSendQueueLimit)
	}

	if defaultSctpMaxReceiverWindowBufferSize != 5242880 {
		t.Errorf("defaultSctpMaxReceiverWindowBufferSize = %d, want 5242880", defaultSctpMaxReceiverWindowBufferSize)
	}

	if defaultSctpDefaultStreamBufferedAmountLowThreshold != 1024 {
		t.Errorf(
			"defaultSctpDefaultStreamBufferedAmountLowThreshold = %d, want 1024",
			defaultSctpDefaultStreamBufferedAmountLowThreshold,
		)
	}

	opts := buildFbsTransportOptions(false, nil, &baseSctpOptions{
		defaultSctpZeroChecksum: SctpOverDtlsZeroChecksum,
		isDataChannel:           true,
	})

	if opts.MaxSendMessageSize != defaultMaxSendMessageSize {
		t.Errorf("MaxSendMessageSize = %d, want %d", opts.MaxSendMessageSize, defaultMaxSendMessageSize)
	}

	if opts.MaxReceiveMessageSize != defaultMaxReceiveMessageSize {
		t.Errorf(
			"MaxReceiveMessageSize = %d, want %d",
			opts.MaxReceiveMessageSize,
			defaultMaxReceiveMessageSize,
		)
	}

	if opts.SctpSendBufferSize != defaultSctpSendBufferSize {
		t.Errorf("SctpSendBufferSize = %d, want %d", opts.SctpSendBufferSize, defaultSctpSendBufferSize)
	}

	if opts.SctpPerStreamSendQueueLimit != defaultSctpPerStreamSendQueueLimit {
		t.Errorf(
			"SctpPerStreamSendQueueLimit = %d, want %d",
			opts.SctpPerStreamSendQueueLimit,
			defaultSctpPerStreamSendQueueLimit,
		)
	}

	if opts.SctpMaxReceiverWindowBufferSize != defaultSctpMaxReceiverWindowBufferSize {
		t.Errorf(
			"SctpMaxReceiverWindowBufferSize = %d, want %d",
			opts.SctpMaxReceiverWindowBufferSize,
			defaultSctpMaxReceiverWindowBufferSize,
		)
	}

	if opts.SctpDefaultStreamBufferedAmountLowThreshold !=
		defaultSctpDefaultStreamBufferedAmountLowThreshold {
		t.Errorf(
			"SctpDefaultStreamBufferedAmountLowThreshold = %d, want %d",
			opts.SctpDefaultStreamBufferedAmountLowThreshold,
			defaultSctpDefaultStreamBufferedAmountLowThreshold,
		)
	}

	if opts.SctpZeroChecksum != sctptypes.SctpZeroChecksumSCTP_OVER_DTLS {
		t.Errorf(
			"SctpZeroChecksum = %v, want SCTP_OVER_DTLS",
			opts.SctpZeroChecksum,
		)
	}

	if !opts.IsDataChannel {
		t.Error("IsDataChannel = false, want true")
	}
}

// TestSctpOptionOverridesAreHonoured verifies that every provided option
// overrides the default and is copied into the FBS table.
func TestSctpOptionOverridesAreHonoured(t *testing.T) {
	opts := buildFbsTransportOptions(true, nil, &baseSctpOptions{
		enableSctp:                                  new(true),
		maxSendMessageSize:                          new(uint32(1024)),
		maxReceiveMessageSize:                       new(uint32(2048)),
		sctpSendBufferSize:                          new(uint32(4096)),
		sctpPerStreamSendQueueLimit:                 new(uint32(8192)),
		sctpMaxReceiverWindowBufferSize:             new(uint32(16384)),
		sctpDefaultStreamBufferedAmountLowThreshold: new(uint32(512)),
		sctpZeroChecksum:                            new(TrustedNetworkZeroChecksum),
		defaultSctpZeroChecksum:                     NoneZeroChecksum,
		isDataChannel:                               false,
	})

	if !opts.Direct {
		t.Error("Direct = false, want true")
	}

	if !opts.EnableSctp {
		t.Error("EnableSctp = false, want true")
	}

	if opts.MaxSendMessageSize != 1024 {
		t.Errorf("MaxSendMessageSize = %d, want 1024", opts.MaxSendMessageSize)
	}

	if opts.MaxReceiveMessageSize != 2048 {
		t.Errorf("MaxReceiveMessageSize = %d, want 2048", opts.MaxReceiveMessageSize)
	}

	if opts.SctpSendBufferSize != 4096 {
		t.Errorf("SctpSendBufferSize = %d, want 4096", opts.SctpSendBufferSize)
	}

	if opts.SctpPerStreamSendQueueLimit != 8192 {
		t.Errorf("SctpPerStreamSendQueueLimit = %d, want 8192", opts.SctpPerStreamSendQueueLimit)
	}

	if opts.SctpMaxReceiverWindowBufferSize != 16384 {
		t.Errorf(
			"SctpMaxReceiverWindowBufferSize = %d, want 16384",
			opts.SctpMaxReceiverWindowBufferSize,
		)
	}

	if opts.SctpDefaultStreamBufferedAmountLowThreshold != 512 {
		t.Errorf(
			"SctpDefaultStreamBufferedAmountLowThreshold = %d, want 512",
			opts.SctpDefaultStreamBufferedAmountLowThreshold,
		)
	}

	if opts.SctpZeroChecksum != sctptypes.SctpZeroChecksumTRUSTED_NETWORK {
		t.Errorf("SctpZeroChecksum = %v, want TRUSTED_NETWORK", opts.SctpZeroChecksum)
	}

	if opts.IsDataChannel {
		t.Error("IsDataChannel = true, want false")
	}
}

// TestSctpOptionNilSctpKeepsGivenOptions verifies that a nil baseSctpOptions
// keeps the caller provided FBS options untouched (used by DirectTransport).
func TestSctpOptionNilSctpKeepsGivenOptions(t *testing.T) {
	given := &rtc.TransportOptionsT{MaxSendMessageSize: 262144}

	opts := buildFbsTransportOptions(true, given, nil)

	if opts != given {
		t.Fatal("buildFbsTransportOptions() did not return the given options")
	}

	if opts.MaxSendMessageSize != 262144 {
		t.Errorf("MaxSendMessageSize = %d, want 262144", opts.MaxSendMessageSize)
	}

	if !opts.Direct {
		t.Error("Direct = false, want true")
	}
}

// TestToFbsSctpZeroChecksum verifies the SctpZeroChecksum conversion, including
// the unknown value fallback to NONE.
func TestToFbsSctpZeroChecksum(t *testing.T) {
	cases := []struct {
		name  string
		value SctpZeroChecksum
		want  sctptypes.SctpZeroChecksum
	}{
		{"sctp-over-dtls", SctpOverDtlsZeroChecksum, sctptypes.SctpZeroChecksumSCTP_OVER_DTLS},
		{"trusted-network", TrustedNetworkZeroChecksum, sctptypes.SctpZeroChecksumTRUSTED_NETWORK},
		{"none", NoneZeroChecksum, sctptypes.SctpZeroChecksumNONE},
		{"unknown", SctpZeroChecksum("whatever"), sctptypes.SctpZeroChecksumNONE},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := toFbsSctpZeroChecksum(c.value); got != c.want {
				t.Errorf("toFbsSctpZeroChecksum(%q) = %v, want %v", c.value, got, c.want)
			}
		})
	}
}

// TestSctpZeroChecksumConstantsMatchNode verifies the string values of the
// SctpZeroChecksum type against the Node.js ones.
func TestSctpZeroChecksumConstantsMatchNode(t *testing.T) {
	if string(SctpOverDtlsZeroChecksum) != "sctp-over-dtls" {
		t.Errorf("SctpOverDtlsZeroChecksum = %q, want sctp-over-dtls", SctpOverDtlsZeroChecksum)
	}

	if string(TrustedNetworkZeroChecksum) != "trusted-network" {
		t.Errorf("TrustedNetworkZeroChecksum = %q, want trusted-network", TrustedNetworkZeroChecksum)
	}

	if string(NoneZeroChecksum) != "none" {
		t.Errorf("NoneZeroChecksum = %q, want none", NoneZeroChecksum)
	}
}
