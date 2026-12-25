package mediasoup

import (
	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	sctptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/SCTP/Types"
)

// SCTP option defaults, mirroring the mediasoup Node.js ones.
const (
	defaultMaxSendMessageSize                          = 262144
	defaultMaxReceiveMessageSize                       = 262144
	defaultSctpSendBufferSize                          = 2000000
	defaultSctpPerStreamSendQueueLimit                 = 2000000
	defaultSctpMaxReceiverWindowBufferSize             = 5242880
	defaultSctpDefaultStreamBufferedAmountLowThreshold = 1024
)

// toFbsSctpZeroChecksum converts a SctpZeroChecksum into its FBS counterpart.
func toFbsSctpZeroChecksum(value SctpZeroChecksum) sctptypes.SctpZeroChecksum {
	switch value {
	case SctpOverDtlsZeroChecksum:
		return sctptypes.SctpZeroChecksumSCTP_OVER_DTLS
	case TrustedNetworkZeroChecksum:
		return sctptypes.SctpZeroChecksumTRUSTED_NETWORK
	case NoneZeroChecksum:
		return sctptypes.SctpZeroChecksumNONE
	default:
		return sctptypes.SctpZeroChecksumNONE
	}
}

// baseSctpOptions holds the SCTP related options shared by every transport
// kind. Nil fields mean "not given" so the caller provided default is kept.
type baseSctpOptions struct {
	enableSctp                                  *bool
	maxSendMessageSize                          *uint32
	maxReceiveMessageSize                       *uint32
	sctpSendBufferSize                          *uint32
	sctpPerStreamSendQueueLimit                 *uint32
	sctpMaxReceiverWindowBufferSize             *uint32
	sctpDefaultStreamBufferedAmountLowThreshold *uint32
	sctpZeroChecksum                            *SctpZeroChecksum
	defaultSctpZeroChecksum                     SctpZeroChecksum
	isDataChannel                               bool
}

// buildFbsTransportOptions builds the FBS Transport.Options table for the
// given base transport options.
func buildFbsTransportOptions(
	direct bool,
	opts *rtc.TransportOptionsT,
	sctp *baseSctpOptions,
) *rtc.TransportOptionsT {
	if opts == nil {
		opts = &rtc.TransportOptionsT{}
	}
	opts.Direct = direct

	if sctp == nil {
		return opts
	}

	if sctp.enableSctp != nil {
		opts.EnableSctp = *sctp.enableSctp
	}

	opts.MaxSendMessageSize = defaultMaxSendMessageSize
	if sctp.maxSendMessageSize != nil {
		opts.MaxSendMessageSize = *sctp.maxSendMessageSize
	}
	opts.MaxReceiveMessageSize = defaultMaxReceiveMessageSize
	if sctp.maxReceiveMessageSize != nil {
		opts.MaxReceiveMessageSize = *sctp.maxReceiveMessageSize
	}
	opts.SctpSendBufferSize = defaultSctpSendBufferSize
	if sctp.sctpSendBufferSize != nil {
		opts.SctpSendBufferSize = *sctp.sctpSendBufferSize
	}
	opts.SctpPerStreamSendQueueLimit = defaultSctpPerStreamSendQueueLimit
	if sctp.sctpPerStreamSendQueueLimit != nil {
		opts.SctpPerStreamSendQueueLimit = *sctp.sctpPerStreamSendQueueLimit
	}
	opts.SctpMaxReceiverWindowBufferSize = defaultSctpMaxReceiverWindowBufferSize
	if sctp.sctpMaxReceiverWindowBufferSize != nil {
		opts.SctpMaxReceiverWindowBufferSize = *sctp.sctpMaxReceiverWindowBufferSize
	}
	opts.SctpDefaultStreamBufferedAmountLowThreshold = defaultSctpDefaultStreamBufferedAmountLowThreshold
	if sctp.sctpDefaultStreamBufferedAmountLowThreshold != nil {
		opts.SctpDefaultStreamBufferedAmountLowThreshold = *sctp.sctpDefaultStreamBufferedAmountLowThreshold
	}

	zeroChecksum := sctp.defaultSctpZeroChecksum
	if sctp.sctpZeroChecksum != nil {
		zeroChecksum = *sctp.sctpZeroChecksum
	}
	opts.SctpZeroChecksum = toFbsSctpZeroChecksum(zeroChecksum)

	opts.IsDataChannel = sctp.isDataChannel

	return opts
}
