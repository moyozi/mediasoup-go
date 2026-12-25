package mediasoup

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"log/slog"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
)

// DeepCopyGob copies src into dst using gob serialization.
//
// It is the generic fallback for types without a hand-written clone. It costs
// ~70µs and ~19KB per call, so the RTP data model uses the dedicated functions
// in clone.go instead.
//
// Callers of this project ignore the returned error (they only rely on the copy
// having happened), so a failure is logged here to not be completely silent.
func DeepCopyGob(dst, src interface{}) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(src); err != nil {
		slog.Error("deepCopyGob() | gob encode failed", "error", err)

		return err
	}

	if err := gob.NewDecoder(&buf).Decode(dst); err != nil {
		slog.Error("deepCopyGob() | gob decode failed", "error", err)

		return err
	}

	return nil
}

// Clone deep copies the given value using gob serialization, as the Node.js
// utils.clone() does with structuredClone(). It returns the zero value of T
// when the copy fails, after logging the error.
//
// Deprecated: it goes through gob, which costs ~70µs and ~19KB per call. The
// RTP data model has hand-written deep copies in clone.go — use
// CloneRtpParameters / CloneRtpCapabilities / CloneRtpEncodingParameters /
// CloneRtpCodecParameters instead. This stays for types without one.
func Clone[T any](value T) T {
	var cloned T

	if err := DeepCopyGob(&cloned, &value); err != nil {
		return cloned
	}

	return cloned
}

// CloneSlice deep copies a slice of pointers, as the Node.js utils.clone() does
// with arrays of objects. A nil input yields a nil (not empty) output, so the
// `?? []` semantics of the Node.js implementation are preserved by the caller
// when needed.
//
// Deprecated: it goes through gob, which costs ~44µs and ~12KB per call on the
// ortc hot path. Use CloneRtpEncodingParameters / CloneRtpCodecParameters from
// clone.go instead, which are ~110x faster.
func CloneSlice[T any](values []*T) []*T {
	if values == nil {
		return nil
	}

	var cloned []*T
	if err := DeepCopyGob(&cloned, &values); err != nil {
		return nil
	}

	return cloned
}

// bodyAs extracts the typed body of a response. The FlatBuffers union it comes
// from is chosen by the worker, so a mismatched build (or a schema change) can
// return a different body type: a bare type assertion would panic the caller,
// and there is no recover anywhere on the readLoop/Request path.
//
// It mirrors the Node.js `response.body(dump)` behavior, which reports the
// mismatch as an error instead of crashing the process.
func bodyAs[T any](resp *rtc.ChannelRequestResponseT) (*T, error) {
	if resp == nil {
		return nil, errors.New("empty response")
	}

	if resp.Body == nil {
		return nil, errors.New("response has no body")
	}

	body, ok := resp.Body.Value.(*T)
	if !ok {
		return nil, fmt.Errorf(
			"unexpected response body type [want:%T, got:%T]", body, resp.Body.Value,
		)
	}

	return body, nil
}

// notifyBodyAs extracts the typed body of a worker notification, reporting
// whether the type matched.
//
// Notification handlers run on the channel readLoop goroutine, so a mismatched
// FlatBuffers union would not only lose the notification but also panic the
// whole channel (readLoop's deferred Close() then tears down a live worker).
// On mismatch the caller must skip the notification, as the Node.js handlers do
// by simply not being able to read the body.
func notifyBodyAs[T any](n *Notification) (*T, bool) {
	if n == nil || n.Value == nil {
		return nil, false
	}

	body, ok := n.Value.(*T)
	if !ok || body == nil {
		slog.Error(
			"unexpected notification body type",
			slog.String("event", notificationEventName(n.Event)),
			slog.Any("got", n.Value),
		)

		return nil, false
	}

	return body, true
}
