package mediasoupgo

import (
	"bytes"
	"encoding/gob"
	"log/slog"
)

// DeepCopyGob copies src into dst using gob serialization.
//
// It is used as the Go counterpart of the Node.js utils.clone() helper, which
// deep clones values with structuredClone(). Callers of this project ignore the
// returned error (they only rely on the copy having happened), so a failure is
// logged here to not be completely silent.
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
