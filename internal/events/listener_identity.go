package events

import "unsafe"

// funcValue mirrors the runtime representation of a Go func value (the
// "funcval" struct pointed to by a func value): a code pointer followed by the
// closure environment pointer.
//
// It is only used to obtain a stable identity for a listener, so two closures
// created out of the same function literal can be told apart.
type funcValue struct {
	code uintptr
	data uintptr
}

// listenerIdentity returns a value that uniquely identifies the given listener.
//
// reflect.Value.Pointer() only returns the code pointer, which is shared by
// every closure created out of the same function literal, so it cannot be used
// to tell two such listeners apart (see reflect.Value.Pointer docs: "not
// necessarily enough to identify a single function uniquely"). Comparing the
// closure environment pointer instead identifies the exact listener instance.
//
// The returned value is 0 for a nil listener.
func listenerIdentity[T any](listener Listener[T]) uintptr {
	if listener == nil {
		return 0
	}

	// &listener is a *Listener[T], i.e. a pointer to a func value. That func
	// value itself holds a pointer to its funcval.
	fn := *(*unsafe.Pointer)(unsafe.Pointer(&listener))

	return (*funcValue)(fn).data
}
