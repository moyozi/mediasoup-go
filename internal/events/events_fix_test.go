package events

import (
	"sync"
	"testing"
)

// TestSetMaxListenersIsRaceFree verifies that SetMaxListeners() is safe to call
// concurrently with On()/Emit().
//
// Before the fix, SetMaxListeners() wrote e.maxListeners without holding the
// mutex while AddListener() read it under the lock (-race reported a data race).
func TestSetMaxListenersIsRaceFree(t *testing.T) {
	e := New[int]()

	var wg sync.WaitGroup

	for i := 0; i < 50; i++ {
		wg.Add(3)

		go func() {
			defer wg.Done()

			e.SetMaxListeners(10)
		}()

		go func() {
			defer wg.Done()

			e.SetMaxListeners(0)
		}()

		go func() {
			defer wg.Done()

			e.On("evt", func(int) {})
			e.Emit("evt", 1)
			_ = e.GetMaxListeners()
		}()
	}

	wg.Wait()
}

// TestSetMaxListenersNegativeIsIgnored verifies that a negative limit is not
// stored, since it would make make() panic in AddListener().
//
// Before the fix the `return` was nested inside `if EnableWarning`, so a
// negative value was stored when EnableWarning was false (the default).
func TestSetMaxListenersNegativeIsIgnored(t *testing.T) {
	e := New[int]()
	e.SetMaxListeners(3)
	e.SetMaxListeners(-1)

	if got := e.GetMaxListeners(); got != 3 {
		t.Errorf("GetMaxListeners() = %d, want 3 (negative value must be ignored)", got)
	}

	// Must not panic.
	e.On("evt", func(int) {})
	e.Emit("evt", 1)
}

// TestMaxListenersIsHonoured verifies that the limit actually stops adding
// listeners.
//
// Before the fix, AddListener() seeded the slice with
// `make([]Listener[T], e.maxListeners)`, i.e. maxListeners nil *elements*, so
// the `len(listeners) == e.maxListeners` comparison was never reached and the
// limit was never enforced.
func TestMaxListenersIsHonoured(t *testing.T) {
	e := New[int]()
	e.SetMaxListeners(2)

	for i := 0; i < 5; i++ {
		e.On("evt", func(int) {})
	}

	if got := e.ListenerCount("evt"); got != 2 {
		t.Errorf("ListenerCount = %d, want 2 (maxListeners limit)", got)
	}
}

// TestAddListenerSeedsCapacityNotLength verifies that no nil placeholder entries
// are created in the listeners slice.
func TestAddListenerSeedsCapacityNotLength(t *testing.T) {
	e := New[int]()
	e.SetMaxListeners(10)
	e.On("evt", func(int) {})

	// The underlying emitter is the unexported implementation type, so cast it
	// to reach its internals.
	impl, ok := e.(*emmiter[int])
	if !ok {
		t.Fatalf("New[int]() = %T, want *emmiter[int]", e)
	}

	impl.mu.RLock()
	listeners := impl.evtListeners["evt"]
	impl.mu.RUnlock()

	if len(listeners) != 1 {
		t.Errorf(
			"underlying listeners slice = %d entries, want 1 (no nil placeholders)",
			len(listeners),
		)
	}
}

// TestRemoveListenerTargetsTheExactInstance verifies that RemoveListener()
// removes the given listener and not another closure created from the same
// function literal.
//
// Before the fix, listeners were compared through reflect.Value.Pointer(), which
// returns the shared code pointer, so removing the second closure removed the
// first one instead.
func TestRemoveListenerTargetsTheExactInstance(t *testing.T) {
	var called1, called2 bool

	makeListener := func(mark *bool) Listener[int] {
		return func(int) { *mark = true }
	}

	first := makeListener(&called1)
	second := makeListener(&called2)

	e := New[int]()
	e.On("evt", first)
	e.On("evt", second)

	if !e.RemoveListener("evt", second) {
		t.Fatal("RemoveListener() = false, want true")
	}

	e.Emit("evt", 1)

	if !called1 {
		t.Error("the first listener was removed instead of the second one")
	}

	if called2 {
		t.Error("the second listener was still called after being removed")
	}
}

// TestRemoveListenerSkipsNilSlots verifies that nil entries in the listeners
// slice do not make RemoveListener() panic (reflect.ValueOf(nil).Pointer()
// panicked before the fix).
func TestRemoveListenerSkipsNilSlots(t *testing.T) {
	e := New[int]()

	kept := Listener[int](func(int) {})
	e.On("evt", kept)

	// Inject a nil slot, as the old AddListener() used to do.
	// The underlying emitter is the unexported implementation type, so cast it
	// to reach its internals.
	impl, ok := e.(*emmiter[int])
	if !ok {
		t.Fatalf("New[int]() = %T, want *emmiter[int]", e)
	}

	impl.mu.Lock()
	impl.evtListeners["evt"] = append([]listenerEntry[int]{{}}, impl.evtListeners["evt"]...)
	impl.mu.Unlock()

	if !e.RemoveListener("evt", kept) {
		t.Error("RemoveListener() = false, want true")
	}

	if got := e.ListenerCount("evt"); got != 0 {
		t.Errorf("ListenerCount = %d, want 0", got)
	}
}

// TestOnceRemovesSynchronously verifies that a once listener is gone right
// after Emit() returns.
//
// Before the fix it was removed from a goroutine, so ListenerCount() leaked a
// stale value and the removal could race with a later registration.
func TestOnceRemovesSynchronously(t *testing.T) {
	e := New[int]()

	fired := 0

	e.Once("evt", func(int) { fired++ })
	e.Emit("evt", 1)

	if got := e.ListenerCount("evt"); got != 0 {
		t.Errorf("ListenerCount() right after Emit() = %d, want 0", got)
	}

	e.Emit("evt", 1)

	if fired != 1 {
		t.Errorf("once listener fired %d times, want 1", fired)
	}
}

// TestOnceRunsOnlyOnceUnderConcurrency verifies that a once listener fires
// exactly once when many goroutines emit concurrently.
func TestOnceRunsOnlyOnceUnderConcurrency(t *testing.T) {
	e := New[int]()

	var mu sync.Mutex
	fired := 0

	e.Once("evt", func(int) {
		mu.Lock()
		fired++
		mu.Unlock()
	})

	var wg sync.WaitGroup

	for i := 0; i < 50; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			e.Emit("evt", 1)
		}()
	}

	wg.Wait()

	mu.Lock()
	defer mu.Unlock()

	if fired != 1 {
		t.Errorf("once listener fired %d times, want 1", fired)
	}
}

// TestRemoveListenerConcurrentWithEmit verifies that removing listeners while
// emitting is race free.
func TestRemoveListenerConcurrentWithEmit(t *testing.T) {
	e := New[int]()

	for i := 0; i < 8; i++ {
		e.On("evt", func(int) {})
	}

	var wg sync.WaitGroup

	for i := 0; i < 50; i++ {
		wg.Add(2)

		go func() {
			defer wg.Done()

			e.Emit("evt", 1)
		}()

		go func() {
			defer wg.Done()

			if ls := e.Listeners("evt"); len(ls) > 0 {
				e.RemoveListener("evt", ls[0])
			}
		}()
	}

	wg.Wait()
}

// TestListenersReturnsACopy verifies that mutating the value returned by
// Listeners() does not corrupt the emitter state.
func TestListenersReturnsACopy(t *testing.T) {
	e := New[int]()
	e.On("evt", func(int) {})

	ls := e.Listeners("evt")
	ls[0] = nil

	if got := e.ListenerCount("evt"); got != 1 {
		t.Errorf("ListenerCount() = %d, want 1 (the returned slice must be a copy)", got)
	}
}

// TestEventNames verifies EventNames() returns every registered event name.
func TestEventNames(t *testing.T) {
	e := New[int]()

	if got := e.EventNames(); got != nil {
		t.Errorf("EventNames() = %v, want nil for an empty emitter", got)
	}

	e.On("one", func(int) {})
	e.On("two", func(int) {})

	names := e.EventNames()
	if len(names) != 2 {
		t.Fatalf("EventNames() = %v, want 2 names", names)
	}

	seen := map[EventName]bool{}
	for _, n := range names {
		seen[n] = true
	}

	if !seen["one"] || !seen["two"] {
		t.Errorf("EventNames() = %v, want one and two", names)
	}
}

// TestRemoveAllListeners verifies RemoveAllListeners() behaviour.
func TestRemoveAllListeners(t *testing.T) {
	e := New[int]()
	e.On("evt", func(int) {})
	e.On("evt", func(int) {})

	if !e.RemoveAllListeners("evt") {
		t.Error("RemoveAllListeners() = false, want true")
	}

	if got := e.ListenerCount("evt"); got != 0 {
		t.Errorf("ListenerCount = %d, want 0", got)
	}

	if e.RemoveAllListeners("evt") {
		t.Error("RemoveAllListeners() = true for an unknown event, want false")
	}
}

// TestClear verifies Clear() drops every listener but keeps maxListeners.
func TestClear(t *testing.T) {
	e := New[int]()
	e.SetMaxListeners(5)
	e.On("evt", func(int) {})

	e.Clear()

	if got := e.Len(); got != 0 {
		t.Errorf("Len() = %d, want 0", got)
	}

	if got := e.GetMaxListeners(); got != 5 {
		t.Errorf("GetMaxListeners() = %d, want 5", got)
	}
}
