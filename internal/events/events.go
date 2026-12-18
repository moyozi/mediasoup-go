// Package events provides simple EventEmmiter support for Go Programming Language
package events

import (
	"context"
	"log"
	"log/slog"
	"sync"
	"sync/atomic"
)

const (
	DefaultMaxListeners = 0
	EnableWarning       = false
)

type (
	EventName       string
	Listener[T any] func(arg T)
	Events[T any]   map[EventName][]Listener[T]
)

type EventEmmiter[T any] interface {
	AddListener(EventName, ...Listener[T])
	Emit(EventName, T)
	EventNames() []EventName
	GetMaxListeners() int
	ListenerCount(EventName) int
	Listeners(EventName) []Listener[T]
	On(EventName, ...Listener[T])
	Once(EventName, ...Listener[T])
	RemoveAllListeners(EventName) bool
	RemoveListener(EventName, Listener[T]) bool
	Clear()
	SetMaxListeners(int)
	Len() int
}

func (e Events[T]) CopyTo(emmiter EventEmmiter[T]) {
	for evt, listeners := range e {
		if len(listeners) > 0 {
			emmiter.AddListener(evt, listeners...)
		}
	}
}

func New[T any]() EventEmmiter[T] {
	return &emmiter[T]{
		maxListeners: DefaultMaxListeners,
		evtListeners: map[EventName][]listenerEntry[T]{},
	}
}

var _ EventEmmiter[any] = &emmiter[any]{}

// listenerEntry is one registered listener. Entries are immutable except for
// fired (atomic), and the slice holding them is copy-on-write, so Emit can
// iterate the snapshot without cloning or holding the lock.
type listenerEntry[T any] struct {
	id       uint64
	identity uintptr
	fn       Listener[T]
	// fired is non-nil only for Once listeners. Keeping it behind a pointer
	// avoids copying atomic.Bool when slices are copied on write.
	fired *atomic.Bool
}

type emmiter[T any] struct {
	maxListeners int
	evtListeners map[EventName][]listenerEntry[T]
	nextID       uint64
	mu           sync.RWMutex
}

func (e *emmiter[T]) add(evt EventName, once bool, listeners ...Listener[T]) {
	if len(listeners) == 0 {
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.evtListeners == nil {
		e.evtListeners = map[EventName][]listenerEntry[T]{}
	}

	existing := e.evtListeners[evt]
	available := len(listeners)
	if e.maxListeners > 0 {
		remaining := e.maxListeners - len(existing)
		if remaining <= 0 {
			if EnableWarning {
				log.Printf(
					"(events) warning: possible EventEmitter memory leak detected. %d listeners added. Use emitter.SetMaxListeners(n int) to increase limit.",
					len(listeners),
				)
			}
			return
		}
		if available > remaining {
			if EnableWarning {
				log.Printf(
					"(events) warning: possible EventEmitter memory leak detected. %d listeners added. Use emitter.SetMaxListeners(n int) to increase limit.",
					len(listeners),
				)
			}
			available = remaining
		}
	}

	entries := make([]listenerEntry[T], len(existing), len(existing)+available)
	copy(entries, existing)
	added := 0
	for _, listener := range listeners {
		if listener == nil || added >= available {
			continue
		}

		var fired *atomic.Bool
		if once {
			fired = new(atomic.Bool)
		}
		entries = append(entries, listenerEntry[T]{
			id:       e.nextID,
			identity: listenerIdentity(listener),
			fn:       listener,
			fired:    fired,
		})
		e.nextID++
		added++
	}
	if added > 0 {
		e.evtListeners[evt] = entries
	}
}

func (e *emmiter[T]) AddListener(evt EventName, listener ...Listener[T]) {
	e.add(evt, false, listener...)
}

func (e *emmiter[T]) Emit(evt EventName, data T) {
	// Emit() runs for every single event of the library, so the log arguments
	// are only built when debug level is really enabled.
	if logger := slog.Default(); logger.Enabled(context.Background(), slog.LevelDebug) {
		logger.Debug("emit", slog.String("event", string(evt)), slog.Any("value", data))
	}

	e.mu.RLock()
	if e.evtListeners == nil {
		e.mu.RUnlock()
		return
	}
	listeners := e.evtListeners[evt]
	e.mu.RUnlock()

	// The slice is copy-on-write and entries are not mutated in place (apart
	// from the atomic fired flag), so no clone is needed here.
	for _, entry := range listeners {
		if entry.fn == nil {
			continue
		}
		if entry.fired != nil && !entry.fired.CompareAndSwap(false, true) {
			continue
		}

		emitToListener(evt, entry.fn, data)

		if entry.fired != nil {
			e.removeByID(evt, entry.id)
		}
	}
}

// emitToListener calls the given listener, recovering from any panic so a
// failing listener neither aborts the remaining ones nor the emitter caller.
// It mirrors the Node.js safeEmit() behaviour.
func emitToListener[T any](evt EventName, listener Listener[T], data T) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error(
				"event listener threw an error",
				slog.String("eventName", string(evt)),
				slog.Any("error", r),
			)
		}
	}()

	listener(data)
}

func (e *emmiter[T]) EventNames() []EventName {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if len(e.evtListeners) == 0 {
		return nil
	}

	names := make([]EventName, 0, len(e.evtListeners))
	for k := range e.evtListeners {
		names = append(names, k)
	}

	return names
}

func (e *emmiter[T]) GetMaxListeners() int {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.maxListeners
}

func (e *emmiter[T]) ListenerCount(evt EventName) (count int) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	for _, entry := range e.evtListeners[evt] {
		if entry.fn != nil && !(entry.fired != nil && entry.fired.Load()) {
			count++
		}
	}

	return count
}

func (e *emmiter[T]) Listeners(evt EventName) []Listener[T] {
	e.mu.RLock()
	defer e.mu.RUnlock()

	entries := e.evtListeners[evt]
	if len(entries) == 0 {
		return nil
	}

	var listeners []Listener[T]
	for _, entry := range entries {
		if entry.fn == nil || (entry.fired != nil && entry.fired.Load()) {
			continue
		}

		listeners = append(listeners, entry.fn)
	}

	return listeners
}

func (e *emmiter[T]) On(evt EventName, listener ...Listener[T]) {
	e.AddListener(evt, listener...)
}

func (e *emmiter[T]) Once(evt EventName, listener ...Listener[T]) {
	e.add(evt, true, listener...)
}

func (e *emmiter[T]) RemoveAllListeners(evt EventName) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.evtListeners == nil {
		return false
	}

	if listeners, ok := e.evtListeners[evt]; ok {
		count := 0
		for _, entry := range listeners {
			if entry.fn != nil {
				count++
			}
		}
		delete(e.evtListeners, evt)
		return count > 0
	}

	return false
}

func (e *emmiter[T]) removeByID(evt EventName, id uint64) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	listeners := e.evtListeners[evt]
	for idx, entry := range listeners {
		if entry.id != id {
			continue
		}
		if len(listeners) <= 1 {
			delete(e.evtListeners, evt)
			return true
		}
		next := make([]listenerEntry[T], 0, len(listeners)-1)
		next = append(next, listeners[:idx]...)
		next = append(next, listeners[idx+1:]...)
		e.evtListeners[evt] = next
		return true
	}

	return false
}

func (e *emmiter[T]) RemoveListener(evt EventName, listener Listener[T]) bool {
	if listener == nil {
		return false
	}

	wanted := listenerIdentity(listener)

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.evtListeners == nil {
		return false
	}

	listeners := e.evtListeners[evt]
	idx := -1
	for i, item := range listeners {
		if item.fn == nil {
			continue
		}
		if item.identity == wanted {
			idx = i
			break
		}
	}

	if idx < 0 {
		return false
	}

	if len(listeners) <= 1 {
		delete(e.evtListeners, evt)
		return true
	}

	next := make([]listenerEntry[T], 0, len(listeners)-1)
	next = append(next, listeners[:idx]...)
	next = append(next, listeners[idx+1:]...)
	e.evtListeners[evt] = next

	return true
}

func (e *emmiter[T]) Clear() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.evtListeners = map[EventName][]listenerEntry[T]{}
}

func (e *emmiter[T]) SetMaxListeners(n int) {
	if n < 0 {
		if EnableWarning {
			log.Printf("(events) warning: MaxListeners must be positive number, tried to set: %d", n)
		}

		// A negative limit is meaningless and would make make() panic in
		// AddListener(), so it is never stored.
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	e.maxListeners = n
}

func (e *emmiter[T]) Len() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.evtListeners == nil {
		return 0
	}
	return len(e.evtListeners)
}
