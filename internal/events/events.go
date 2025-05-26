// Package events provides simple EventEmmiter support for Go Programming Language
package events

import (
	"context"
	"log"
	"log/slog"
	"slices"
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
	return &emmiter[T]{maxListeners: DefaultMaxListeners, evtListeners: Events[T]{}}
}

var _ EventEmmiter[any] = &emmiter[any]{}

type emmiter[T any] struct {
	maxListeners int
	evtListeners Events[T]
	mu           sync.RWMutex
}

func (e *emmiter[T]) AddListener(evt EventName, listener ...Listener[T]) {
	if len(listener) == 0 {
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.evtListeners == nil {
		e.evtListeners = Events[T]{}
	}

	listeners := e.evtListeners[evt]

	if e.maxListeners > 0 && e.listenerCount(listeners) >= e.maxListeners {
		if EnableWarning {
			log.Printf(`(events) warning: possible EventEmitter memory '
                    leak detected. %d listeners added. '
                    Use emitter.SetMaxListeners(n int) to increase limit.`, len(listeners))
		}
		return
	}

	// The capacity (not the length) is seeded with maxListeners, so the initial
	// slice holds no nil placeholder entries.
	if listeners == nil && e.maxListeners > 0 {
		listeners = make([]Listener[T], 0, e.maxListeners)
	}

	e.evtListeners[evt] = append(listeners, listener...)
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
		return // has no listeners to emit/speak yet
	}
	listeners := e.evtListeners[evt]
	list := slices.Clone(listeners)
	e.mu.RUnlock()
	// prevent deadlock caused by two level lock
	for _, l := range list {
		if l == nil {
			continue
		}

		emitToListener(evt, l, data)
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

	// Do not call e.Len() here: it takes the read lock again.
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
	evtListeners := e.evtListeners[evt]

	return e.listenerCount(evtListeners)
}

func (e *emmiter[T]) listenerCount(evtListeners []Listener[T]) (count int) {
	for _, l := range evtListeners {
		if l == nil {
			continue
		}
		count++
	}

	return
}

func (e *emmiter[T]) Listeners(evt EventName) []Listener[T] {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.evtListeners == nil {
		return nil
	}
	var listeners []Listener[T]
	if evtListeners := e.evtListeners[evt]; evtListeners != nil {
		// do not pass any inactive/removed listeners(nil)
		for _, l := range evtListeners {
			if l == nil {
				continue
			}

			listeners = append(listeners, l)
		}

		if len(listeners) > 0 {
			return listeners
		}
	}

	return nil
}

func (e *emmiter[T]) On(evt EventName, listener ...Listener[T]) {
	e.AddListener(evt, listener...)
}

type oneTimelistener[T any] struct {
	evt        EventName
	emitter    *emmiter[T]
	listener   Listener[T]
	fired      int32
	executeRef Listener[T]
}

func (l *oneTimelistener[T]) execute(vals T) {
	if !atomic.CompareAndSwapInt32(&l.fired, 0, 1) {
		return
	}

	// Remove the listener before running it (synchronously), so it is already
	// gone when Emit() returns and no goroutine is left behind to race with a
	// later registration.
	// Note: Emit() iterates over a snapshot taken while holding the read lock
	// and without it, so mutating the listeners here does not deadlock.
	l.emitter.RemoveListener(l.evt, l.executeRef)

	l.listener(vals)
}

func (e *emmiter[T]) Once(evt EventName, listener ...Listener[T]) {
	if len(listener) == 0 {
		return
	}

	var modifiedListeners []Listener[T]

	for _, listener := range listener {
		oneTime := &oneTimelistener[T]{
			evt:      evt,
			emitter:  e,
			listener: listener,
		}
		oneTime.executeRef = oneTime.execute
		modifiedListeners = append(modifiedListeners, oneTime.executeRef)
	}
	e.AddListener(evt, modifiedListeners...)
}

func (e *emmiter[T]) RemoveAllListeners(evt EventName) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.evtListeners == nil {
		return false // has nothing to remove
	}

	if listeners, ok := e.evtListeners[evt]; ok {
		count := e.listenerCount(listeners)
		delete(e.evtListeners, evt)
		return count > 0
	}

	return false
}

func (e *emmiter[T]) RemoveListener(evt EventName, listener Listener[T]) bool {
	if listener == nil {
		return false
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.evtListeners == nil {
		return false
	}

	listeners := e.evtListeners[evt]

	if listeners == nil {
		return false
	}

	idx := -1
	wanted := listenerIdentity(listener)

	for index, item := range listeners {
		// Skip the empty slots AddListener() may leave behind.
		if item == nil {
			continue
		}

		if listenerIdentity(item) == wanted {
			idx = index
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

	// Remove the entry without leaving a hole, so the max listeners accounting
	// keeps working.
	modifiedListeners := make([]Listener[T], 0, len(listeners)-1)
	modifiedListeners = append(modifiedListeners, listeners[:idx]...)
	modifiedListeners = append(modifiedListeners, listeners[idx+1:]...)

	e.evtListeners[evt] = modifiedListeners

	return true
}

func (e *emmiter[T]) Clear() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.evtListeners = Events[T]{}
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
