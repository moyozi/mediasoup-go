package smap

import "sync"

type Map[K comparable, V any] struct {
	mu   sync.RWMutex
	data map[K]V
}

func New[K comparable, V any]() *Map[K, V] {
	return &Map[K, V]{
		data: make(map[K]V),
	}
}

// ensureLocked lazily creates the underlying map, so the zero value of Map can
// be used without calling New().
func (m *Map[K, V]) ensureLocked() {
	if m.data == nil {
		m.data = make(map[K]V)
	}
}

func (m *Map[K, V]) Set(key K, value V) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()
	m.data[key] = value
}

func (m *Map[K, V]) Get(key K) (V, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	value, ok := m.data[key]
	return value, ok
}

func (m *Map[K, V]) Delete(key K) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
}

func (m *Map[K, V]) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.data)
}

func (m *Map[K, V]) Has(key K) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.data[key]
	return ok
}

func (m *Map[K, V]) Keys() []K {
	m.mu.RLock()
	defer m.mu.RUnlock()
	keys := make([]K, 0, len(m.data))
	for k := range m.data {
		keys = append(keys, k)
	}
	return keys
}

func (m *Map[K, V]) Values() []V {
	m.mu.RLock()
	defer m.mu.RUnlock()
	values := make([]V, 0, len(m.data))
	for _, v := range m.data {
		values = append(values, v)
	}
	return values
}

func (m *Map[K, V]) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data = make(map[K]V)
}

// Range calls f for every entry of the map, stopping when f returns false.
//
// The callback is invoked after the lock has been released and over a snapshot
// of the map, so f may freely read and write the map (including calling Set,
// Delete, Clear or Range again) without deadlocking.
func (m *Map[K, V]) Range(f func(key K, value V) bool) {
	m.mu.RLock()
	keys := make([]K, 0, len(m.data))
	values := make([]V, 0, len(m.data))
	for k, v := range m.data {
		keys = append(keys, k)
		values = append(values, v)
	}
	m.mu.RUnlock()

	for i, k := range keys {
		if !f(k, values[i]) {
			break
		}
	}
}

// GetOrSet 获取值，如果不存在则设置。
//
// The second return value reports whether the key was ALREADY present, as the
// sync.Map.LoadOrStore() does. Do not read it as "a value was stored".
func (m *Map[K, V]) GetOrSet(key K, value V) (V, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.ensureLocked()

	if v, ok := m.data[key]; ok {
		return v, true
	}

	m.data[key] = value
	return value, false
}

// Update 批量更新 Map
func (m *Map[K, V]) Update(other map[K]V) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()

	for k, v := range other {
		m.data[k] = v
	}
}
