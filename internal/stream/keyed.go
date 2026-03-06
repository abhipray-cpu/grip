package stream

import (
	"context"
	"sync"
)

type KeyedFIFOOrdering struct {
	mu       sync.Mutex
	perKey   map[string]*FIFOOrdering
	capacity int
	closed   bool
}

func NewKeyedFIFOOrdering(capacity int) *KeyedFIFOOrdering {
	return &KeyedFIFOOrdering{
		perKey:   make(map[string]*FIFOOrdering),
		capacity: capacity,
	}
}

func (k *KeyedFIFOOrdering) Wait(
	ctx context.Context,
	key string,
) (ReleaseFunc, error) {

	if key == "" {
		return nil, ErrInvalidKey
	}

	k.mu.Lock()
	if k.closed {
		k.mu.Unlock()
		return nil, ErrOrderingClosed
	}

	o, ok := k.perKey[key]
	if !ok {
		o = NewFIFOOrdering(k.capacity)
		k.perKey[key] = o
	}
	k.mu.Unlock()

	return o.Wait(ctx)
}

func (k *KeyedFIFOOrdering) Close() {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.closed {
		return
	}
	k.closed = true

	for _, o := range k.perKey {
		o.Close()
	}
}
