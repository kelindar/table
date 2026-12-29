package sql

import (
	"fmt"
	"strings"
	"sync"

	engine "github.com/kelindar/table/internal/sql"
)

// Depth validation walks and rewrites AST pointers. Validate before sharing
// a plan and only reuse it for pools with the same limit.
type planKey struct {
	query string
	depth int
}

type prepared struct {
	query string
	sql   engine.Statement
}

var sharedPlans statementCache[planKey, prepared]

func (c *connector) statement(query string) (*stmt, error) {
	o := &c.engine.Options
	if n := o.MaxStatementBytes; n > 0 && len(query) > n {
		return nil, engine.Failure("limit", fmt.Errorf("statement exceeds %d bytes", n))
	}
	if cached := c.cache.get(query); cached != nil {
		return cached, nil
	}
	key := planKey{query, max(0, o.MaxExpressionDepth)}
	keep := len(query) <= 4096
	if keep {
		if plan := sharedPlans.get(key); plan != nil {
			return c.cache.put(plan.query, &stmt{c.engine, plan}), nil
		}
		key.query = strings.Clone(query)
	}
	p, err := engine.Parse(key.query)
	if err != nil {
		return nil, engine.Failure("syntax", err)
	}
	if err := p.CheckDepth(key.depth); err != nil {
		return nil, engine.Failure("limit", err)
	}
	p.Prepare()
	plan := &prepared{sql: p}
	if !keep {
		return &stmt{c.engine, plan}, nil
	}
	plan.query = key.query
	plan = sharedPlans.put(key, plan)
	return c.cache.put(plan.query, &stmt{c.engine, plan}), nil
}

// Both caches evict in FIFO order. Active rows retain their own references.
type statementCache[K comparable, V any] struct {
	sync.RWMutex
	entries map[K]*V
	keys    [32]K
	next    int
}

func (cache *statementCache[K, V]) get(key K) *V {
	cache.RLock()
	defer cache.RUnlock()
	return cache.entries[key]
}

func (cache *statementCache[K, V]) put(key K, s *V) *V {
	cache.Lock()
	defer cache.Unlock()
	if cache.entries == nil {
		cache.entries = make(map[K]*V)
	}
	if existing := cache.entries[key]; existing != nil {
		return existing
	}
	delete(cache.entries, cache.keys[cache.next])
	cache.keys[cache.next] = key
	cache.next = (cache.next + 1) % len(cache.keys)
	cache.entries[key] = s
	return s
}
