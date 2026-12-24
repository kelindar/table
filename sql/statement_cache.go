package sql

import (
	"fmt"
	"strings"
	"sync"

	engine "github.com/kelindar/table/internal/sql"
)

// A small FIFO shared by the pool. Never hold the lock while parsing or
// executing. Active rows keep their own statement reference after eviction.
type statementCache struct {
	sync.RWMutex
	byText map[string]*stmt
	keys   [32]string
	next   int
}

func (c *connector) statement(query string) (*stmt, error) {
	o := c.engine.Options
	if n := o.MaxStatementBytes; n > 0 && len(query) > n {
		return nil, engine.Failure("limit", fmt.Errorf("statement exceeds %d bytes", n))
	}
	cache := &c.cache
	cache.RLock()
	cached := cache.byText[query]
	cache.RUnlock()
	if cached != nil {
		return cached, nil
	}
	keep := len(query) <= 4096
	if keep {
		query = strings.Clone(query)
	}
	p, err := engine.Parse(query)
	if err != nil {
		return nil, engine.Failure("syntax", err)
	}
	if err = p.CheckDepth(o.MaxExpressionDepth); err != nil {
		return nil, engine.Failure("limit", err)
	}
	p.Prepare()
	s := &stmt{engine: c.engine, sql: p, inputs: p.NumInput(query)}
	if !keep {
		return s, nil
	}
	cache.Lock()
	defer cache.Unlock()
	if cache.byText == nil {
		cache.byText = make(map[string]*stmt)
	}
	if existing := cache.byText[query]; existing != nil {
		return existing, nil
	}
	delete(cache.byText, cache.keys[cache.next])
	cache.keys[cache.next] = query
	cache.next = (cache.next + 1) % len(cache.keys)
	cache.byText[query] = s
	return s, nil
}
