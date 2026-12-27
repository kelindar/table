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

// Bound pools share prepared plans. Each execution checks its schema
// before reusing readers and never shares a cursor with another query.
var boundPlans statementCache

func (c *connector) statement(query string) (*stmt, error) {
	o := c.engine.Options
	if n := o.MaxStatementBytes; n > 0 && len(query) > n {
		return nil, engine.Failure("limit", fmt.Errorf("statement exceeds %d bytes", n))
	}
	cache := &c.cache
	if cached := cache.get(query); cached != nil {
		return cached, nil
	}
	keep := len(query) <= 4096
	if keep {
		query = strings.Clone(query)
	}
	var p engine.Statement
	var err error
	if keep && c.engine.Bound != nil {
		p, err = boundPlans.plan(query)
	} else {
		p, err = engine.Parse(query)
	}
	if err != nil {
		return nil, engine.Failure("syntax", err)
	}
	if err = p.CheckDepth(o.MaxExpressionDepth); err != nil {
		return nil, engine.Failure("limit", err)
	}
	if !keep || c.engine.Bound == nil {
		p.Prepare()
	}
	s := &stmt{engine: c.engine, sql: p}
	if !keep {
		return s, nil
	}
	return cache.put(query, s), nil
}

func (cache *statementCache) plan(query string) (engine.Statement, error) {
	if s := cache.get(query); s != nil {
		return s.sql, nil
	}
	p, err := engine.Parse(query)
	if err != nil {
		return p, err
	}
	p.Prepare()
	return cache.put(query, &stmt{sql: p}).sql, nil
}

func (cache *statementCache) get(query string) *stmt {
	cache.RLock()
	defer cache.RUnlock()
	return cache.byText[query]
}

func (cache *statementCache) put(query string, s *stmt) *stmt {
	cache.Lock()
	defer cache.Unlock()
	if cache.byText == nil {
		cache.byText = make(map[string]*stmt)
	}
	if existing := cache.byText[query]; existing != nil {
		return existing
	}
	delete(cache.byText, cache.keys[cache.next])
	cache.keys[cache.next] = query
	cache.next = (cache.next + 1) % len(cache.keys)
	cache.byText[query] = s
	return s
}
