// Package function builds immutable catalogs of SQL functions. Scalar and
// aggregate implementations use different handler types and share metadata.
package function

import (
	"iter"
	"strings"
)

type Signature struct {
	Name, Args, Returns string
}

type Registry[T any] struct {
	byName     map[string]*T
	signatures []Signature
}

// Add is for package initialization. Each entry supplies both its SQL
// signature and its implementation. After construction use only Lookup and All.
func (r *Registry[T]) Add(name, args, returns string, handler T) {
	if r.byName == nil {
		r.byName = make(map[string]*T)
	}
	if name == "" || strings.ToLower(name) != name || r.byName[name] != nil {
		panic("invalid or duplicate SQL function: " + name)
	}
	r.byName[name] = &handler
	r.signatures = append(r.signatures, Signature{name, args, returns})
}

func (r *Registry[T]) Lookup(name string) *T { return r.byName[strings.ToLower(name)] }

func (r *Registry[T]) All() iter.Seq[Signature] {
	return func(yield func(Signature) bool) {
		for _, s := range r.signatures {
			if !yield(s) {
				return
			}
		}
	}
}
