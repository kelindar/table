package codec

// Fields owns a row's conflict metadata. A short slice avoids allocating a
// whole map bucket for a few stamps. Wider rows retain constant-time lookup.
type Fields struct {
	small []fieldStamp
	wide  map[string]Stamp
}

type fieldStamp struct {
	name  string
	stamp Stamp
}

const smallLimit = 8

// NewFields reserves space for n stamps. The zero value is ready to use.
func NewFields(n int) Fields {
	switch {
	case n > smallLimit:
		return Fields{wide: make(map[string]Stamp, n)}
	case n == 0:
		return Fields{}
	default:
		return Fields{small: make([]fieldStamp, 0, n)}
	}
}

// Len returns the number of stamped fields.
func (f Fields) Len() int { return len(f.small) + len(f.wide) }

// Get reports the latest stamp for name and whether the field is present.
func (f Fields) Get(name string) (Stamp, bool) {
	for i := range f.small {
		if f.small[i].name == name {
			return f.small[i].stamp, true
		}
	}
	if f.wide == nil {
		return Stamp{}, false
	}
	s, ok := f.wide[name]
	return s, ok
}

// Accepts reports whether an incoming field value would win a merge.
func (f Fields) Accepts(name string, s Stamp) bool {
	old, ok := f.Get(name)
	return !ok || s.Newer(old)
}

// Advance keeps the newest stamp for each field. Copies share storage, so
// callers must own the row before advancing any stamps.
func (f *Fields) Advance(name string, s Stamp) {
	for i := range f.small {
		if f.small[i].name == name {
			if s.Newer(f.small[i].stamp) {
				f.small[i].stamp = s
			}
			return
		}
	}
	switch {
	case f.wide != nil:
		if old, ok := f.wide[name]; ok && !s.Newer(old) {
			return
		}
	case len(f.small) < smallLimit:
		f.small = append(f.small, fieldStamp{name, s})
		return
	default:
		f.wide = make(map[string]Stamp, smallLimit+1)
		for _, field := range f.small {
			f.wide[field.name] = field.stamp
		}
		f.small = nil
	}
	f.wide[name] = s
}

// All yields each field and its stamp in unspecified order.
func (f Fields) All(yield func(string, Stamp) bool) {
	if f.wide != nil {
		for name, s := range f.wide {
			if !yield(name, s) {
				return
			}
		}
		return
	}
	for _, field := range f.small {
		if !yield(field.name, field.stamp) {
			return
		}
	}
}
