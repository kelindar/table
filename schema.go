package table

import (
	column "github.com/kelindar/table/internal/schema"
)

const objectSchema = column.ObjectTag

// Schema maps field IDs to TEXT, REAL, INTEGER, BOOLEAN, DATETIME, BLOB,
// JSON, VECTOR4(n), VECTOR8(n) or VECTOR16(n).
// Type names ignore case. Use a column CHECK or shorthand such as
// "TEXT IN ('a','b')" and "INTEGER >= 0". Missing fields are allowed.
// Double a single quote inside a label to escape it.
type Schema map[string]string

// Type identifies the type accepted by a field.
type Type uint8

const (
	// TypeText accepts text values.
	TypeText = Type(column.Text)
	// TypeReal accepts numeric values.
	TypeReal = Type(column.Real)
	// TypeDateTime accepts time.Time values.
	TypeDateTime = Type(column.DateTime)
	// TypeInteger stores signed 64-bit integers.
	TypeInteger = Type(column.Integer)
	// TypeBoolean stores true and false.
	TypeBoolean = Type(column.Boolean)
	// TypeJSON stores a single JSON value.
	TypeJSON = Type(column.JSON)

	// TypeVector8 stores GGML Q8_0 blocks.
	TypeVector8 = Type(column.Vector8)
	// TypeVector16 stores IEEE binary16 components.
	TypeVector16 = Type(column.Vector16)
	// TypeVector4 stores GGML Q4_0 blocks.
	TypeVector4 = Type(column.Vector4)
	// TypeBlob stores variable-length byte strings.
	TypeBlob = Type(column.Blob)
)

type cell = column.Cell
type definition = column.Definition
type fields map[string]definition

func (s Schema) compile() (Schema, fields, error) {
	return column.Compile(s)
}

func (defs fields) hash(s Schema) uint64 {
	return column.Hash(s, defs)
}
