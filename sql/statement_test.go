package sql_test

import (
	"database/sql"
	"database/sql/driver"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func collectRows(t *testing.T, rows *sql.Rows) []map[string]any {
	t.Helper()
	defer rows.Close()
	columns, err := rows.Columns()
	require.NoError(t, err)
	var got []map[string]any
	for rows.Next() {
		vals := make([]any, len(columns))
		dest := make([]any, len(columns))
		for i := range vals {
			dest[i] = &vals[i]
		}
		require.NoError(t, rows.Scan(dest...))
		row := map[string]any{}
		for i, key := range columns {
			v := vals[i]
			if n, ok := v.(int64); ok {
				v = float64(n)
			}
			row[key] = v
		}
		got = append(got, row)
	}
	require.NoError(t, rows.Err())
	return got
}

func TestScanTypes(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE facts (active BOOLEAN, created DATETIME, data BLOB, meta JSON, vec VECTOR16(2))")
	require.NoError(t, err)
	const textType = "TEXT"
	for _, tc := range []struct {
		query, name string
		scan        reflect.Type
	}{
		{"SELECT active FROM facts", "BOOLEAN", reflect.TypeFor[bool]()},
		{"SELECT created FROM facts", "DATETIME", reflect.TypeFor[time.Time]()},
		{"SELECT data FROM facts", "BLOB", reflect.TypeFor[[]byte]()},
		{"SELECT meta FROM facts", "JSON", reflect.TypeFor[[]byte]()},
		{"SELECT vec FROM facts", "VECTOR", reflect.TypeFor[[]byte]()},
		{"SHOW TABLES", textType, reflect.TypeFor[string]()},
		{"SELECT NULL", "", reflect.TypeFor[any]()},
	} {
		t.Run(tc.query, func(t *testing.T) {
			rows, err := db.Query(tc.query)
			require.NoError(t, err)
			defer func() { assert.NoError(t, rows.Close()) }()
			cols, err := rows.ColumnTypes()
			require.NoError(t, err)
			require.Len(t, cols, 1)
			assert.Equal(t, tc.name, cols[0].DatabaseTypeName())
			assert.Equal(t, tc.scan, cols[0].ScanType())
			if tc.query == "SHOW TABLES" {
				_, known := cols[0].Nullable()
				assert.False(t, known)
			}
		})
	}
}

// A caller may scan the same row twice, retain a value in any, or
// change the destination type between calls to Next.
func TestIndexedScan(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE samples(n INTEGER, payload BLOB)")
	execSQL(t, db, "INSERT INTO samples(n,payload) VALUES(?,?),(?,?),(?,?)", int64(1<<53+1), []byte("a"), int64(1<<53+2), []byte{}, int64(1<<53+3), []byte("c"))
	execSQL(t, db, "INSERT INTO samples(payload) VALUES(?)", []byte("d"))
	const query = "SELECT n FROM samples ORDER BY n NULLS LAST LIMIT 4"
	for range 3 {
		rows := querySQL(t, db, query)
		require.True(t, rows.Next())
		var n int64
		require.NoError(t, rows.Scan(&n))
		require.Equal(t, int64(1<<53+1), n)
		var saved any
		require.NoError(t, rows.Scan(&saved))
		require.True(t, rows.Next())
		var text string
		require.NoError(t, rows.Scan(&text))
		require.Equal(t, "9007199254740994", text)
		require.True(t, rows.Next())
		require.NoError(t, rows.Scan(&n))
		require.Equal(t, int64(1<<53+3), n)
		require.True(t, rows.Next())
		var nullable sql.NullInt64
		require.NoError(t, rows.Scan(&nullable))
		require.False(t, nullable.Valid)
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		require.Equal(t, int64(1<<53+1), saved)
	}
}

func TestTrialGroups(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE trials(arm INTEGER,bucket INTEGER,n INTEGER)")
	const large = int64(1<<53 + 1)
	execSQL(t, db, "INSERT INTO trials(arm,bucket,n) VALUES(?,0,2),(?,0,4),(?,0,5),(?,1,7)", large, large, large-1, large)
	execSQL(t, db, "INSERT INTO trials(arm,n) VALUES(?,6)", large)
	const q = "SELECT arm,bucket,count(*),sum(n),avg(n) FILTER(WHERE n>?) FROM trials GROUP BY arm,bucket ORDER BY arm,bucket"
	for _, cut := range []int64{1, 3, 1} {
		avg := 3.0
		if cut == 3 {
			avg = 4
		}
		rows := querySQL(t, db, q, cut)
		for _, want := range [][5]any{
			{large - 1, int64(0), int64(1), int64(5), float64(5)},
			{large, nil, int64(1), int64(6), float64(6)},
			{large, int64(0), int64(2), int64(6), avg},
			{large, int64(1), int64(1), int64(7), float64(7)},
		} {
			require.True(t, rows.Next())
			var got [5]any
			require.NoError(t, rows.Scan(&got[0], &got[1], &got[2], &got[3], &got[4]))
			assert.Equal(t, want, got)
		}
		assert.False(t, rows.Next())
		require.NoError(t, rows.Err())
	}
}

func TestBatchGroups(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE batches(k INTEGER,n INTEGER)")
	stmt := prepareSQL(t, db, "SELECT k,count(*),sum(n),avg(n) FILTER(WHERE n>1) FROM batches GROUP BY k")
	defer func() { require.NoError(t, stmt.Close()) }()
	total := 0
	for _, n := range []int{63, 1, 1, 63, 1} {
		execSQL(t, db, "INSERT INTO batches(k,n) VALUES "+strings.TrimSuffix(strings.Repeat("(1,2),", n), ","))
		total += n
		var key, count, sum int
		var avg float64
		require.NoError(t, stmt.QueryRow().Scan(&key, &count, &sum, &avg))
		require.Equal(t, 1, key)
		require.Equal(t, total, count)
		require.Equal(t, 2*total, sum)
		require.Equal(t, 2.0, avg)
	}
}

func TestIntegerLayout(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE readings(a INTEGER,b INTEGER,n INTEGER)")
	execSQL(t, db, "INSERT INTO readings(a,b,n) VALUES(1,2,3),(1,3,9)")
	execSQL(t, db, "INSERT INTO readings(n,b,a) VALUES(5,2,1),(7,3,1)")
	execSQL(t, db, "INSERT INTO readings(a,b) VALUES(1,2)")
	execSQL(t, db, "INSERT INTO readings(a,n) VALUES(1,11)")
	const q = "SELECT a,b,count(*),sum(n),avg(n) FILTER(WHERE n>4) FROM readings GROUP BY a,b ORDER BY b"
	for range 2 {
		rows := querySQL(t, db, q)
		for _, want := range [][5]any{{int64(1), nil, int64(1), int64(11), 11.0}, {int64(1), int64(2), int64(3), int64(8), 5.0}, {int64(1), int64(3), int64(2), int64(16), 8.0}} {
			var got [5]any
			require.True(t, rows.Next())
			require.NoError(t, rows.Scan(&got[0], &got[1], &got[2], &got[3], &got[4]))
			require.Equal(t, want, got)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
	}
}

// A driver consumer can use Next even when the cursor also supports ScanColumn.
func TestStatementRows(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE points(n INTEGER)")
	execSQL(t, db, "INSERT INTO points(n) VALUES (42)")
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer func() { assert.NoError(t, conn.Close()) }()
	err = conn.Raw(func(raw any) error {
		c, ok := raw.(driver.Conn)
		require.True(t, ok)
		stmt, err := c.Prepare("SELECT n FROM points WHERE n>?")
		require.NoError(t, err)
		query, ok := stmt.(driver.StmtQueryContext)
		require.True(t, ok)
		dest := make([]driver.Value, 1)
		for range 2 {
			rows, err := query.QueryContext(t.Context(), []driver.NamedValue{{Ordinal: 1, Value: int64(40)}})
			require.NoError(t, err)
			require.NoError(t, rows.Next(dest))
			require.NoError(t, rows.Close())
			require.Equal(t, int64(42), dest[0])
		}
		return stmt.Close()
	})
	require.NoError(t, err)
}
