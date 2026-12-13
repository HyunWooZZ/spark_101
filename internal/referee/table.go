// Package referee compares what a learner's program wrote with the ledger.
package referee

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// Want is the expected content of a table: for each key (key columns joined
// by "|"), the expected integer value columns.
type Want map[string][]int64

// Diff is how a table differs from Want.
type Diff struct {
	Missing, Extra, Wrong int
	// Examples describe a few differences, for the learner.
	Examples []string
}

func (d Diff) Rows() int { return d.Missing + d.Extra + d.Wrong }

const maxExamples = 5

// Compare reads keys and values columns from at and compares every row
// with want. Duplicate keys in the table count as extra rows.
func Compare(at arrow.Table, keys, values []string, want Want) (Diff, error) {
	var d Diff
	cols := map[string][]string{}
	nums := map[string][]int64{}
	for _, k := range keys {
		v, err := stringColumn(at, k)
		if err != nil {
			return d, err
		}
		cols[k] = v
	}
	for _, c := range values {
		v, err := intColumn(at, c)
		if err != nil {
			return d, err
		}
		nums[c] = v
	}
	seen := map[string]bool{}
	for i := 0; i < int(at.NumRows()); i++ {
		parts := make([]string, len(keys))
		for j, k := range keys {
			parts[j] = cols[k][i]
		}
		key := strings.Join(parts, "|")
		exp, ok := want[key]
		switch {
		case !ok:
			d.Extra++
			d.example("unexpected row %s", key)
		case seen[key]:
			d.Extra++
			d.example("row %s appears more than once", key)
		default:
			got := make([]int64, len(values))
			for j, c := range values {
				got[j] = nums[c][i]
			}
			if !slices.Equal(got, exp) {
				d.Wrong++
				d.example("%s: got %s, want %s", key, pairs(values, got), pairs(values, exp))
			}
		}
		seen[key] = true
	}
	var missing []string
	for key := range want {
		if !seen[key] {
			missing = append(missing, key)
		}
	}
	slices.Sort(missing)
	d.Missing = len(missing)
	for _, key := range missing {
		d.example("missing row %s", key)
	}
	return d, nil
}

func (d *Diff) example(format string, a ...any) {
	if len(d.Examples) < maxExamples {
		d.Examples = append(d.Examples, fmt.Sprintf(format, a...))
	}
}

func pairs(names []string, v []int64) string {
	parts := make([]string, len(names))
	for i, n := range names {
		parts[i] = fmt.Sprintf("%s=%d", n, v[i])
	}
	return strings.Join(parts, " ")
}

func column(at arrow.Table, name string) (*arrow.Column, error) {
	idx := at.Schema().FieldIndices(name)
	if len(idx) == 0 {
		var have []string
		for _, f := range at.Schema().Fields() {
			have = append(have, f.Name)
		}
		return nil, fmt.Errorf("the table has no column %q (it has %s)", name, strings.Join(have, ", "))
	}
	return at.Column(idx[0]), nil
}

// stringColumn reads a key column as text: strings as they are, dates as
// YYYY-MM-DD, integers in decimal.
func stringColumn(at arrow.Table, name string) ([]string, error) {
	col, err := column(at, name)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, chunk := range col.Data().Chunks() {
		for i := 0; i < chunk.Len(); i++ {
			if chunk.IsNull(i) {
				out = append(out, "null")
				continue
			}
			switch c := chunk.(type) {
			case *array.String:
				out = append(out, c.Value(i))
			case *array.LargeString:
				out = append(out, c.Value(i))
			case *array.Date32:
				out = append(out, c.Value(i).ToTime().Format("2006-01-02"))
			case *array.Timestamp:
				unit := c.DataType().(*arrow.TimestampType).Unit
				out = append(out, c.Value(i).ToTime(unit).UTC().Format(time.RFC3339Nano))
			case *array.Int32:
				out = append(out, fmt.Sprint(c.Value(i)))
			case *array.Int64:
				out = append(out, fmt.Sprint(c.Value(i)))
			default:
				return nil, fmt.Errorf("column %s is %s; a key must be text, a date, or an integer", name, chunk.DataType())
			}
		}
	}
	return out, nil
}

// intColumn reads a value column as integers; nulls read as 0, and
// fractional numbers are an error (amounts are in cents).
func intColumn(at arrow.Table, name string) ([]int64, error) {
	col, err := column(at, name)
	if err != nil {
		return nil, err
	}
	var out []int64
	for _, chunk := range col.Data().Chunks() {
		for i := 0; i < chunk.Len(); i++ {
			if chunk.IsNull(i) {
				out = append(out, 0)
				continue
			}
			switch c := chunk.(type) {
			case *array.Int64:
				out = append(out, c.Value(i))
			case *array.Int32:
				out = append(out, int64(c.Value(i)))
			case *array.Float64:
				v := c.Value(i)
				if v != math.Trunc(v) {
					return nil, fmt.Errorf("column %s has %v; amounts are whole cents", name, v)
				}
				out = append(out, int64(v))
			case *array.Decimal128:
				scale := c.DataType().(*arrow.Decimal128Type).Scale
				v := c.Value(i).ToFloat64(scale)
				if v != math.Trunc(v) {
					return nil, fmt.Errorf("column %s has %v; amounts are whole cents", name, v)
				}
				out = append(out, int64(v))
			default:
				return nil, fmt.Errorf("column %s is %s; want an integer", name, chunk.DataType())
			}
		}
	}
	return out, nil
}
