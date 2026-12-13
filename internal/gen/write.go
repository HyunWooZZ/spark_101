package gen

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"

	"spark101/internal/lake"
)

// EventsTable is where the studio's raw events land, and PlayersTable the
// player dimension (one row per player).
const (
	EventsTable  = "bronze.events"
	PlayersTable = "bronze.players"
)

// specProp is the table property holding the hash of the spec that wrote it.
const specProp = "quest.gen.spec"

// flushDays is how many days go into one commit. Fewer commits are faster;
// levels about small files ask for more through their own spec later.
const flushDays = 10

var eventsSchema = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "event_id", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 2, Name: "player_id", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 3, Name: "event_type", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 4, Name: "event_time", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	iceberg.NestedField{ID: 5, Name: "amount_cents", Type: iceberg.PrimitiveTypes.Int64},
	iceberg.NestedField{ID: 6, Name: "item_id", Type: iceberg.PrimitiveTypes.String},
	iceberg.NestedField{ID: 7, Name: "country", Type: iceberg.PrimitiveTypes.String, Required: true},
)

var playersSchema = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "player_id", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 2, Name: "tier", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 3, Name: "country", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 4, Name: "signup_day", Type: iceberg.PrimitiveTypes.Date, Required: true},
)

var playersArrow = arrow.NewSchema([]arrow.Field{
	{Name: "player_id", Type: arrow.BinaryTypes.String},
	{Name: "tier", Type: arrow.BinaryTypes.String},
	{Name: "country", Type: arrow.BinaryTypes.String},
	{Name: "signup_day", Type: arrow.FixedWidthTypes.Date32},
}, nil)

var arrowSchema = arrow.NewSchema([]arrow.Field{
	{Name: "event_id", Type: arrow.BinaryTypes.String},
	{Name: "player_id", Type: arrow.BinaryTypes.String},
	{Name: "event_type", Type: arrow.BinaryTypes.String},
	{Name: "event_time", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
	{Name: "amount_cents", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	{Name: "item_id", Type: arrow.BinaryTypes.String, Nullable: true},
	{Name: "country", Type: arrow.BinaryTypes.String},
}, nil)

// Ensure makes sure EventsTable and PlayersTable hold exactly the rows spec
// produces, and feeds every day's events to the answers. When the tables
// were already written from the same spec, nothing is written: the events
// are generated again in memory only, which takes a fraction of the time.
func Ensure(ctx context.Context, cat *rest.Catalog, spec Spec, answers ...func(time.Time, []Event)) (wrote bool, err error) {
	hash := spec.Hash()
	current := true
	for _, name := range []string{EventsTable, PlayersTable} {
		tbl, err := lake.Load(ctx, cat, name)
		if err != nil && err != lake.ErrNoTable {
			return false, err
		}
		current = current && err == nil && tbl.Properties()[specProp] == hash
	}
	if current {
		return false, Generate(spec, func(date time.Time, events []Event) error {
			for _, a := range answers {
				a(date, events)
			}
			return nil
		})
	}

	if err := writePlayers(ctx, cat, spec); err != nil {
		return false, err
	}
	day, err := iceberg.NewPartitionSpecOpts(iceberg.AddPartitionFieldBySourceID(4, "event_day", iceberg.DayTransform{}, eventsSchema, nil))
	if err != nil {
		return false, err
	}
	// The hash is set only after the last commit, so an interrupted write
	// is written again next time.
	tbl, err := lake.Create(ctx, cat, EventsTable, eventsSchema, day, iceberg.Properties{"format-version": "2"})
	if err != nil {
		return false, err
	}
	var pending []arrow.RecordBatch
	flush := func() error {
		var err error
		tbl, err = lake.Append(ctx, tbl, cat, pending)
		for _, r := range pending {
			r.Release()
		}
		pending = nil
		return err
	}
	n := 0
	err = Generate(spec, func(date time.Time, events []Event) error {
		for _, a := range answers {
			a(date, events)
		}
		pending = append(pending, records(events))
		if n++; n%flushDays == 0 {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err != nil {
		return false, fmt.Errorf("writing %s: %w", EventsTable, err)
	}
	if err := mark(ctx, tbl, hash); err != nil {
		return false, err
	}
	return true, nil
}

// writePlayers writes PlayersTable, one row per player, and marks it.
func writePlayers(ctx context.Context, cat *rest.Catalog, spec Spec) error {
	tbl, err := lake.Create(ctx, cat, PlayersTable, playersSchema, *iceberg.UnpartitionedSpec, iceberg.Properties{"format-version": "2"})
	if err != nil {
		return err
	}
	b := array.NewRecordBuilder(memory.DefaultAllocator, playersArrow)
	defer b.Release()
	for n := 0; n < spec.Players; n++ {
		b.Field(0).(*array.StringBuilder).Append(fmt.Sprintf("p%07d", n))
		b.Field(1).(*array.StringBuilder).Append(spec.TierOf(n))
		b.Field(2).(*array.StringBuilder).Append(countries[n%len(countries)])
		b.Field(3).(*array.Date32Builder).Append(arrow.Date32FromTime(spec.SignupDay(n)))
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	if tbl, err = lake.Append(ctx, tbl, cat, []arrow.RecordBatch{rec}); err != nil {
		return err
	}
	return mark(ctx, tbl, spec.Hash())
}

// mark records the spec that wrote a table, after its last commit, so an
// interrupted write is written again next time.
func mark(ctx context.Context, tbl *table.Table, hash string) error {
	txn := tbl.NewTransaction()
	if err := txn.SetProperties(iceberg.Properties{specProp: hash}); err != nil {
		return err
	}
	if _, err := txn.Commit(ctx); err != nil {
		return fmt.Errorf("marking %s: %w", strings.Join(tbl.Identifier(), "."), err)
	}
	return nil
}

func records(events []Event) arrow.RecordBatch {
	b := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer b.Release()
	id := b.Field(0).(*array.StringBuilder)
	player := b.Field(1).(*array.StringBuilder)
	typ := b.Field(2).(*array.StringBuilder)
	ts := b.Field(3).(*array.TimestampBuilder)
	amount := b.Field(4).(*array.Int64Builder)
	item := b.Field(5).(*array.StringBuilder)
	country := b.Field(6).(*array.StringBuilder)
	for _, e := range events {
		id.Append(e.EventID)
		player.Append(e.PlayerID)
		typ.Append(e.EventType)
		ts.Append(arrow.Timestamp(e.EventTime.UnixMicro()))
		if e.AmountCents != nil {
			amount.Append(*e.AmountCents)
		} else {
			amount.AppendNull()
		}
		if e.ItemID != "" {
			item.Append(e.ItemID)
		} else {
			item.AppendNull()
		}
		country.Append(e.Country)
	}
	return b.NewRecordBatch()
}
