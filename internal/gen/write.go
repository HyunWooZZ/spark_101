package gen

import (
	"context"
	"fmt"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"

	"spark101/internal/lake"
)

// EventsTable is where the studio's raw events land.
const EventsTable = "bronze.events"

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

var arrowSchema = arrow.NewSchema([]arrow.Field{
	{Name: "event_id", Type: arrow.BinaryTypes.String},
	{Name: "player_id", Type: arrow.BinaryTypes.String},
	{Name: "event_type", Type: arrow.BinaryTypes.String},
	{Name: "event_time", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
	{Name: "amount_cents", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	{Name: "item_id", Type: arrow.BinaryTypes.String, Nullable: true},
	{Name: "country", Type: arrow.BinaryTypes.String},
}, nil)

// Ensure makes sure EventsTable holds exactly the rows spec produces, and
// feeds every day's events to the answers. When the table was already
// written from the same spec, nothing is written: the events are generated
// again in memory only, which takes a fraction of the time.
func Ensure(ctx context.Context, cat *rest.Catalog, spec Spec, answers ...func(time.Time, []Event)) (wrote bool, err error) {
	hash := spec.Hash()
	tbl, err := lake.Load(ctx, cat, EventsTable)
	if err != nil && err != lake.ErrNoTable {
		return false, err
	}
	if err == nil && tbl.Properties()[specProp] == hash {
		return false, Generate(spec, func(date time.Time, events []Event) error {
			for _, a := range answers {
				a(date, events)
			}
			return nil
		})
	}

	day, err := iceberg.NewPartitionSpecOpts(iceberg.AddPartitionFieldBySourceID(4, "event_day", iceberg.DayTransform{}, eventsSchema, nil))
	if err != nil {
		return false, err
	}
	// The hash is set only after the last commit, so an interrupted write
	// is written again next time.
	tbl, err = lake.Create(ctx, cat, EventsTable, eventsSchema, day, iceberg.Properties{"format-version": "2"})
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
	txn := tbl.NewTransaction()
	if err := txn.SetProperties(iceberg.Properties{specProp: hash}); err != nil {
		return false, err
	}
	if _, err := txn.Commit(ctx); err != nil {
		return false, fmt.Errorf("marking %s: %w", EventsTable, err)
	}
	return true, nil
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
