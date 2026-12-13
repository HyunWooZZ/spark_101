// Package lake reads and writes the lab's Iceberg tables through its REST
// catalog (Lakekeeper) from this machine, with iceberg-go: quest writes the
// studio's raw data with it, and the referee reads learners' results.
//
// Adapted from Kafka Quest's internal/act3/table.go.
package lake

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"

	// Registers the s3:// scheme.
	_ "github.com/apache/iceberg-go/io/gocloud/s3"
)

// Lab addresses (k8s/lakekeeper.yaml, k8s/rustfs.yaml).
const (
	CatalogURI = "http://localhost:30181/catalog"
	Warehouse  = "lake"
	S3Endpoint = "http://localhost:30900"
	S3Key      = "quest"
	S3Secret   = "questquest"
)

// s3Props are the lab's S3 settings for clients on this machine.
var s3Props = iceberg.Properties{
	"s3.endpoint":                 S3Endpoint,
	"s3.access-key-id":            S3Key,
	"s3.secret-access-key":        S3Secret,
	"s3.region":                   "us-east-1",
	"s3.force-virtual-addressing": "false",
	"s3.remote-signing-enabled":   "false",
}

// Open connects to the lab's catalog.
func Open(ctx context.Context) (*rest.Catalog, error) {
	return rest.NewCatalog(ctx, "lake", CatalogURI,
		rest.WithWarehouseLocation(Warehouse),
		rest.WithAdditionalProps(s3Props))
}

// Ident turns "bronze.events" into a table identifier.
func Ident(name string) table.Identifier {
	return table.Identifier(strings.Split(name, "."))
}

// ErrNoTable reports a table that does not exist.
var ErrNoTable = errors.New("no such table")

// Load loads a table and reads its files with s3Props: the endpoint the
// catalog returns with a table is the node's, which works from this
// machine too, but the lab's keys must win over remote signing.
func Load(ctx context.Context, cat *rest.Catalog, name string) (*table.Table, error) {
	tbl, err := cat.LoadTable(ctx, Ident(name))
	if noTable(err) {
		return nil, ErrNoTable
	}
	if err != nil {
		return nil, err
	}
	return withLabIO(tbl, cat), nil
}

func withLabIO(tbl *table.Table, cat *rest.Catalog) *table.Table {
	fs := func(ctx context.Context) (icebergio.IO, error) {
		return icebergio.LoadFS(ctx, s3Props, tbl.Location())
	}
	return table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), fs, cat)
}

// Drop purges a table and its files if it exists, and makes sure its
// namespace exists, so a quest starts from no table at all.
func Drop(ctx context.Context, cat *rest.Catalog, name string) error {
	id := Ident(name)
	if len(id) < 2 {
		return fmt.Errorf("table %q needs a namespace, like finance.%s", name, name)
	}
	if err := ensureNamespace(ctx, cat, id[:len(id)-1]); err != nil {
		return err
	}
	if err := cat.PurgeTable(ctx, id); err != nil && !noTable(err) {
		return err
	}
	return nil
}

// Create drops name if it exists and creates it empty.
func Create(ctx context.Context, cat *rest.Catalog, name string, schema *iceberg.Schema,
	spec iceberg.PartitionSpec, props iceberg.Properties) (*table.Table, error) {
	if err := Drop(ctx, cat, name); err != nil {
		return nil, err
	}
	tbl, err := cat.CreateTable(ctx, Ident(name), schema,
		catalog.WithPartitionSpec(&spec), catalog.WithProperties(props))
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", name, err)
	}
	return withLabIO(tbl, cat), nil
}

// Append commits records to tbl as one snapshot and returns the new table.
func Append(ctx context.Context, tbl *table.Table, cat *rest.Catalog, recs []arrow.RecordBatch) (*table.Table, error) {
	if len(recs) == 0 {
		return tbl, nil
	}
	at := array.NewTableFromRecords(recs[0].Schema(), recs)
	defer at.Release()
	next, err := tbl.AppendTable(ctx, at, 1<<20, nil)
	if err != nil {
		return nil, fmt.Errorf("append to %s: %w", strings.Join(tbl.Identifier(), "."), err)
	}
	return withLabIO(next, cat), nil
}

// Scan reads the selected columns (all when none) of every row of a table.
// The caller releases the result.
func Scan(ctx context.Context, cat *rest.Catalog, name string, columns ...string) (arrow.Table, error) {
	tbl, err := Load(ctx, cat, name)
	if err != nil {
		return nil, err
	}
	var opts []table.ScanOption
	if len(columns) > 0 {
		opts = append(opts, table.WithSelectedFields(columns...))
	}
	at, err := tbl.Scan(opts...).ToArrowTable(ctx)
	if err != nil {
		return nil, fmt.Errorf("scan %s: %w", name, err)
	}
	return at, nil
}

// Files counts the data files of a table's current snapshot.
func Files(ctx context.Context, cat *rest.Catalog, name string) (int, error) {
	tbl, err := Load(ctx, cat, name)
	if err != nil {
		return 0, err
	}
	tasks, err := tbl.Scan().PlanFiles(ctx)
	if err != nil {
		return 0, fmt.Errorf("plan %s: %w", name, err)
	}
	return len(tasks), nil
}

// Snapshots counts the snapshots a table's metadata still tracks.
func Snapshots(ctx context.Context, cat *rest.Catalog, name string) (int, error) {
	tbl, err := Load(ctx, cat, name)
	if err != nil {
		return 0, err
	}
	return len(tbl.Metadata().Snapshots()), nil
}

func ensureNamespace(ctx context.Context, cat *rest.Catalog, ns table.Identifier) error {
	ok, err := cat.CheckNamespaceExists(ctx, ns)
	if err != nil {
		return err
	}
	if ok {
		return nil
	}
	if err := cat.CreateNamespace(ctx, ns, nil); err != nil && !errors.Is(err, catalog.ErrNamespaceAlreadyExists) {
		return err
	}
	return nil
}

// noTable reports an error that means the table does not exist. Lakekeeper
// answers a table it never had, or one just purged, with a
// NoSuchTableException that iceberg-go does not always map to
// catalog.ErrNoSuchTable.
func noTable(err error) bool {
	return err != nil && (errors.Is(err, catalog.ErrNoSuchTable) || strings.Contains(err.Error(), "NoSuchTable"))
}
