package dynamo

import (
	"context"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/guregu/dynamo/v2"
	log "github.com/sirupsen/logrus"
)

var (
	// ErrRangeKeyRequired is returned by Get and Delete when the table has a
	// range key and no range-key value was passed.
	ErrRangeKeyRequired = errors.New("dynamo: table has a range key; pass its value")
	// ErrNoRangeKey is returned by Get and Delete when a range-key value was
	// passed for a table without a range key.
	ErrNoRangeKey = errors.New("dynamo: table has no range key")
)

// Dynamo provides typed operations for a DynamoDB table. T must implement
// StorableDynamo so the wrapper can determine the table's partition-key name.
type Dynamo[T StorableDynamo] struct {
	table    dynamo.Table
	rangeKey string // range-key attribute name; empty for hash-only tables
}

// FilterData describes a DynamoDB filter expression and its placeholder values.
type FilterData struct {
	FilterQuery  string // DynamoDB filter expression; an empty expression disables filtering.
	FilterValues []any  // Values substituted for expression placeholders, in order.
}

// RangeData describes a range-key condition for a query. Use NewRangeData to
// construct it; its operator is intentionally kept internal to this package.
type RangeData struct {
	RangeName  string // Name of the range-key attribute.
	RangeValue []any  // Values used by the comparison; BETWEEN requires two.
	operator   dynamo.Operator
}

// QueryOptions configures the key condition and optional behavior for QueryBy.
// Ascending controls result order when non-nil; Limit is applied only when
// positive. Invalid key conditions or DynamoDB request failures are returned
// by QueryBy.
type QueryOptions struct {
	KeyName   string     // Partition-key attribute name for the query.
	KeyValue  any        // Value matched against KeyName.
	IndexName string     // Optional secondary-index name; empty uses the table.
	Filter    FilterData // Optional post-query filter expression.
	Range     *RangeData // Optional range-key condition.
	Ascending *bool      // Result order; nil leaves the SDK default unchanged.
	Limit     int        // Maximum results when positive; non-positive means no limit.
}

// Operator identifies a supported DynamoDB range-key comparison.
type Operator string

const (
	// Equal matches a range key equal to the supplied value.
	Equal Operator = "EQ"
	// NotEqual matches a range key not equal to the supplied value.
	NotEqual Operator = "NE"
	// Less matches a range key less than the supplied value.
	Less Operator = "LT"
	// LessOrEqual matches a range key less than or equal to the supplied value.
	LessOrEqual Operator = "LE"
	// Greater matches a range key greater than the supplied value.
	Greater Operator = "GT"
	// GreaterOrEqual matches a range key greater than or equal to the supplied value.
	GreaterOrEqual Operator = "GE"
	// BeginsWith matches a string or binary range key with the supplied prefix.
	BeginsWith Operator = "BEGINS_WITH"
	// Between matches a range key within the two supplied boundary values.
	Between Operator = "BETWEEN"
)

var operatorMap = map[Operator]dynamo.Operator{
	Equal:          dynamo.Equal,
	NotEqual:       dynamo.NotEqual,
	Less:           dynamo.Less,
	LessOrEqual:    dynamo.LessOrEqual,
	Greater:        dynamo.Greater,
	GreaterOrEqual: dynamo.GreaterOrEqual,
	BeginsWith:     dynamo.BeginsWith,
	Between:        dynamo.Between,
}

// NewRangeData builds a range-key condition with the given operator and values.
//
// Parameters:
//   - name: DynamoDB range-key attribute name.
//   - operator: comparison to perform; use one of the supported Operator constants.
//   - values: comparison values; BETWEEN requires two, all other operators require one.
//
// Returns:
//   - RangeData: condition for QueryOptions.Range. An unsupported operator is rejected by QueryBy.
func NewRangeData(name string, operator Operator, values ...any) RangeData {
	return RangeData{
		RangeName:  name,
		RangeValue: values,
		operator:   operatorMap[operator],
	}
}

// Put writes an item to the table.
//
// Parameters:
//   - ctx: controls cancellation and the request deadline.
//   - item: model value to marshal and store.
//
// Returns:
//   - error: a marshaling error, context cancellation or deadline error, or a DynamoDB request error.
func (d *Dynamo[T]) Put(ctx context.Context, item T) error {
	return d.table.Put(item).Run(ctx)
}

// Get retrieves an item by its full primary key.
//
// Parameters:
//   - ctx: controls cancellation and the request deadline.
//   - key: value for the partition-key attribute returned by T.GetTableId.
//   - rangeKey: the range-key value; required (exactly one) when the table has a range key, omitted otherwise.
//
// Returns:
//   - T: the retrieved item, or the zero value if retrieval fails.
//   - error: ErrRangeKeyRequired or ErrNoRangeKey for a wrong number of range-key values, or a
//     key-marshaling error, item-not-found error, context error, or DynamoDB request error.
func (d *Dynamo[T]) Get(ctx context.Context, key any, rangeKey ...any) (T, error) {
	var t T
	if err := d.checkRangeKey(rangeKey); err != nil {
		return t, err
	}
	query := d.table.Get(t.GetTableId(), key)
	if d.rangeKey != "" {
		query.Range(d.rangeKey, dynamo.Equal, rangeKey[0])
	}
	err := query.One(ctx, &t)
	return t, err
}

// checkRangeKey fails fast with a clear error instead of DynamoDB's
// "number of conditions on the keys is invalid".
func (d *Dynamo[T]) checkRangeKey(values []any) error {
	switch {
	case d.rangeKey != "" && len(values) != 1:
		return ErrRangeKeyRequired
	case d.rangeKey == "" && len(values) != 0:
		return ErrNoRangeKey
	}
	return nil
}

// Scan returns all table items matching the optional filter.
//
// Parameters:
//   - ctx: controls cancellation and the request deadline.
//   - filter: expression and placeholder values; an empty expression scans without filtering.
//
// Returns:
//   - []T: matching items, or an empty slice when none match.
//   - error: an invalid filter expression, context error, or DynamoDB request error.
func (d *Dynamo[T]) Scan(ctx context.Context, filter FilterData) ([]T, error) {
	results := make([]T, 0)
	scan := d.table.Scan()
	if filter.FilterQuery != "" {
		scan.Filter(filter.FilterQuery, filter.FilterValues...)
	}
	err := scan.All(ctx, &results)
	return results, err
}

// QueryBy returns items matching the key condition and any supplied query options.
//
// Parameters:
//   - ctx: controls cancellation and the request deadline.
//   - options: partition-key condition and optional index, filter, range, ordering, and limit settings.
//
// Returns:
//   - []T: matching items, or an empty slice when none match.
//   - error: a missing key name, unsupported range operator, invalid condition, context error, or DynamoDB request error.
func (d *Dynamo[T]) QueryBy(ctx context.Context, options QueryOptions) ([]T, error) {
	if options.KeyName == "" {
		return nil, errors.New("dynamo: query key name is required")
	}
	query := d.table.Get(options.KeyName, options.KeyValue)
	if options.IndexName != "" {
		query.Index(options.IndexName)
	}
	if options.Filter.FilterQuery != "" {
		query.Filter(options.Filter.FilterQuery, options.Filter.FilterValues...)
	}
	if options.Range != nil {
		operator, ok := operatorMap[Operator(options.Range.operator)]
		if !ok {
			return nil, errors.New("dynamo: unsupported range operator")
		}
		query.Range(options.Range.RangeName, operator, options.Range.RangeValue...)
	}
	if options.Ascending != nil {
		query.Order(dynamo.Order(*options.Ascending))
	}
	if options.Limit > 0 {
		query.Limit(options.Limit)
	}
	result := make([]T, 0)
	err := query.All(ctx, &result)
	return result, err
}

// Delete removes an item by its full primary key and returns its previous value.
//
// Parameters:
//   - ctx: controls cancellation and the request deadline.
//   - key: value for the partition-key attribute returned by T.GetTableId.
//   - rangeKey: the range-key value; required (exactly one) when the table has a range key, omitted otherwise.
//
// Returns:
//   - T: the previous item, or the zero value if it could not be retrieved.
//   - error: ErrRangeKeyRequired or ErrNoRangeKey for a wrong number of range-key values, or a
//     key-marshaling error, item-not-found error, context error, or DynamoDB request error.
func (d *Dynamo[T]) Delete(ctx context.Context, key any, rangeKey ...any) (T, error) {
	var t T
	if err := d.checkRangeKey(rangeKey); err != nil {
		return t, err
	}
	del := d.table.Delete(t.GetTableId(), key)
	if d.rangeKey != "" {
		del.Range(d.rangeKey, rangeKey[0])
	}
	err := del.OldValue(ctx, &t)
	return t, err
}

// TTL is the maximum duration CreateDynamoTable spends describing, creating,
// or waiting for a table. An earlier deadline on the caller's context takes precedence.
const TTL = 30 * time.Second

// CreateDynamoTable returns a typed handle for a table, creating it on demand if it does not exist.
//
// Parameters:
//   - ctx: controls cancellation and sets the maximum time spent managing the table.
//   - tableName: DynamoDB table name; the model's DynamoDB struct tags define the created schema.
//   - db: configured DynamoDB database client.
//
// Returns:
//   - Dynamo[T]: handle for the existing or newly created table.
//   - error: a nil context or database client, empty table name or partition-key name, or a describe/create/wait failure.
func CreateDynamoTable[T StorableDynamo](ctx context.Context, tableName string, db *dynamo.DB) (Dynamo[T], error) {
	if ctx == nil {
		return Dynamo[T]{}, errors.New("dynamo: context is required")
	}
	if db == nil {
		return Dynamo[T]{}, errors.New("dynamo: database client is required")
	}
	if tableName == "" {
		return Dynamo[T]{}, errors.New("dynamo: table name is required")
	}
	var model T
	if model.GetTableId() == "" {
		return Dynamo[T]{}, errors.New("dynamo: partition key returned by GetTableId must not be empty")
	}

	ctx, cancel := context.WithTimeout(ctx, TTL)
	defer cancel()
	table := Dynamo[T]{table: db.Table(tableName)}
	description, err := table.table.Describe().Run(ctx)
	if err != nil {
		if _, ok := errors.AsType[*types.ResourceNotFoundException](err); !ok {
			return Dynamo[T]{}, err
		}
		var t T
		// Wait blocks until the new table is ACTIVE, so it is usable on return.
		if err := db.CreateTable(tableName, t).OnDemand(true).Wait(ctx); err != nil {
			log.Errorf("could not create table: %s", err.Error())
			return Dynamo[T]{}, err
		}
		if description, err = table.table.Describe().Run(ctx); err != nil {
			return Dynamo[T]{}, err
		}
	} else if !description.Active() {
		if err := table.table.Wait(ctx); err != nil {
			return Dynamo[T]{}, err
		}
	}
	table.rangeKey = description.RangeKey
	return table, nil
}
