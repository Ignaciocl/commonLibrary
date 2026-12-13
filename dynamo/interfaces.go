package dynamo

import "context"

// StorableDynamo marks models that provide the DynamoDB partition-key attribute name used by the wrapper.
type StorableDynamo interface {
	// GetTableId returns the partition-key attribute name as stored in DynamoDB.
	//
	// Returns:
	//   - string: DynamoDB attribute name, not the Go field name unless they are identical.
	GetTableId() string
}

// Table describes the context-aware operations available for a typed table.
type Table[T StorableDynamo] interface {
	// Put writes an item to the table.
	//
	// Parameters:
	//   - ctx: controls cancellation and the request deadline.
	//   - item: model value to store.
	//
	// Returns:
	//   - error: a marshaling, context, or DynamoDB request error.
	Put(ctx context.Context, item T) error
	// Get retrieves an item by its partition-key value.
	//
	// Parameters:
	//   - ctx: controls cancellation and the request deadline.
	//   - key: value for the model's partition-key attribute.
	//
	// Returns:
	//   - T: retrieved item, or the zero value if retrieval fails.
	//   - error: a key-marshaling, not-found, context, or DynamoDB request error.
	Get(ctx context.Context, key any) (T, error)
	// Delete removes an item and returns its previous value.
	//
	// Parameters:
	//   - ctx: controls cancellation and the request deadline.
	//   - key: value for the model's partition-key attribute.
	//
	// Returns:
	//   - T: previous item, or the zero value if unavailable.
	//   - error: a key-marshaling, context, or DynamoDB request error.
	Delete(ctx context.Context, key any) (T, error)
	// QueryBy returns items matching the supplied key and options.
	//
	// Parameters:
	//   - ctx: controls cancellation and the request deadline.
	//   - options: partition-key condition and optional query behavior.
	//
	// Returns:
	//   - []T: matching items, or an empty slice when none match.
	//   - error: invalid options, context, or DynamoDB request error.
	QueryBy(ctx context.Context, options QueryOptions) ([]T, error)
	// Scan returns items matching the supplied filter.
	//
	// Parameters:
	//   - ctx: controls cancellation and the request deadline.
	//   - filter: expression and values used to filter scanned items.
	//
	// Returns:
	//   - []T: matching items, or an empty slice when none match.
	//   - error: invalid filter, context, or DynamoDB request error.
	Scan(ctx context.Context, filter FilterData) ([]T, error)
}
