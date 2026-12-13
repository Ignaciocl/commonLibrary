package db

import "context"

// Storable is a model stored as JSON under a single primary key.
type Storable interface {
	GetPrimaryKey() string
}

// StorableIndex is a model stored under a composite (primary, secondary) key.
type StorableIndex interface {
	Storable
	GetSecondaryKey() string
}

// DB stores values of T as JSON rows keyed by T.GetPrimaryKey().
type DB[T Storable] interface {
	// Insert stores obj. It returns ErrAlreadyExists if the key is taken.
	Insert(ctx context.Context, obj T) error
	// Update replaces the stored value for obj's key. It returns ErrNotFound if there is none.
	Update(ctx context.Context, obj T) error
	// Delete removes the row for key and returns its previous value, or ErrNotFound.
	Delete(ctx context.Context, key string) (T, error)
	// Get returns the value stored for key, or ErrNotFound.
	Get(ctx context.Context, key string) (T, error)
	// GetAll returns every stored value ordered by key.
	GetAll(ctx context.Context) ([]T, error)
	// Close releases the underlying connection pool.
	Close() error
}

// WithIndex stores values of T as JSON rows keyed by (GetPrimaryKey, GetSecondaryKey).
// Several rows may share a primary key, so lookups and deletes by primary key
// alone return slices.
type WithIndex[T StorableIndex] interface {
	// Insert stores obj. It returns ErrAlreadyExists if the (primary, secondary) pair is taken.
	Insert(ctx context.Context, obj T) error
	// Update replaces the stored value for obj's key pair. It returns ErrNotFound if there is none.
	Update(ctx context.Context, obj T) error
	// GetAll returns every stored value ordered by (primary, secondary).
	GetAll(ctx context.Context) ([]T, error)
	// GetBoth returns the value for the exact key pair, or ErrNotFound.
	GetBoth(ctx context.Context, key, secondary string) (T, error)
	// GetPrimary returns all values with the given primary key (empty if none).
	GetPrimary(ctx context.Context, key string) ([]T, error)
	// GetSecondary returns all values with the given secondary key (empty if none).
	GetSecondary(ctx context.Context, secondary string) ([]T, error)
	// DeleteSpecific removes the row for the exact key pair and returns it, or ErrNotFound.
	DeleteSpecific(ctx context.Context, key, secondary string) (T, error)
	// DeletePrimary removes every row with the given primary key and returns them
	// (empty if none matched).
	DeletePrimary(ctx context.Context, key string) ([]T, error)
	// Close releases the underlying connection pool.
	Close() error
}
