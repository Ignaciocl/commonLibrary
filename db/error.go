package db

import "errors"

var (
	// ErrNotFound is returned when no row matches the requested key(s).
	ErrNotFound = errors.New("error row not found")
	// ErrAlreadyExists is returned by Insert when a row with the same key(s) already exists.
	ErrAlreadyExists = errors.New("row already exists")
	// ErrInvalidTableName is returned by the constructors when the table name is not a
	// plain identifier (optionally schema-qualified, e.g. "public.pets").
	ErrInvalidTableName = errors.New("invalid table name")
)
