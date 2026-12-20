package utils

import (
	"errors"
	"slices"
)

func FailOnError(err error) {
	if err != nil {
		panic(err)
	}
}

func ErrorIfZeroValue[T comparable](data ...T) error {
	var zeroValue T
	if slices.Contains(data, zeroValue) {
		return errors.New("one of required fields is empty")
	}
	return nil
}

func ErrorIfNil[T any](data ...*T) error {
	for _, v := range data {
		if v == nil {
			return errors.New("one of required fields is nil")
		}
	}
	return nil
}
