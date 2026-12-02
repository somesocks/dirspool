// Package task defines context-aware operations used by the worker.
package task

import "context"

// Task is the error-first composition pattern used by Gatehouse.
type Task[A, B any] func(context.Context, A) (error, B)

func Series[A, B, C any](first Task[A, B], second Task[B, C]) Task[A, C] {
	return func(ctx context.Context, input A) (error, C) {
		err, intermediate := first(ctx, input)
		if err != nil {
			var zero C
			return err, zero
		}
		return second(ctx, intermediate)
	}
}
