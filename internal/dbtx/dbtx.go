package dbtx

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"
)

type IsoLevel string

const (
	Serializable    IsoLevel = "serializable"
	RepeatableRead  IsoLevel = "repeatable read"
	ReadCommitted   IsoLevel = "read committed"
	ReadUncommitted IsoLevel = "read uncommitted"

	rollbackTimeout = 5 * time.Second
)

var (
	ErrNilTransact            = errors.New("dbtx: nil Transact")
	ErrNonComparableTransact  = errors.New("dbtx: non-comparable Transact")
	ErrIsolationLevelMismatch = errors.New("dbtx: nested transaction isolation level mismatch")
)

type txKey struct {
	Transact Transact
}

type txValue struct {
	Tx       Tx
	IsoLevel IsoLevel
}

type Tx interface {
	Commit(context.Context) error
	Rollback(context.Context) error
}

type Transact interface {
	Begin(context.Context, IsoLevel) (Tx, error)
}

func makeTxKey(d Transact) (txKey, error) {
	if d == nil {
		return txKey{}, ErrNilTransact
	}
	t := reflect.TypeOf(d)
	if t == nil || !t.Comparable() {
		return txKey{}, fmt.Errorf("%w: %T", ErrNonComparableTransact, d)
	}
	return txKey{Transact: d}, nil
}

func CurrentTx[TxType any](ctx context.Context, d Transact) (TxType, bool) {
	key, err := makeTxKey(d)
	if err != nil {
		return *new(TxType), false
	}
	tx, ok := ctx.Value(key).(txValue)
	if !ok {
		return *new(TxType), false
	}

	if typedTx, ok := tx.Tx.(TxType); ok {
		return typedTx, true
	}

	return *new(TxType), false
}

type TxFunc[T any] func(ctx context.Context) (T, error)
type TxExecuteFunc func(ctx context.Context) error

func Do[T any](ctx context.Context, transact Transact, isoLevel IsoLevel, callback TxFunc[T]) (value T, err error) {
	key, err := makeTxKey(transact)
	if err != nil {
		return *new(T), err
	}
	if existing, ok := ctx.Value(key).(txValue); ok {
		if isoLevel != "" && existing.IsoLevel != "" && isoLevel != existing.IsoLevel {
			return *new(T), fmt.Errorf("%w: active=%q requested=%q", ErrIsolationLevelMismatch, existing.IsoLevel, isoLevel)
		}
		return callback(ctx)
	}

	transaction, err := transact.Begin(ctx, isoLevel)
	if err != nil {
		return *new(T), err
	}

	// Track normal return so panics roll back instead of committing partial work.
	completed := false
	defer func() {
		if !completed || err != nil {
			rbCtx, rbCancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
			defer rbCancel()
			if rollbackErr := transaction.Rollback(rbCtx); rollbackErr != nil {
				err = errors.Join(err, rollbackErr)
			}
			return
		}
		err = transaction.Commit(ctx)
	}()

	txCtx := context.WithValue(ctx, key, txValue{
		Tx:       transaction,
		IsoLevel: isoLevel,
	})

	value, err = callback(txCtx)
	completed = true
	return value, err
}

func Execute(ctx context.Context, transact Transact, isoLevel IsoLevel, callback TxExecuteFunc) error {
	_, err := Do(ctx, transact, isoLevel, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, callback(ctx)
	})
	return err
}
