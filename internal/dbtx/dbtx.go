package dbtx

import (
	"context"
	"errors"
)

type IsoLevel string

const (
	Serializable    IsoLevel = "serializable"
	RepeatableRead  IsoLevel = "repeatable read"
	ReadCommitted   IsoLevel = "read committed"
	ReadUncommitted IsoLevel = "read uncommitted"
)

type Transaction struct {
	Transact Transact
	IsoLevel IsoLevel
}

type txKey struct {
	Transact Transact
}

type txValue struct {
	Tx Tx
}

type Tx interface {
	Commit(context.Context) error
	Rollback(context.Context) error
}

type Transact interface {
	Begin(context.Context, IsoLevel) (Tx, error)
}

func CurrentTx[TxType any](ctx context.Context, d Transact) (TxType, bool) {
	tx, ok := ctx.Value(txKey{Transact: d}).(txValue)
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
	if ctx.Value(txKey{Transact: transact}) != nil {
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
			if rollbackErr := transaction.Rollback(context.WithoutCancel(ctx)); rollbackErr != nil {
				err = errors.Join(err, rollbackErr)
			}
			return
		}
		err = transaction.Commit(ctx)
	}()

	txCtx := context.WithValue(ctx, txKey{Transact: transact}, txValue{
		Tx: transaction,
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

func (t Transaction) Execute(ctx context.Context, callback TxExecuteFunc) error {
	return Execute(ctx, t.Transact, t.IsoLevel, callback)
}
