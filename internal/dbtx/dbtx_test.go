package dbtx

import (
	"context"
	"errors"
	"testing"
)

type fakeTx struct {
	id            int
	committed     bool
	rolledBack    bool
	rollbackCtxOK bool
	commitErr     error
	rollbackErr   error
}

func (f *fakeTx) Commit(context.Context) error {
	f.committed = true
	return f.commitErr
}

func (f *fakeTx) Rollback(ctx context.Context) error {
	f.rolledBack = true
	f.rollbackCtxOK = ctx.Err() == nil
	return f.rollbackErr
}

type fakeTransact struct {
	beginCalls int
	lastIso    IsoLevel
	beginErr   error
	txs        []*fakeTx
	nextTx     func() *fakeTx
}

func (f *fakeTransact) Begin(_ context.Context, iso IsoLevel) (Tx, error) {
	f.beginCalls++
	f.lastIso = iso
	if f.beginErr != nil {
		return nil, f.beginErr
	}
	var tx *fakeTx
	if f.nextTx != nil {
		tx = f.nextTx()
	} else {
		tx = &fakeTx{id: f.beginCalls}
	}
	f.txs = append(f.txs, tx)
	return tx, nil
}

func TestDoCommitsAndExposesCurrentTx(t *testing.T) {
	tr := &fakeTransact{}
	got, err := Do(context.Background(), tr, RepeatableRead, func(ctx context.Context) (string, error) {
		tx, ok := CurrentTx[*fakeTx](ctx, tr)
		if !ok || tx == nil || tx.id != 1 {
			t.Fatalf("CurrentTx = (%v, %v), want tx #1", tx, ok)
		}
		if _, ok := CurrentTx[string](ctx, tr); ok {
			t.Fatal("CurrentTx with mismatched type unexpectedly succeeded")
		}
		return "ok", nil
	})
	if err != nil {
		t.Fatalf("Do error: %v", err)
	}
	if got != "ok" {
		t.Fatalf("Do value = %q, want ok", got)
	}
	if tr.beginCalls != 1 || tr.lastIso != RepeatableRead {
		t.Fatalf("beginCalls=%d iso=%q, want 1 / %q", tr.beginCalls, tr.lastIso, RepeatableRead)
	}
	if !tr.txs[0].committed || tr.txs[0].rolledBack {
		t.Fatalf("tx state: committed=%v rolledBack=%v", tr.txs[0].committed, tr.txs[0].rolledBack)
	}
}

func TestDoNestedReusesActiveTransaction(t *testing.T) {
	tr := &fakeTransact{}
	var outerID, innerID int
	err := Execute(context.Background(), tr, ReadCommitted, func(ctx context.Context) error {
		tx, ok := CurrentTx[*fakeTx](ctx, tr)
		if !ok {
			t.Fatal("missing outer tx")
		}
		outerID = tx.id

		return Execute(ctx, tr, ReadCommitted, func(ctx context.Context) error {
			innerTx, ok := CurrentTx[*fakeTx](ctx, tr)
			if !ok {
				t.Fatal("missing inner tx")
			}
			innerID = innerTx.id
			return nil
		})
	})
	if err != nil {
		t.Fatalf("nested Execute error: %v", err)
	}
	if tr.beginCalls != 1 {
		t.Fatalf("beginCalls = %d, want 1", tr.beginCalls)
	}
	if outerID != 1 || innerID != 1 {
		t.Fatalf("outerID=%d innerID=%d, want both 1", outerID, innerID)
	}
	if !tr.txs[0].committed || tr.txs[0].rolledBack {
		t.Fatalf("tx state: committed=%v rolledBack=%v", tr.txs[0].committed, tr.txs[0].rolledBack)
	}
}

type nonComparableTransact struct {
	tags []string
}

func (nonComparableTransact) Begin(context.Context, IsoLevel) (Tx, error) {
	return &fakeTx{}, nil
}

func TestDoGuardsNestedIsoMismatchAndNonComparableKey(t *testing.T) {
	tr := &fakeTransact{}
	err := Execute(context.Background(), tr, ReadCommitted, func(ctx context.Context) error {
		return Execute(ctx, tr, Serializable, func(ctx context.Context) error {
			t.Fatal("mismatched nested callback should not execute")
			return nil
		})
	})
	if !errors.Is(err, ErrIsolationLevelMismatch) {
		t.Fatalf("err = %v, want ErrIsolationLevelMismatch", err)
	}
	if tr.txs[0].committed || !tr.txs[0].rolledBack {
		t.Fatalf("outer tx should roll back on nested iso mismatch")
	}

	var nc nonComparableTransact
	if err := Execute(context.Background(), nc, ReadCommitted, func(context.Context) error { return nil }); !errors.Is(err, ErrNonComparableTransact) {
		t.Fatalf("non-comparable err = %v, want ErrNonComparableTransact", err)
	}
	if tx, ok := CurrentTx[*fakeTx](context.Background(), nc); ok || tx != nil {
		t.Fatalf("CurrentTx(non-comparable) = (%v, %v), want (nil, false)", tx, ok)
	}
}

func TestDoRollsBackOnErrorAndCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	callbackErr := errors.New("boom")
	rollbackErr := errors.New("rollback failed")
	tr := &fakeTransact{
		nextTx: func() *fakeTx {
			return &fakeTx{id: 1, rollbackErr: rollbackErr}
		},
	}

	err := Execute(ctx, tr, ReadCommitted, func(ctx context.Context) error {
		cancel()
		return callbackErr
	})
	if !errors.Is(err, callbackErr) || !errors.Is(err, rollbackErr) {
		t.Fatalf("err = %v, want joined callbackErr and rollbackErr", err)
	}
	if tr.txs[0].committed || !tr.txs[0].rolledBack {
		t.Fatalf("tx state: committed=%v rolledBack=%v", tr.txs[0].committed, tr.txs[0].rolledBack)
	}
	if !tr.txs[0].rollbackCtxOK {
		t.Fatal("rollback received cancelled context; expected WithoutCancel")
	}
}

func TestDoRollsBackOnPanic(t *testing.T) {
	tr := &fakeTransact{}
	var panicked any
	func() {
		defer func() {
			panicked = recover()
		}()
		_ = Execute(context.Background(), tr, ReadCommitted, func(ctx context.Context) error {
			panic("unexpected panic")
		})
	}()

	if panicked != "unexpected panic" {
		t.Fatalf("panicked = %v, want unexpected panic", panicked)
	}
	if tr.txs[0].committed || !tr.txs[0].rolledBack {
		t.Fatalf("tx state after panic: committed=%v rolledBack=%v", tr.txs[0].committed, tr.txs[0].rolledBack)
	}
}

func TestDoPropagatesBeginAndCommitErrors(t *testing.T) {
	beginErr := errors.New("pool exhausted")
	tr := &fakeTransact{beginErr: beginErr}
	if _, err := Do(context.Background(), tr, ReadCommitted, func(context.Context) (int, error) {
		t.Fatal("callback should not run when Begin fails")
		return 0, nil
	}); !errors.Is(err, beginErr) {
		t.Fatalf("err = %v, want beginErr", err)
	}

	commitErr := errors.New("serialization failure")
	tr2 := &fakeTransact{
		nextTx: func() *fakeTx {
			return &fakeTx{id: 1, commitErr: commitErr}
		},
	}
	if err := Execute(context.Background(), tr2, Serializable, func(context.Context) error { return nil }); !errors.Is(err, commitErr) {
		t.Fatalf("err = %v, want commitErr", err)
	}
	if !tr2.txs[0].committed || tr2.txs[0].rolledBack {
		t.Fatalf("tx2 state: committed=%v rolledBack=%v", tr2.txs[0].committed, tr2.txs[0].rolledBack)
	}
}

func TestCurrentTxAbsentReturnsFalse(t *testing.T) {
	tr := &fakeTransact{}
	if tx, ok := CurrentTx[*fakeTx](context.Background(), tr); ok || tx != nil {
		t.Fatalf("CurrentTx on empty ctx = (%v, %v), want (nil, false)", tx, ok)
	}
}
