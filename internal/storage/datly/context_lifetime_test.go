package datly

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestContextRetirementCancelsOnlyBackendWorkAndDrainsReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		root := &Store{owners: newThreadOwners()}
		defer root.owners.close()
		store := root.ForThread(ownerKey("retiring")).(*Store)
		other := root.ForThread(ownerKey("independent")).(*Store)
		query, releaseQuery, err := store.AcquireContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		receipt, releaseReceipt, err := store.AcquireContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		releaseTechnical := store.RetainThread()
		defer releaseTechnical()
		if err := store.RetireContext(context.Background()); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(context.Cause(query), gateway.ErrThreadRetiring) || !errors.Is(context.Cause(receipt), gateway.ErrThreadRetiring) {
			t.Fatal("context operations were not canceled with their retention cause")
		}
		if _, _, err := store.AcquireContext(context.Background()); !errors.Is(err, gateway.ErrThreadRetiring) {
			t.Fatal("retired context admitted new backend work")
		}
		independent, releaseOther, err := other.AcquireContext(context.Background())
		if err != nil || independent.Err() != nil {
			t.Fatalf("another thread was retired: %v", err)
		}
		releaseOther()
		if err := store.InThread(context.Background(), func(gateway.Store) error { return nil }); err != nil {
			t.Fatalf("technical owner commands were blocked: %v", err)
		}
		releaseQuery()
		limited, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := store.DrainContext(limited); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("drain passed a still-owned receipt")
		}
		releaseReceipt()
		if err := store.DrainContext(context.Background()); err != nil {
			t.Fatal(err)
		}
		// Technical references do not delay context removal. The old lease still
		// rejects a late detached persistence call after the owner barrier clears.
		store.finishContextRetirement()
		if !store.contextRetired(context.WithoutCancel(receipt)) {
			t.Fatal("a late receipt lost its immutable retirement evidence")
		}
	})
}

func TestContextRetirementKeepsOwnerUntilFinalPurge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		root := &Store{owners: newThreadOwners()}
		defer root.owners.close()
		key := ownerKey("partial")
		store := root.ForThread(key).(*Store)
		if err := store.RetireContext(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := store.InThread(context.Background(), func(gateway.Store) error { return nil }); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		root.owners.mu.Lock()
		retained := root.owners.owners[key] != nil
		root.owners.mu.Unlock()
		if !retained {
			t.Fatal("partial purge lost its in-process barrier")
		}
		store.finishContextRetirement()
		root.owners.mu.Lock()
		retained = root.owners.owners[key] != nil
		root.owners.mu.Unlock()
		if retained {
			t.Fatal("finalized tombstone pinned a historical owner")
		}
	})
}
