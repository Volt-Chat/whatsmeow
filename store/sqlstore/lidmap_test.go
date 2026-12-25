package sqlstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/util/dbutil"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// fakeLIDDB is a database/sql driver that implements the queries used by
// CachedLIDMap, with a fixed delay for each statement.
type fakeLIDDB struct {
	delay time.Duration

	lock     sync.Mutex
	rows     map[string]string // LID -> phone number
	inserts  []string
	selects  int
	onSelect func()
}

type fakeLIDConn struct {
	db *fakeLIDDB
	// Transactions run on a copy of the table and are replayed on commit.
	txnRows map[string]string
	txnOps  []func(rows map[string]string) int64
}

func (db *fakeLIDDB) Connect(context.Context) (driver.Conn, error) { return &fakeLIDConn{db: db}, nil }
func (db *fakeLIDDB) Driver() driver.Driver                        { return nil }

func (db *fakeLIDDB) wait(ctx context.Context) error {
	select {
	case <-time.After(db.delay):
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *fakeLIDConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (c *fakeLIDConn) Close() error                        { return nil }
func (c *fakeLIDConn) Begin() (driver.Tx, error) {
	c.db.lock.Lock()
	defer c.db.lock.Unlock()
	c.txnRows, c.txnOps = maps.Clone(c.db.rows), nil
	return c, nil
}

func (c *fakeLIDConn) Commit() error {
	c.db.lock.Lock()
	defer c.db.lock.Unlock()
	for _, op := range c.txnOps {
		op(c.db.rows)
	}
	c.txnRows = nil
	return nil
}

func (c *fakeLIDConn) Rollback() error {
	c.txnRows = nil
	return nil
}

func (c *fakeLIDConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := c.db.wait(ctx); err != nil {
		return nil, err
	}
	lid, pn := args[0].Value.(string), args[1].Value.(string)
	var op func(rows map[string]string) int64
	switch query {
	case deleteExistingLIDMappingQuery:
		op = func(rows map[string]string) int64 {
			maps.DeleteFunc(rows, func(rowLID, rowPN string) bool { return rowLID != lid && rowPN == pn })
			return 0
		}
	case putLIDMappingQuery, putLIDMappingIfAbsentQuery:
		c.db.lock.Lock()
		c.db.inserts = append(c.db.inserts, lid+"/"+pn)
		c.db.lock.Unlock()
		op = func(rows map[string]string) int64 {
			if query == putLIDMappingIfAbsentQuery {
				if _, ok := rows[lid]; ok || slices.Contains(slices.Collect(maps.Values(rows)), pn) {
					return 0
				}
			}
			rows[lid] = pn
			return 1
		}
	default:
		return nil, fmt.Errorf("unexpected query %s", query)
	}
	c.txnOps = append(c.txnOps, op)
	return driver.RowsAffected(op(c.txnRows)), nil
}

func (c *fakeLIDConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if err := c.db.wait(ctx); err != nil {
		return nil, err
	}
	c.db.lock.Lock()
	c.db.selects++
	onSelect := c.db.onSelect
	res := &fakeLIDRows{columns: []string{"lid", "pn"}}
	for lid, pn := range c.db.rows {
		switch {
		case query == getLIDForPNQuery && args[0].Value == pn:
			res.data = append(res.data, []driver.Value{lid})
		case query == getPNForLIDQuery && args[0].Value == lid:
			res.data = append(res.data, []driver.Value{pn})
		case strings.Contains(query, "pn IN (") && slices.ContainsFunc(args, func(arg driver.NamedValue) bool { return arg.Value == pn }):
			res.data = append(res.data, []driver.Value{lid, pn})
		}
	}
	c.db.lock.Unlock()
	if query == getLIDForPNQuery || query == getPNForLIDQuery {
		res.columns = res.columns[:1]
	}
	if onSelect != nil {
		onSelect()
	}
	return res, nil
}

type fakeLIDRows struct {
	columns []string
	data    [][]driver.Value
}

func (r *fakeLIDRows) Columns() []string { return r.columns }
func (r *fakeLIDRows) Close() error      { return nil }
func (r *fakeLIDRows) Next(dest []driver.Value) error {
	if len(r.data) == 0 {
		return io.EOF
	}
	copy(dest, r.data[0])
	r.data = r.data[1:]
	return nil
}

func newTestLIDMap(t *testing.T, delay time.Duration, existing ...store.LIDMapping) (*CachedLIDMap, *fakeLIDDB) {
	t.Helper()
	fake := &fakeLIDDB{delay: delay, rows: make(map[string]string)}
	for _, mapping := range existing {
		fake.rows[mapping.LID.User] = mapping.PN.User
	}
	rawDB := sql.OpenDB(fake)
	t.Cleanup(func() { _ = rawDB.Close() })
	db, err := dbutil.NewWithDB(rawDB, "postgres")
	if err != nil {
		t.Fatal(err)
	}
	return NewCachedLIDMap(db), fake
}

func testMapping(lid, pn int) store.LIDMapping {
	return store.LIDMapping{
		LID: types.NewJID(fmt.Sprintf("9%06d", lid), types.HiddenUserServer),
		PN:  types.NewJID(fmt.Sprintf("1%06d", pn), types.DefaultUserServer),
	}
}

func testMappings(count int) []store.LIDMapping {
	mappings := make([]store.LIDMapping, count)
	for i := range mappings {
		mappings[i] = testMapping(i, i)
	}
	return mappings
}

func TestLIDMapDoesNotWaitForOtherWriters(t *testing.T) {
	ctx := t.Context()
	cached, stored, lookup := testMapping(5000, 5000), testMapping(5001, 5001), testMapping(5002, 5002)
	lidMap, fake := newTestLIDMap(t, 500*time.Microsecond, cached, stored, lookup)
	if err := lidMap.PutLIDMapping(ctx, cached.LID, cached.PN); err != nil {
		t.Fatal(err)
	}

	batchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	batchDone := make(chan error, 1)
	go func() { batchDone <- lidMap.PutManyLIDMappings(batchCtx, testMappings(2000)) }()
	for inserts := 0; inserts < 10; time.Sleep(time.Millisecond) {
		fake.lock.Lock()
		inserts = len(fake.inserts)
		fake.lock.Unlock()
	}

	for _, call := range []struct {
		name string
		fn   func() error
	}{
		{"PutLIDMapping with cached pair", func() error { return lidMap.PutLIDMapping(ctx, cached.LID, cached.PN) }},
		{"PutLIDMapping with stored pair", func() error { return lidMap.PutLIDMapping(ctx, stored.LID, stored.PN) }},
		{"GetPNForLID with uncached LID", func() error {
			pn, err := lidMap.GetPNForLID(ctx, lookup.LID)
			if err == nil && pn != lookup.PN {
				err = fmt.Errorf("got %s, want %s", pn, lookup.PN)
			}
			return err
		}},
	} {
		start := time.Now()
		err := call.fn()
		if dur := time.Since(start); err != nil || dur > 50*time.Millisecond {
			t.Errorf("%s returned %v after %s", call.name, err, dur)
		}
	}

	select {
	case err := <-batchDone:
		t.Errorf("batch finished before the other calls: %v", err)
	default:
		cancel()
		<-batchDone
	}
}

func TestLIDMapRetryAfterTimeout(t *testing.T) {
	for name, put := range map[string]func(*CachedLIDMap, context.Context, []store.LIDMapping) error{
		"PutManyLIDMappings":         (*CachedLIDMap).PutManyLIDMappings,
		"PutManyLIDMappingsIfAbsent": (*CachedLIDMap).PutManyLIDMappingsIfAbsent,
	} {
		t.Run(name, func(t *testing.T) {
			lidMap, fake := newTestLIDMap(t, 200*time.Microsecond)
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			if err := put(lidMap, ctx, testMappings(1000)); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("first write returned %v, want deadline exceeded", err)
			}
			fake.lock.Lock()
			if len(fake.inserts) == 0 || len(fake.rows) == 1000 {
				t.Fatalf("first write wasn't interrupted: %d inserts, %d rows", len(fake.inserts), len(fake.rows))
			}
			fake.delay = 0
			fake.lock.Unlock()
			if err := put(lidMap, t.Context(), testMappings(1000)); err != nil {
				t.Fatal(err)
			}
			if len(fake.rows) != 1000 {
				t.Errorf("database has %d of 1000 mappings after retry", len(fake.rows))
			}
		})
	}
}

func TestLIDMapBatchOrder(t *testing.T) {
	lidMap, fake := newTestLIDMap(t, 0)
	// 7 and 8 share a phone number, so the later one must win even though it sorts first.
	err := lidMap.PutManyLIDMappings(t.Context(), []store.LIDMapping{
		testMapping(3, 3), testMapping(8, 7), testMapping(1, 1), testMapping(7, 7), testMapping(2, 2),
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"9000008/1000007", "9000007/1000007", "9000001/1000001", "9000002/1000002", "9000003/1000003"}
	if !slices.Equal(fake.inserts, want) {
		t.Errorf("insert order is %v, want %v", fake.inserts, want)
	}
	if _, ok := fake.rows["9000008"]; ok || len(fake.rows) != 4 {
		t.Errorf("unexpected rows %v", fake.rows)
	}
}

func TestLIDMapConcurrentMisses(t *testing.T) {
	mapping := testMapping(1, 1)
	lidMap, fake := newTestLIDMap(t, 5*time.Millisecond, mapping)
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			if lid, err := lidMap.GetLIDForPN(t.Context(), mapping.PN); err != nil || lid != mapping.LID {
				t.Errorf("got %s, %v", lid, err)
			}
		})
	}
	wg.Wait()
	if fake.selects != 1 {
		t.Errorf("50 lookups ran %d queries", fake.selects)
	}
}

func TestLIDMapLookupDuringWrite(t *testing.T) {
	oldMapping, newMapping := testMapping(1, 1), testMapping(2, 1)
	lidMap, fake := newTestLIDMap(t, 0, oldMapping)
	// Change the LID after the lookup has read the old one, but before it's cached.
	fake.onSelect = func() {
		fake.onSelect = nil
		if err := lidMap.PutManyLIDMappings(t.Context(), []store.LIDMapping{newMapping}); err != nil {
			t.Error(err)
		}
	}
	if _, err := lidMap.GetPNForLID(t.Context(), oldMapping.LID); err != nil {
		t.Fatal(err)
	}
	if lid, err := lidMap.GetLIDForPN(t.Context(), newMapping.PN); err != nil || lid != newMapping.LID {
		t.Errorf("GetLIDForPN returned %s, %v", lid, err)
	}
	if pn, err := lidMap.GetPNForLID(t.Context(), oldMapping.LID); err != nil || !pn.IsEmpty() {
		t.Errorf("GetPNForLID returned %s, %v for the replaced LID", pn, err)
	}
}

func TestLIDMapSharedLookupRespectsContext(t *testing.T) {
	mapping := testMapping(1, 1)
	lidMap, _ := newTestLIDMap(t, 300*time.Millisecond, mapping)
	slowDone := make(chan error, 1)
	go func() {
		_, err := lidMap.GetLIDForPN(t.Context(), mapping.PN)
		slowDone <- err
	}()
	// Let the first lookup start its query, so the second one joins it.
	time.Sleep(20 * time.Millisecond)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := lidMap.GetLIDForPN(ctx, mapping.PN)
	if dur := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || dur > 200*time.Millisecond {
		t.Errorf("lookup with a 30ms deadline returned %v after %s", err, dur)
	}
	if err = <-slowDone; err != nil {
		t.Errorf("first lookup returned %v", err)
	}
}
