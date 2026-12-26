// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Package sqlstore contains an SQL-backed implementation of the interfaces in the store package.
package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/util/exslices"
	"golang.org/x/sync/singleflight"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

type CachedLIDMap struct {
	db *dbutil.Database

	pnToLIDCache map[string]string
	lidToPNCache map[string]string
	cacheFilled  bool
	// cacheVersion changes whenever a write updates the cache. Lookups use it to
	// avoid caching a result that was read before the write.
	cacheVersion uint64
	// lidCacheLock guards the fields above. It must not be held during database
	// calls, as the cache is shared by all devices in the container.
	lidCacheLock sync.RWMutex

	// writeLock is held from the start of a write until the cache is updated,
	// so that the cache is updated in the same order as the database.
	// It must be acquired before lidCacheLock.
	writeLock sync.Mutex
	lookups   singleflight.Group
}

var _ store.LIDStore = (*CachedLIDMap)(nil)

func NewCachedLIDMap(db *dbutil.Database) *CachedLIDMap {
	return &CachedLIDMap{
		db: db,

		pnToLIDCache: make(map[string]string),
		lidToPNCache: make(map[string]string),
	}
}

// lidMappingBatchSize limits how long a write can make other writers wait.
const lidMappingBatchSize = 100

const (
	deleteExistingLIDMappingQuery = `DELETE FROM whatsmeow_lid_map WHERE (lid<>$1 AND pn=$2)`
	putLIDMappingQuery            = `
		INSERT INTO whatsmeow_lid_map (lid, pn)
		VALUES ($1, $2)
		ON CONFLICT (lid) DO UPDATE SET pn=excluded.pn WHERE whatsmeow_lid_map.pn<>excluded.pn
	`
	putLIDMappingIfAbsentQuery = `
		INSERT INTO whatsmeow_lid_map (lid, pn)
		VALUES ($1, $2)
		ON CONFLICT DO NOTHING
	`
	getLIDForPNQuery       = `SELECT lid FROM whatsmeow_lid_map WHERE pn=$1`
	getPNForLIDQuery       = `SELECT pn FROM whatsmeow_lid_map WHERE lid=$1`
	getAllLIDMappingsQuery = `SELECT lid, pn FROM whatsmeow_lid_map`
)

var convertLIDRow = dbutil.ConvertRowFn[store.LIDMapping](func(rows dbutil.Scannable) (store.LIDMapping, error) {
	var lidUser, pnUser string
	err := rows.Scan(&lidUser, &pnUser)
	if err != nil {
		return store.LIDMapping{}, err
	}
	return store.LIDMapping{
		LID: types.JID{User: lidUser, Server: types.DefaultUserServer},
		PN:  types.JID{User: pnUser, Server: types.DefaultUserServer},
	}, nil
})

func (s *CachedLIDMap) FillCache(ctx context.Context) error {
	s.writeLock.Lock()
	defer s.writeLock.Unlock()
	mappings, err := convertLIDRow.NewRowIter(s.db.Query(ctx, getAllLIDMappingsQuery)).AsList()
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	s.cacheFilled = err == nil
	if err != nil {
		return err
	}
	for _, mapping := range mappings {
		cacheMapping(s.pnToLIDCache, s.lidToPNCache, mapping.PN.User, mapping.LID.User)
	}
	return nil
}

// cacheMapping stores a mapping in both directions and removes the entries it replaces.
func cacheMapping(sourceToTarget, targetToSource map[string]string, source, target string) {
	oldTarget := sourceToTarget[source]
	oldSource := targetToSource[target]
	sourceToTarget[source] = target
	targetToSource[target] = source
	if oldSource != "" && oldSource != source && sourceToTarget[oldSource] == target {
		delete(sourceToTarget, oldSource)
	}
	if oldTarget != "" && oldTarget != target && targetToSource[oldTarget] == source {
		delete(targetToSource, oldTarget)
	}
}

// getCached returns the cached target for the given source. If ok is false, the database needs to be checked.
func (s *CachedLIDMap) getCached(source string, sourceToTarget map[string]string) (target string, ok bool, version uint64) {
	s.lidCacheLock.RLock()
	defer s.lidCacheLock.RUnlock()
	target, ok = sourceToTarget[source]
	return target, ok || s.cacheFilled, s.cacheVersion
}

func (s *CachedLIDMap) lookupLIDMapping(ctx context.Context, source, query string, sourceToTarget, targetToSource map[string]string) (string, error) {
	target, ok, version := s.getCached(source, sourceToTarget)
	if ok {
		return target, nil
	}
	err := s.db.QueryRow(ctx, query, source).Scan(&target)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	if s.cacheVersion != version {
		return target, nil
	}
	if target == "" {
		sourceToTarget[source] = ""
	} else {
		cacheMapping(sourceToTarget, targetToSource, source, target)
	}
	return target, nil
}

func (s *CachedLIDMap) getLIDMapping(ctx context.Context, source types.JID, targetServer, query string, sourceToTarget, targetToSource map[string]string) (types.JID, error) {
	targetUser, ok, _ := s.getCached(source.User, sourceToTarget)
	if !ok {
		lookup := func() (any, error) {
			return s.lookupLIDMapping(ctx, source.User, query, sourceToTarget, targetToSource)
		}
		var res singleflight.Result
		select {
		case res = <-s.lookups.DoChan(query+source.User, lookup):
		case <-ctx.Done():
			// The shared query runs with the context of whoever started it.
			return types.JID{}, ctx.Err()
		}
		if res.Err != nil && res.Shared {
			// The query may have failed because the context of another caller was canceled.
			res.Val, res.Err = lookup()
		}
		if res.Err != nil {
			return types.JID{}, res.Err
		}
		targetUser = res.Val.(string)
	}
	if targetUser == "" {
		return types.JID{}, nil
	}
	return types.JID{User: targetUser, Device: source.Device, Server: targetServer}, nil
}

func (s *CachedLIDMap) GetLIDForPN(ctx context.Context, pn types.JID) (types.JID, error) {
	if pn.Server != types.DefaultUserServer {
		return types.JID{}, fmt.Errorf("invalid GetLIDForPN call with non-PN JID %s", pn)
	}
	return s.getLIDMapping(
		ctx, pn, types.HiddenUserServer, getLIDForPNQuery,
		s.pnToLIDCache, s.lidToPNCache,
	)
}

func (s *CachedLIDMap) GetPNForLID(ctx context.Context, lid types.JID) (types.JID, error) {
	if lid.Server != types.HiddenUserServer {
		return types.JID{}, fmt.Errorf("invalid GetPNForLID call with non-LID JID %s", lid)
	}
	return s.getLIDMapping(
		ctx, lid, types.DefaultUserServer, getPNForLIDQuery,
		s.lidToPNCache, s.pnToLIDCache,
	)
}

func (s *CachedLIDMap) GetManyLIDsForPNs(ctx context.Context, pns []types.JID) (map[types.JID]types.JID, error) {
	if len(pns) == 0 {
		return nil, nil
	}

	result := make(map[types.JID]types.JID, len(pns))

	s.lidCacheLock.RLock()
	missingPNs := make([]string, 0, len(pns))
	missingPNDevices := make(map[string][]types.JID)
	for _, pn := range pns {
		if pn.Server != types.DefaultUserServer {
			continue
		}
		if lidUser, ok := s.pnToLIDCache[pn.User]; ok && lidUser != "" {
			result[pn] = types.JID{User: lidUser, Device: pn.Device, Server: types.HiddenUserServer}
		} else if !s.cacheFilled {
			missingPNs = append(missingPNs, pn.User)
			missingPNDevices[pn.User] = append(missingPNDevices[pn.User], pn)
		}
	}
	version := s.cacheVersion
	s.lidCacheLock.RUnlock()

	if len(missingPNs) == 0 {
		return result, nil
	}

	var res dbutil.RowIter[store.LIDMapping]
	if s.db.Dialect == dbutil.Postgres && PostgresArrayWrapper != nil {
		res = convertLIDRow.NewRowIter(s.db.Query(
			ctx,
			`SELECT lid, pn FROM whatsmeow_lid_map WHERE pn = ANY($1)`,
			PostgresArrayWrapper(missingPNs),
		))
	} else {
		placeholders := make([]string, len(missingPNs))
		for i := range missingPNs {
			placeholders[i] = fmt.Sprintf("$%d", i+1)
		}
		res = convertLIDRow.NewRowIter(s.db.Query(
			ctx,
			fmt.Sprintf(`SELECT lid, pn FROM whatsmeow_lid_map WHERE pn IN (%s)`, strings.Join(placeholders, ",")),
			exslices.CastToAny(missingPNs)...,
		))
	}
	mappings, err := res.AsList()
	if err != nil {
		return result, err
	}
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	for _, mapping := range mappings {
		if s.cacheVersion == version {
			cacheMapping(s.pnToLIDCache, s.lidToPNCache, mapping.PN.User, mapping.LID.User)
		}
		for _, dev := range missingPNDevices[mapping.PN.User] {
			lidDev := dev
			lidDev.Server = types.HiddenUserServer
			lidDev.User = mapping.LID.User
			result[dev] = lidDev
		}
	}
	return result, nil
}

func (s *CachedLIDMap) PutLIDMapping(ctx context.Context, lid, pn types.JID) error {
	if lid.Server != types.HiddenUserServer || pn.Server != types.DefaultUserServer {
		return fmt.Errorf("invalid PutLIDMapping call %s/%s", lid, pn)
	}
	// Check the database before writing, so that storing a known mapping doesn't have to wait for other writers.
	existingLID, err := s.GetLIDForPN(ctx, pn)
	if err != nil {
		return err
	} else if existingLID.User == lid.User {
		return nil
	}
	return s.writeLIDMappings(ctx, []store.LIDMapping{{LID: lid, PN: pn}}, false)
}

func (s *CachedLIDMap) PutManyLIDMappings(ctx context.Context, mappings []store.LIDMapping) error {
	return s.putManyLIDMappings(ctx, mappings, false)
}

// PutManyLIDMappingsIfAbsent stores LID-PN mappings like PutManyLIDMappings,
// but never overwrites: a pair is only inserted if neither its LID nor its PN
// is mapped yet. This is meant for point-in-time sources like history sync
// payloads, which reflect what the syncing device knew at some moment in the
// past and may therefore carry mappings older than what was already learned
// from live server sources (usync queries, group info, notifications).
func (s *CachedLIDMap) PutManyLIDMappingsIfAbsent(ctx context.Context, mappings []store.LIDMapping) error {
	return s.putManyLIDMappings(ctx, mappings, true)
}

func (s *CachedLIDMap) putManyLIDMappings(ctx context.Context, mappings []store.LIDMapping, ifAbsent bool) error {
	mappings = slices.DeleteFunc(mappings, func(mapping store.LIDMapping) bool {
		if mapping.LID.Server != types.HiddenUserServer || mapping.PN.Server != types.DefaultUserServer {
			zerolog.Ctx(ctx).Debug().
				Stringer("entry_lid", mapping.LID).
				Stringer("entry_pn", mapping.PN).
				Bool("if_absent", ifAbsent).
				Msg("Ignoring invalid entry in PutManyLIDMappings")
			return true
		}
		return false
	})
	mappings = exslices.DeduplicateUnsortedOverwrite(s.deleteCachedMappings(mappings, ifAbsent))
	for _, batch := range batchLIDMappings(mappings) {
		pns := make([]types.JID, len(batch))
		for i, mapping := range batch {
			pns[i] = mapping.PN
		}
		existing, err := s.GetManyLIDsForPNs(ctx, pns)
		if err != nil {
			return err
		}
		batch = slices.DeleteFunc(batch, func(mapping store.LIDMapping) bool {
			lid, ok := existing[mapping.PN]
			return ok && (ifAbsent || lid.User == mapping.LID.User)
		})
		err = s.writeLIDMappings(ctx, batch, ifAbsent)
		if err != nil {
			return err
		}
	}
	return nil
}

// deleteCachedMappings removes the mappings that don't need to be written according to the cache.
func (s *CachedLIDMap) deleteCachedMappings(mappings []store.LIDMapping, ifAbsent bool) []store.LIDMapping {
	s.lidCacheLock.RLock()
	defer s.lidCacheLock.RUnlock()
	return slices.DeleteFunc(mappings, func(mapping store.LIDMapping) bool {
		cachedLID, ok := s.pnToLIDCache[mapping.PN.User]
		if ifAbsent {
			// Empty cached values are cached misses, not existing mappings.
			return cachedLID != "" || s.lidToPNCache[mapping.LID.User] != ""
		}
		return ok && cachedLID == mapping.LID.User
	})
}

// batchLIDMappings splits mappings into batches that are written in separate transactions.
//
// A transaction keeps its rows locked until it's committed, so the batches are
// sorted to prevent two processes writing the same mappings from deadlocking.
// If multiple entries have the same LID or phone number, the result depends on
// their order, so those are written one by one in the original order instead.
func batchLIDMappings(mappings []store.LIDMapping) (batches [][]store.LIDMapping) {
	count := make(map[types.JID]int, len(mappings)*2)
	for _, mapping := range mappings {
		count[mapping.LID.ToNonAD()]++
		count[mapping.PN.ToNonAD()]++
	}
	mappings = slices.DeleteFunc(mappings, func(mapping store.LIDMapping) bool {
		if count[mapping.LID.ToNonAD()] == 1 && count[mapping.PN.ToNonAD()] == 1 {
			return false
		}
		batches = append(batches, []store.LIDMapping{mapping})
		return true
	})
	slices.SortFunc(mappings, func(a, b store.LIDMapping) int {
		return cmp.Or(strings.Compare(a.LID.User, b.LID.User), strings.Compare(a.PN.User, b.PN.User))
	})
	return slices.AppendSeq(batches, slices.Chunk(mappings, lidMappingBatchSize))
}

// writeLIDMappings writes the given mappings in a single transaction and caches them after it's committed.
func (s *CachedLIDMap) writeLIDMappings(ctx context.Context, mappings []store.LIDMapping, ifAbsent bool) error {
	if len(mappings) == 0 {
		return nil
	}
	s.writeLock.Lock()
	defer s.writeLock.Unlock()
	// Another writer may have stored the same mappings while this one was waiting.
	mappings = s.deleteCachedMappings(mappings, ifAbsent)
	if len(mappings) == 0 {
		return nil
	}
	written := make([]store.LIDMapping, 0, len(mappings))
	err := s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, mapping := range mappings {
			ok, err := s.writeLIDMapping(ctx, mapping.LID.User, mapping.PN.User, ifAbsent)
			if err != nil {
				return err
			} else if ok {
				written = append(written, mapping)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	s.cacheVersion++
	for _, mapping := range written {
		cacheMapping(s.pnToLIDCache, s.lidToPNCache, mapping.PN.User, mapping.LID.User)
	}
	return nil
}

func (s *CachedLIDMap) writeLIDMapping(ctx context.Context, lid, pn string, ifAbsent bool) (bool, error) {
	if ifAbsent {
		res, err := s.db.Exec(ctx, putLIDMappingIfAbsentQuery, lid, pn)
		if err != nil {
			return false, err
		}
		// Only cache pairs that actually landed: on conflict the DB kept
		// an existing row that may disagree with this pair.
		rowCount, err := res.RowsAffected()
		return rowCount > 0, err
	}
	_, err := s.db.Exec(ctx, deleteExistingLIDMappingQuery, lid, pn)
	if err != nil {
		return false, err
	}
	_, err = s.db.Exec(ctx, putLIDMappingQuery, lid, pn)
	return err == nil, err
}
