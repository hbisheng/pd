// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package keyspace

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/server/config"
)

const reclaimTestLeaderKey = "/reclaim-test-leader"

func newReclaimServiceFixture(t *testing.T) (*Manager, *mockcluster.Cluster, kv.Base) {
	t.Helper()
	m, _, cluster, _ := newReclaimFixture(t)
	store := m.store.(*endpoint.StorageEndpoint)
	m.kgm = NewKeyspaceGroupManager(m.ctx, store, nil)
	require.NoError(t, m.kgm.Bootstrap(m.ctx))
	m.config = &config.KeyspaceConfig{
		EnableIDReclaim:          true,
		IDReclaimRateLimit:       100,
		WaitRegionSplitTimeout:   typeutil.NewDuration(time.Second),
		CheckRegionSplitInterval: typeutil.NewDuration(time.Millisecond),
	}
	require.NoError(t, store.Save(reclaimTestLeaderKey, "leader"))
	require.NoError(t, m.StartFreeIDService(store.Base, reclaimTestLeaderKey, "leader"))
	t.Cleanup(m.StopFreeIDService)
	testutil.Eventually(require.New(t), m.freeIDService.Load().ready.Load)
	return m, cluster, store.Base
}

func reclaimForReuse(t *testing.T, m *Manager, cluster *mockcluster.Cluster) {
	t.Helper()
	const first, last uint32 = 42, 43
	for id := first; id <= last; id++ {
		seedReclaimMeta(t, m, id, keyspacepb.KeyspaceState_TOMBSTONE)
	}
	cluster.PutRegion(reclaimRegion(first, last))
	for id := first; id < last; id++ {
		ok, err := m.RequestKeyspaceReclaim(m.ctx, id)
		require.NoError(t, err)
		require.True(t, ok)
	}
}

func TestIDReclaimDisabledHasNoStorageEffects(t *testing.T) {
	m, _, _, _ := newReclaimFixture(t)
	m.config = &config.KeyspaceConfig{}
	require.NoError(t, m.StartFreeIDService(nil, "", ""))
	require.Nil(t, m.freeIDService.Load())
	_, err := m.RequestKeyspaceReclaim(m.ctx, 42)
	require.ErrorContains(t, err, "disabled")
	// Explicit-ID checks add no storage reads when reclamation is off.
	require.NoError(t, m.rejectFreeID(nil, 42))
	store := m.store.(*endpoint.StorageEndpoint)
	m.kgm = NewKeyspaceGroupManager(m.ctx, store, nil)
	require.NoError(t, m.kgm.Bootstrap(m.ctx))
	require.NoError(t, failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion")) })
	meta, err := m.CreateKeyspace(&CreateKeyspaceRequest{Name: "ordinary", CreateTime: 10})
	require.NoError(t, err)
	require.Equal(t, uint32(1), meta.GetId())
	require.Equal(t, keyspacepb.KeyspaceState_ENABLED, meta.State)
	keys, _, err := store.LoadRange(keyspaceFreePrefix(), keyspaceFreePrefix()+"~", 1)
	require.NoError(t, err)
	require.Empty(t, keys)
}

func TestReclaimServiceKeepsCreateOnIncreasingAllocator(t *testing.T) {
	m, cluster, _ := newReclaimServiceFixture(t)
	reclaimForReuse(t, m, cluster)
	require.NoError(t, failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion")) })
	meta, err := m.CreateKeyspace(&CreateKeyspaceRequest{Name: "after-reclaim", CreateTime: 10})
	require.NoError(t, err)
	require.Equal(t, uint32(1), meta.GetId())
	id, free := m.freeIDService.Load().bitmap.candidates().Next()
	require.True(t, free)
	require.Equal(t, uint32(42), id)
	// Explicit-ID Create must leave the free pool to its allocator.
	id = 42
	_, err = m.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{ID: &id, Name: "bypass", CreateTime: 10})
	require.ErrorContains(t, err, "must be claimed")
}

func TestReclaimServiceRejectsOldLeader(t *testing.T) {
	m, cluster, backend := newReclaimServiceFixture(t)
	seedReclaimMeta(t, m, 42, keyspacepb.KeyspaceState_TOMBSTONE)
	seedReclaimMeta(t, m, 43, keyspacepb.KeyspaceState_TOMBSTONE)
	cluster.PutRegion(reclaimRegion(42, 43))
	require.NoError(t, backend.Save(reclaimTestLeaderKey, "next-leader"))
	reclaimed, err := m.RequestKeyspaceReclaim(m.ctx, 42)
	require.Error(t, err)
	require.False(t, reclaimed)
	meta, _, err := m.store.LoadKeyspaceMetaWithRevision(m.ctx, 42)
	require.NoError(t, err)
	require.NotNil(t, meta)
	old := m.freeIDService.Load()
	m.StopFreeIDService()
	require.Error(t, old.ctx.Err())
	require.NoError(t, m.StartFreeIDService(backend, reclaimTestLeaderKey, "next-leader"))
	testutil.Eventually(require.New(t), m.freeIDService.Load().ready.Load)
	reclaimed, err = m.RequestKeyspaceReclaim(m.ctx, 42)
	require.NoError(t, err)
	require.True(t, reclaimed)
}

// Track bucket reads in the metadata transaction independently of the loader.
type freeIDReadStore struct {
	kv.Base
	reads int
}

type freeIDReadTxn struct {
	kv.Txn
	store *freeIDReadStore
}

func (s *freeIDReadStore) RunInTxn(ctx context.Context, f func(kv.Txn) error) error {
	return s.Base.RunInTxn(ctx, func(txn kv.Txn) error { return f(&freeIDReadTxn{Txn: txn, store: s}) })
}

func (txn *freeIDReadTxn) Load(key string) (string, error) {
	if strings.HasPrefix(key, keyspaceFreePrefix()+"buckets/") {
		txn.store.reads++
	}
	return txn.Txn.Load(key)
}

func TestReclaimServiceChecksFreeBitsOnlyForExplicitIDs(t *testing.T) {
	m, cluster, backend := newReclaimServiceFixture(t)
	reclaimForReuse(t, m, cluster)
	counted := &freeIDReadStore{Base: backend}
	m.store.(*endpoint.StorageEndpoint).Base = counted
	require.NoError(t, failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion")) })
	meta, err := m.CreateKeyspace(&CreateKeyspaceRequest{Name: "fresh", CreateTime: 10})
	require.NoError(t, err)
	require.Equal(t, uint32(1), meta.GetId())
	require.Zero(t, counted.reads, "fresh allocation must not read the free bitmap")

	id := uint32(42)
	_, err = m.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{ID: &id, Name: "bypass", CreateTime: 10})
	require.ErrorContains(t, err, "free keyspace IDs must be claimed")
	require.Equal(t, 1, counted.reads)
	current, _, err := endpoint.NewStorageEndpoint(backend, nil).LoadKeyspaceMetaWithRevision(m.ctx, id)
	require.NoError(t, err)
	require.Nil(t, current)
}

func TestReclaimServiceDynamicConfig(t *testing.T) {
	m, _, _ := newReclaimServiceFixture(t)
	initial := m.freeIDService.Load()
	cfg := m.config.(*config.KeyspaceConfig).Clone()
	cfg.IDReclaimRateLimit = 17
	m.UpdateConfig(cfg)
	require.Same(t, initial, m.freeIDService.Load(), "changing the rate must preserve the limiter and cache")
	require.Equal(t, rate.Limit(17), initial.limiter.Limit())
	require.Equal(t, 1, initial.limiter.Burst())

	cfg = cfg.Clone()
	cfg.EnableIDReclaim = false
	m.UpdateConfig(cfg)
	require.Nil(t, m.freeIDService.Load())
	require.ErrorIs(t, initial.ctx.Err(), context.Canceled)
	select {
	case <-initial.done:
	default:
		t.Fatal("disabling must join the loader")
	}
	require.NoError(t, m.rejectFreeID(nil, 42), "disabled mode must not read the bitmap")
	_, err := m.RequestKeyspaceReclaim(m.ctx, 42)
	require.ErrorContains(t, err, "disabled")

	cfg = cfg.Clone()
	cfg.EnableIDReclaim = true
	m.UpdateConfig(cfg)
	testutil.Eventually(require.New(t), m.freeIDService.Load().ready.Load)
	require.NotSame(t, initial, m.freeIDService.Load())
	require.Equal(t, rate.Limit(17), m.freeIDService.Load().limiter.Limit())
	require.Equal(t, 1, m.freeIDService.Load().limiter.Burst())

	// A config update after step-down must not recreate a leader-local service.
	m.StopFreeIDService()
	m.UpdateConfig(cfg)
	require.Nil(t, m.freeIDService.Load())
}

func TestReclaimServiceInitializationRetryAndStop(t *testing.T) {
	for _, tc := range []struct {
		name, layout, stop string
	}{
		{name: "temporary error recovers"},
		{name: "disable interrupts retry", stop: "disable"},
		{name: "leader exit interrupts retry", stop: "leader"},
		{name: "incompatible format stops", layout: "v2:64"},
		{name: "incompatible bucket size stops", layout: "v1:128"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, _, backend := newReclaimServiceFixture(t)
			cfg := m.config.(*config.KeyspaceConfig).Clone()
			cfg.EnableIDReclaim = false
			m.UpdateConfig(cfg)
			if tc.layout != "" {
				require.NoError(t, backend.Save(keyspaceFreePrefix()+"layout", tc.layout))
			}
			attempts := make(chan time.Time, 2)
			store := &bitmapTestStore{freeIDBitmapStore: m.freeIDStore.freeIDBitmapStore}
			store.beforeRead = func() error {
				if store.reads <= 2 {
					attempts <- time.Now()
				}
				if tc.layout == "" && store.reads == 1 {
					return context.DeadlineExceeded
				}
				return nil
			}
			m.freeIDStore.freeIDBitmapStore = store
			cfg = cfg.Clone()
			cfg.EnableIDReclaim = true
			m.UpdateConfig(cfg)
			service := m.freeIDService.Load()
			waitAttempt := func() time.Time {
				t.Helper()
				select {
				case at := <-attempts:
					return at
				case <-time.After(15 * time.Second):
					t.Fatal("initialization did not run")
					return time.Time{}
				}
			}
			first := waitAttempt()
			require.False(t, service.ready.Load())
			require.ErrorContains(t, m.rejectFreeID(nil, 42), "initializing")
			_, err := m.RequestKeyspaceReclaim(m.ctx, 42)
			require.ErrorContains(t, err, "initializing")
			switch {
			case tc.layout != "":
				// A closed done channel proves the worker will make no further attempts.
				select {
				case <-service.done:
				case <-time.After(2 * time.Second):
					t.Fatal("incompatible layout did not stop initialization")
				}
				require.Equal(t, 1, store.reads)
				require.False(t, service.ready.Load())
			case tc.stop != "":
				// Let the failed attempt enter its retry wait before stopping.
				select {
				case <-service.done:
					t.Fatal("temporary error unexpectedly stopped initialization")
				case <-time.After(100 * time.Millisecond):
				}
				started := time.Now()
				if tc.stop == "disable" {
					cfg = cfg.Clone()
					cfg.EnableIDReclaim = false
					m.UpdateConfig(cfg)
				} else {
					m.StopFreeIDService()
				}
				require.Less(t, time.Since(started), 2*time.Second, "stop must interrupt the 10-second wait")
				require.Equal(t, 1, store.reads)
				require.False(t, service.ready.Load())
				require.Nil(t, m.freeIDService.Load())
				require.ErrorIs(t, service.ctx.Err(), context.Canceled)
			default:
				elapsed := waitAttempt().Sub(first)
				require.GreaterOrEqual(t, elapsed, 10*time.Second)
				t.Logf("initialization retry interval: %s", elapsed)
				testutil.Eventually(require.New(t), service.ready.Load)
				// Initialization hands off to the unchanged one-second page loader.
				require.Equal(t, time.Second, freeIDLoadInterval)
				testutil.Eventually(require.New(t), func() bool {
					service.bitmap.mu.Lock()
					defer service.bitmap.mu.Unlock()
					return service.bitmap.nextLoad > 0
				})
			}
		})
	}
}
