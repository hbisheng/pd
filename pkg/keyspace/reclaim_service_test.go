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
	"github.com/tikv/pd/pkg/utils/etcdutil"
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
	seedReclaimMeta(t, m, 42, keyspacepb.KeyspaceState_TOMBSTONE)
	seedReclaimMeta(t, m, 43, keyspacepb.KeyspaceState_TOMBSTONE)
	cluster.PutRegion(reclaimRegion(42, 43))
	reclaimed, err := m.RequestKeyspaceReclaim(m.ctx, 42)
	require.NoError(t, err)
	require.True(t, reclaimed)
	counted := &freeIDReadStore{Base: backend}
	m.store.(*endpoint.StorageEndpoint).Base = counted
	require.NoError(t, failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion")) })
	meta, err := m.CreateKeyspace(&CreateKeyspaceRequest{Name: "fresh", CreateTime: 10})
	require.NoError(t, err)
	require.Equal(t, uint32(1), meta.GetId())
	require.Zero(t, counted.reads, "fresh allocation must not read the free bitmap")

	id, free := m.freeIDService.Load().bitmap.candidates().Next()
	require.True(t, free)
	require.Equal(t, uint32(42), id, "ordinary Create must leave the free pool unchanged")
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
	_, client, cleanup := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(cleanup)
	backend := kv.NewEtcdKVBase(client)
	for _, tc := range []struct {
		name, layout string
		cancel       bool
	}{
		{name: "temporary error recovers"},
		{name: "cancellation interrupts retry", cancel: true},
		{name: "incompatible format stops", layout: "v2:64"},
		{name: "incompatible bucket size stops", layout: "v1:128"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			store := &bitmapTestStore{freeIDBitmapStore: backend}
			bitmap, err := newFreeIDBitmap(store, "/"+t.Name()+"/", defaultFreeIDBucketBytes)
			require.NoError(t, err)
			if tc.layout != "" {
				require.NoError(t, backend.Save(bitmap.prefix+"layout", tc.layout))
			}
			attempted := make(chan time.Time, 1)
			store.beforeRead = func() error {
				if store.reads == 1 {
					attempted <- time.Now()
					if tc.layout == "" {
						return context.DeadlineExceeded
					}
				}
				return nil
			}
			service := &freeIDService{ctx: ctx, cancel: cancel, done: make(chan struct{}), bitmap: bitmap}
			go service.run()
			t.Cleanup(func() { cancel(); <-service.done })
			var first time.Time
			select {
			case first = <-attempted:
			case <-time.After(2 * time.Second):
				t.Fatal("initialization did not run")
			}
			// Admission stays closed until initialization succeeds.
			m := &Manager{ctx: ctx}
			m.freeIDService.Store(service)
			require.ErrorContains(t, m.rejectFreeID(nil, 42), "initializing")
			_, err = m.RequestKeyspaceReclaim(ctx, 42)
			require.ErrorContains(t, err, "initializing")
			if tc.layout == "" && !tc.cancel {
				require.Eventually(t, service.ready.Load, 15*time.Second, 10*time.Millisecond)
				require.GreaterOrEqual(t, time.Since(first), 10*time.Second)
				// Initialization hands off to the existing page loader.
				testutil.Eventually(require.New(t), func() bool {
					bitmap.mu.Lock()
					defer bitmap.mu.Unlock()
					return bitmap.nextLoad > 0
				})
				return
			}
			if tc.cancel {
				// Both disable and leader exit cancel this context; their wiring is
				// covered by the service lifecycle tests above.
				select {
				case <-service.done:
					t.Fatal("temporary error unexpectedly stopped initialization")
				case <-time.After(100 * time.Millisecond):
				}
				cancel()
			}
			select {
			case <-service.done:
			case <-time.After(2 * time.Second):
				t.Fatal("initialization did not stop")
			}
			require.Equal(t, 1, store.reads)
			require.False(t, service.ready.Load())
		})
	}
}
