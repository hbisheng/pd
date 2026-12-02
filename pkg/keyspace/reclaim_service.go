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
	"fmt"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"golang.org/x/time/rate"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"

	mcsconstant "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keypath"
)

// Load small numeric ranges at a fixed pace to limit background etcd reads.
const (
	freeIDLoadPageBuckets   = 64
	freeIDLoadInterval      = time.Second
	freeIDInitRetryInterval = 10 * time.Second
)

type idReclaimConfig interface {
	IsIDReclaimEnabled() bool
	GetIDReclaimRateLimit() int
}

// freeIDService owns the bitmap cache and loader for one PD leadership term.
// Reclamation fills the bitmap; Create continues using the increasing allocator.
type freeIDService struct {
	ctx     context.Context
	cancel  context.CancelFunc
	done    chan struct{}
	ready   atomic.Bool
	bitmap  *freeIDBitmap
	limiter *rate.Limiter
}

type freeIDLeaderStore struct {
	freeIDBitmapStore
	leaderKey, leaderValue string
}

// RunInTxnWithConditions fences writes against the current PD leader key.
func (s *freeIDLeaderStore) RunInTxnWithConditions(ctx context.Context, conditions []clientv3.Cmp, f func(kv.Txn) error) error {
	guarded := append([]clientv3.Cmp{clientv3.Compare(clientv3.Value(s.leaderKey), "=", s.leaderValue)}, conditions...)
	return s.freeIDBitmapStore.RunInTxnWithConditions(ctx, guarded, f)
}

func keyspaceFreePrefix() string { return fmt.Sprintf("/pd/%d/keyspaces/free/", keypath.ClusterID()) }

// StartFreeIDService installs this leader's storage and applies the current config.
// Disabled reclamation performs no bitmap IO and starts no loader.
// Call StopFreeIDService when leadership ends.
func (manager *Manager) StartFreeIDService(backend kv.Base, leaderKey, leaderValue string) error {
	manager.freeIDLifecycleMu.Lock()
	defer manager.freeIDLifecycleMu.Unlock()
	manager.stopFreeIDServiceLocked()
	store, _ := backend.(freeIDBitmapStore)
	manager.freeIDStore = &freeIDLeaderStore{freeIDBitmapStore: store, leaderKey: leaderKey, leaderValue: leaderValue}
	if err := manager.updateFreeIDServiceLocked(); err != nil {
		manager.freeIDStore = nil
		return err
	}
	return nil
}

// updateFreeIDServiceLocked applies the effective config. Configuration saving
// stays in the server's existing path; bitmap IO runs in the background worker.
func (manager *Manager) updateFreeIDServiceLocked() error {
	reclaim, ok := manager.config.(idReclaimConfig)
	enabled := ok && reclaim.IsIDReclaimEnabled()
	service := manager.freeIDService.Load()
	start := enabled && service == nil && manager.freeIDStore != nil
	if start {
		if cluster, ok := manager.cluster.(interface{ IsServiceIndependent(string) bool }); ok && cluster.IsServiceIndependent(mcsconstant.SchedulingServiceName) {
			return errors.New("keyspace ID reclamation requires integrated scheduling")
		}
		store := manager.freeIDStore
		if store.freeIDBitmapStore == nil || store.leaderKey == "" || store.leaderValue == "" {
			return errors.New("keyspace ID reclamation requires revision-aware storage and a leader identity")
		}
		// Production uses a fixed 64-byte layout; changing it requires a migration.
		bitmap, err := newFreeIDBitmap(store, keyspaceFreePrefix(), defaultFreeIDBucketBytes)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithCancel(manager.ctx)
		service = &freeIDService{
			ctx: ctx, cancel: cancel, done: make(chan struct{}), bitmap: bitmap,
			limiter: rate.NewLimiter(rate.Limit(reclaim.GetIDReclaimRateLimit()), 1),
		}
	}
	if !enabled {
		manager.stopFreeIDServiceLocked()
	} else if start {
		manager.freeIDService.Store(service)
		go service.run()
	} else if service != nil {
		service.limiter.SetLimit(rate.Limit(reclaim.GetIDReclaimRateLimit()))
	}
	return nil
}

// run initializes the bitmap before admitting requests. Storage errors retry
// after 10 seconds; incompatible layouts stop the worker and leave it unready.
// Cancellation interrupts both the retry wait and normal loading.
func (s *freeIDService) run() {
	defer close(s.done)
	for s.ctx.Err() == nil {
		err := s.bitmap.initialize(s.ctx)
		if err == nil {
			s.ready.Store(true)
			_ = s.bitmap.runLoader(s.ctx, freeIDLoadPageBuckets, freeIDLoadInterval)
			return
		}
		if s.ctx.Err() != nil {
			return
		}
		if errors.Cause(err) == errFreeIDBitmapLayoutMismatch {
			log.Error("stopped keyspace ID reclamation initialization: incompatible bitmap layout", zap.Error(err))
			return
		}
		log.Warn("failed to initialize keyspace ID reclamation bitmap; retrying in 10 seconds", zap.Error(err))
		timer := time.NewTimer(freeIDInitRetryInterval)
		select {
		case <-s.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// StopFreeIDService cancels and joins the loader before a new leader cache is installed.
func (manager *Manager) StopFreeIDService() {
	manager.freeIDLifecycleMu.Lock()
	defer manager.freeIDLifecycleMu.Unlock()
	manager.freeIDStore = nil
	manager.stopFreeIDServiceLocked()
}

func (manager *Manager) stopFreeIDServiceLocked() {
	if service := manager.freeIDService.Swap(nil); service != nil {
		service.cancel()
		<-service.done
	}
}

// RequestKeyspaceReclaim handles an external reclamation request after checking
// the dynamic switch and rate limit. Every admitted attempt consumes a token,
// including deferred or failed reclamations. It returns true when the old metadata is
// removed and the ID is persisted as free; false means the request made no change.
func (manager *Manager) RequestKeyspaceReclaim(ctx context.Context, id uint32) (bool, error) {
	service := manager.freeIDService.Load()
	if service == nil || service.ctx.Err() != nil {
		return false, errors.New("keyspace ID reclamation is disabled")
	}
	if !service.ready.Load() {
		return false, errors.New("keyspace ID reclamation is initializing")
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(service.ctx, cancel)
	defer func() { stop(); cancel() }()
	if err := service.limiter.Wait(ctx); err != nil {
		return false, err
	}
	return manager.reclaimKeyspace(ctx, service.bitmap, id)
}

// rejectFreeID prevents explicit-ID Create from bypassing the bitmap claim.
// It is inactive when the service is disabled; the read joins the metadata txn.
func (manager *Manager) rejectFreeID(txn kv.Txn, id uint32) error {
	service := manager.freeIDService.Load()
	if service == nil {
		return nil
	}
	if !service.ready.Load() {
		return errors.New("keyspace ID reclamation is initializing")
	}
	width := uint32(service.bitmap.bucketBytes * 8)
	value, err := txn.Load(service.bitmap.bucketKey(id / width))
	if err != nil {
		return err
	}
	if value != "" && (len(value) != service.bitmap.bucketBytes || value[(id%width)/8]&(1<<(id%8)) != 0) {
		return errors.New("free keyspace IDs must be claimed through CreateKeyspace")
	}
	return nil
}
