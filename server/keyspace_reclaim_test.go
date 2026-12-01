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

package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/server/config"
)

func TestKeyspaceIDReclaimConfigPersistence(t *testing.T) {
	cfg := config.NewConfig()
	require.NoError(t, cfg.Adjust(nil, false))
	s := &Server{cfg: cfg, persistOptions: config.NewPersistOptions(cfg), storage: storage.NewStorageWithMemoryBackend()}
	s.keyspaceManager = keyspace.NewKeyspaceManager(t.Context(), nil, nil, nil, &cfg.Keyspace, nil, nil)
	require.NoError(t, s.persistOptions.Persist(s.storage))
	for _, enabled := range []bool{true, false} {
		old := s.persistOptions.GetKeyspaceConfig()
		next := old.Clone()
		next.EnableIDReclaim = enabled
		next.IDReclaimRateLimit = 17

		// The existing failed-save path restores the effective config.
		fp := "github.com/tikv/pd/server/config/persistFail"
		require.NoError(t, failpoint.Enable(fp, "return(true)"))
		err := s.SetKeyspaceConfig(old, next)
		require.NoError(t, failpoint.Disable(fp))
		require.ErrorContains(t, err, "fail to persist")
		require.Same(t, old, s.persistOptions.GetKeyspaceConfig())
		persisted := config.NewPersistOptions(cfg)
		require.NoError(t, persisted.Reload(s.storage))
		require.Equal(t, old, persisted.GetKeyspaceConfig())

		require.NoError(t, s.SetKeyspaceConfig(old, next))
		require.Same(t, next, s.persistOptions.GetKeyspaceConfig())
		require.NoError(t, persisted.Reload(s.storage))
		require.Equal(t, next, persisted.GetKeyspaceConfig())
		// Reload must keep the persisted setting even if startup values differ.
		s.cfg.Keyspace.EnableIDReclaim = !enabled
		s.cfg.Keyspace.IDReclaimRateLimit = 1
		s.loadKeyspaceConfig()
		require.Equal(t, next, s.GetKeyspaceConfig())
	}
	old := s.persistOptions.GetKeyspaceConfig()
	for _, limit := range []int{0, -1} {
		next := old.Clone()
		next.EnableIDReclaim = true
		next.IDReclaimRateLimit = limit
		require.ErrorContains(t, s.SetKeyspaceConfig(old, next), "rate limit must be positive")
		require.Same(t, old, s.persistOptions.GetKeyspaceConfig())
	}
}
