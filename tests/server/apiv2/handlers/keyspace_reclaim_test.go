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

package handlers

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

func TestKeyspaceReclaimAPI(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion")) })
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			ctx := t.Context()
			cluster, err := tests.NewTestCluster(ctx, 1, func(cfg *config.Config, _ string) {
				cfg.Keyspace.EnableIDReclaim = enabled
				cfg.PDServerCfg.KeyType = "txn"
			})
			require.NoError(t, err)
			defer cluster.Destroy()
			require.NoError(t, cluster.RunInitialServers())
			require.NotEmpty(t, cluster.WaitLeader())
			leader := cluster.GetLeaderServer()
			require.NoError(t, leader.BootstrapCluster())
			manager := leader.GetKeyspaceManager()
			if enabled {
				testutil.Eventually(require.New(t), func() bool {
					_, err := manager.RequestKeyspaceReclaim(ctx, 511)
					return err == nil
				})
			}
			ids := make([]uint32, 0, 2)
			for _, name := range []string{"deleted-a", "deleted-b"} {
				meta, err := manager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{Name: name, CreateTime: 1})
				require.NoError(t, err)
				ids = append(ids, meta.GetId())
				for _, state := range []keyspacepb.KeyspaceState{keyspacepb.KeyspaceState_DISABLED, keyspacepb.KeyspaceState_ARCHIVED, keyspacepb.KeyspaceState_TOMBSTONE} {
					_, err = manager.UpdateKeyspaceStateByID(meta.GetId(), state, 2)
					require.NoError(t, err)
				}
			}
			require.Equal(t, ids[0]+1, ids[1])
			// Supply the merged Region that makes the first ID eligible for reclamation.
			leader.GetRaftCluster().GetBasicCluster().PutRegion(core.NewRegionInfo(&metapb.Region{
				Id: 100, StartKey: keyspace.MakeRegionBound(ids[0]).TxnLeftBound,
				EndKey: keyspace.MakeRegionBound(ids[1]).TxnRightBound,
			}, nil))
			client := &http.Client{Timeout: 10 * time.Second}
			url := fmt.Sprintf("%s/pd/api/v2/keyspaces/id/%d/reclaim", leader.GetAddr(), ids[0])
			resp, err := client.Post(url, "application/json", nil)
			require.NoError(t, err)
			defer resp.Body.Close()
			if !enabled {
				require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
				_, err = manager.LoadKeyspace("deleted-a")
				require.NoError(t, err)
				return
			}
			require.Equal(t, http.StatusOK, resp.StatusCode)
			var result struct {
				Reclaimed bool `json:"reclaimed"`
			}
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
			require.True(t, result.Reclaimed)
			_, err = manager.LoadKeyspace("deleted-a")
			require.Error(t, err)
			_, err = manager.LoadKeyspace("deleted-b")
			require.NoError(t, err)
		})
	}
}

func TestKeyspaceReclaimDynamicConfigAPI(t *testing.T) {
	for _, members := range []int{1, 3} {
		t.Run(fmt.Sprintf("members=%d", members), func(t *testing.T) {
			re := require.New(t)
			cluster, err := tests.NewTestCluster(t.Context(), members)
			re.NoError(err)
			defer cluster.Destroy()
			re.NoError(cluster.RunInitialServers())
			re.NotEmpty(cluster.WaitLeader())
			leader := cluster.GetLeaderServer()
			re.NoError(leader.BootstrapCluster())
			client := &http.Client{Timeout: 10 * time.Second}
			post := func(path string, body []byte, status int) {
				t.Helper()
				resp, err := client.Post(leader.GetAddr()+path, "application/json", bytes.NewReader(body))
				re.NoError(err)
				content, err := io.ReadAll(resp.Body)
				re.NoError(resp.Body.Close())
				re.NoError(err)
				re.Equal(status, resp.StatusCode, string(content))
			}
			set := func(name string, value any, status int) {
				t.Helper()
				body, err := json.Marshal(map[string]any{"keyspace." + name: value})
				re.NoError(err)
				post("/pd/api/v1/config", body, status)
			}
			// A bucket-end ID exercises admission without needing a Region layout.
			check := func(enabled bool) {
				t.Helper()
				status := http.StatusServiceUnavailable
				if enabled {
					status = http.StatusOK
					testutil.Eventually(re, func() bool {
						_, err := leader.GetKeyspaceManager().RequestKeyspaceReclaim(t.Context(), 511)
						return err == nil
					})
				}
				post("/pd/api/v2/keyspaces/id/511/reclaim", nil, status)
				re.Equal(enabled, leader.GetServer().GetKeyspaceConfig().EnableIDReclaim)
			}
			check(false)
			fp := "github.com/tikv/pd/server/config/persistFail"
			re.NoError(failpoint.Enable(fp, "return(true)"))
			set("enable-id-reclaim", true, http.StatusBadRequest)
			re.NoError(failpoint.Disable(fp))
			check(false)
			set("enable-id-reclaim", true, http.StatusOK)
			check(true)
			set("id-reclaim-rate-limit", 0, http.StatusBadRequest)
			set("id-reclaim-rate-limit", 17, http.StatusOK)
			re.NoError(failpoint.Enable(fp, "return(true)"))
			set("enable-id-reclaim", false, http.StatusBadRequest)
			re.NoError(failpoint.Disable(fp))
			check(true)
			set("enable-id-reclaim", false, http.StatusOK)
			check(false)
			set("enable-id-reclaim", true, http.StatusOK)

			if members == 1 {
				// Recreate the process with default-off startup config; persisted config wins.
				startup := leader.GetConfig().Clone()
				startup.Keyspace.EnableIDReclaim = false
				startup.Keyspace.IDReclaimRateLimit = 10
				re.NoError(leader.Stop())
				leader, err = tests.NewTestServer(t.Context(), startup, nil)
				re.NoError(err)
				re.NoError(leader.Run())
				defer func() { re.NoError(leader.Stop()) }()
				testutil.Eventually(re, func() bool { return leader.GetServer().GetMember().IsServing() })
			} else {
				// The new leader reloads persisted config before starting its service.
				previous := leader
				re.NoError(previous.ResignLeaderWithRetry())
				re.NotEmpty(cluster.WaitLeader())
				leader = cluster.GetLeaderServer()
				re.NotSame(previous, leader)
			}
			check(true)
			re.Equal(17, leader.GetServer().GetKeyspaceConfig().IDReclaimRateLimit)
			set("enable-id-reclaim", false, http.StatusOK)
			check(false)
		})
	}
}
