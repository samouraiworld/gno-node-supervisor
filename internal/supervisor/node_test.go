package supervisor

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gnolang/gno/tm2/pkg/bft/config"
	sm "github.com/gnolang/gno/tm2/pkg/bft/state"
	"github.com/gnolang/gno/tm2/pkg/bft/store"
	"github.com/gnolang/gno/tm2/pkg/bft/types"
	dbm "github.com/gnolang/gno/tm2/pkg/db"
	"github.com/gnolang/gno/tm2/pkg/db/pebbledb"
)

func init() {
	// A gnoland built with the goleveldb tag accepts db_backend = "goleveldb";
	// register the name so the config validates and OpenNode's own check is
	// the one that answers.
	dbm.InternalRegisterDBCreator(dbm.GoLevelDBBackend, func(string, string) (dbm.DB, error) {
		panic("not opened in tests")
	}, false)
}

func writeNodeConfig(t *testing.T, dataDir string, edit func(*config.Config)) {
	t.Helper()
	cfg := config.DefaultConfig()
	if edit != nil {
		edit(cfg)
	}
	require.NoError(t, os.MkdirAll(filepath.Join(dataDir, "config"), 0o755))
	require.NoError(t, config.WriteConfigFile(filepath.Join(dataDir, "config", "config.toml"), cfg))
}

func TestCommittedHeight(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	writeNodeConfig(t, dataDir, nil)

	n, err := OpenNode(dataDir)
	require.NoError(t, err)
	h, err := n.CommittedHeight()
	require.NoError(t, err)
	assert.Equal(t, int64(0), h, "fresh node")
	_, err = os.Stat(filepath.Join(dataDir, "db"))
	assert.ErrorIs(t, err, os.ErrNotExist, "reading the height must not create the database")

	// Save the state the way tm2 does after committing a block.
	db, err := pebbledb.NewPebbleDB("state", filepath.Join(dataDir, "db"))
	require.NoError(t, err)
	sm.SaveState(db, sm.State{ChainID: testChainID, InitialHeight: 1, LastBlockHeight: 36300})
	require.NoError(t, db.Close())

	h, err = n.CommittedHeight()
	require.NoError(t, err)
	assert.Equal(t, int64(36300), h)

	require.NoError(t, n.CheckChain(testChainID))
	assert.ErrorContains(t, n.CheckChain("gnoland-1"), `is for chain "test-chain-1"`)
}

func TestCommittedHeightNoConfigYet(t *testing.T) {
	t.Parallel()
	// gnoland start --lazy writes the config on first start: tm2's defaults
	// apply until then.
	dataDir := t.TempDir()
	n, err := OpenNode(dataDir)
	require.NoError(t, err)
	h, err := n.CommittedHeight()
	require.NoError(t, err)
	assert.Equal(t, int64(0), h)
}

func TestOpenNodeRefuses(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		edit func(*config.Config)
		want string
	}{
		"config halt_height":  {func(c *config.Config) { c.HaltHeight = 1000 }, "halt_height is 1000"},
		"skip_upgrade_height": {func(c *config.Config) { c.SkipUpgradeHeight = 1183000 }, "skip_upgrade_height is 1183000"},
		"other db backend":    {func(c *config.Config) { c.DBBackend = "goleveldb" }, "pebbledb nodes only"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dataDir := t.TempDir()
			writeNodeConfig(t, dataDir, tc.edit)
			_, err := OpenNode(dataDir)
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

func TestLock(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	f, err := Lock(dir)
	require.NoError(t, err)
	_, err = Lock(dir)
	assert.ErrorContains(t, err, "another supervisor")
	require.NoError(t, f.Close())
	f, err = Lock(dir)
	require.NoError(t, err)
	require.NoError(t, f.Close())
}

func TestLiveHeight(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":{"node_info":{"version":"v1.0.0-rc.0"},"build_version":"v1.8.0","sync_info":{"latest_block_height":"1651500"}}}`))
		case "/abci_query":
			// What a node answers: the param JSON-encoded (an int64 as a
			// string), base64-encoded.
			switch r.URL.Query().Get("path") {
			case `"params/node:p:halt_height"`:
				_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":{"response":{"ResponseBase":{"Error":null,"Data":"IjE2NTE1MDAi"}}}}`))
			case `"params/node:p:halt_min_version"`:
				_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":{"response":{"ResponseBase":{"Error":null,"Data":"InYxLjguMCI="}}}}`))
			default:
				t.Errorf("unexpected query %q", r.URL.Query().Get("path"))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	port := srv.URL[strings.LastIndex(srv.URL, ":")+1:]

	for laddr, ok := range map[string]bool{
		"tcp://127.0.0.1:" + port:  true,
		"tcp://0.0.0.0:" + port:    true, // listening everywhere: ask locally
		"unix:///tmp/gnoland.sock": false,
	} {
		dataDir := t.TempDir()
		writeNodeConfig(t, dataDir, func(c *config.Config) { c.RPC.ListenAddress = laddr })
		n, err := OpenNode(dataDir)
		require.NoError(t, err)
		live := n.LiveHeight()
		if !ok {
			assert.Nil(t, live, laddr)
			continue
		}
		require.NotNil(t, live, laddr)
		h, err := live(context.Background())
		require.NoError(t, err, laddr)
		assert.Equal(t, int64(1651500), h, laddr)
		v, err := n.NodeVersion()(context.Background())
		require.NoError(t, err, laddr)
		assert.Equal(t, "v1.8.0", v, laddr, "the release tag, not the p2p protocol version")
		hp, err := n.HaltParams()(context.Background())
		require.NoError(t, err, laddr)
		assert.Equal(t, HaltParams{Height: 1651500, Floor: "v1.8.0"}, hp, laddr)
	}
}

func TestBlockMeta(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	writeNodeConfig(t, dataDir, nil)
	n, err := OpenNode(dataDir)
	require.NoError(t, err)
	dir := n.DBDir()

	_, ok, err := n.BlockMeta(dir, 7)
	require.NoError(t, err)
	assert.False(t, ok, "no block store yet")

	// Save a block the way tm2 does, so that a change of its keys fails here.
	db, err := pebbledb.NewPebbleDB("blockstore", dir)
	require.NoError(t, err)
	bs := store.NewBlockStore(db)
	block := types.MakeBlock(7, nil, &types.Commit{})
	block.Header.ValidatorsHash = []byte{0xAB, 0xCD}
	bs.SaveBlock(block, block.MakePartSet(types.BlockPartSizeBytes), &types.Commit{})
	require.NoError(t, db.Close())

	m, ok, err := n.BlockMeta(dir, 7)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "ABCD", m.ValidatorsHash)
	assert.Equal(t, fmt.Sprintf("%X", block.Hash()), m.Hash)
	_, ok, err = n.BlockMeta(dir, 8)
	require.NoError(t, err)
	assert.False(t, ok)

	sdb, err := pebbledb.NewPebbleDB("state", dir)
	require.NoError(t, err)
	sm.SaveState(sdb, sm.State{ChainID: testChainID, InitialHeight: 1, LastBlockHeight: 7})
	require.NoError(t, sdb.Close())
	h, chain, err := n.DBHeight(dir)
	require.NoError(t, err)
	assert.Equal(t, int64(7), h)
	assert.Equal(t, testChainID, chain)
}
