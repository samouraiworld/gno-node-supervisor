package supervisor

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/samouraiworld/gno-node-supervisor/internal/heal"
)

// Responses as tm2's RPC writes them (amino JSON): int64 as strings, and a
// peer's state, held as raw JSON bytes, as a base64 string.
func peerState(height string) string {
	return base64.StdEncoding.EncodeToString([]byte(`{"round_state":{"height":"` + height + `","round":"0","step":1},"stats":{"votes":"3","block_parts":"1"}}`))
}

func fakeRPC(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":"","result":{"node_info":{"version":"v1.0.0-rc.0"},
"sync_info":{"latest_block_hash":"AA==","latest_app_hash":"AA==","latest_block_height":"41","latest_block_time":"2026-12-10T12:00:00.5Z","catching_up":false},
"validator_info":{"address":"g1me","pub_key":null,"voting_power":"10"},"build_version":"v9.0.0"}}`))
	})
	mux.HandleFunc("/dump_consensus_state", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":"","result":{"config":{},"round_state":{"height":"42","round":"0","step":3},
"peers":[
 {"node_address":"g1aaaa@127.0.0.1:26656","peer_state":"` + peerState("45") + `"},
 {"node_address":"g1bbbb@10.0.0.2:26656","peer_state":{"round_state":{"height":"43"}}},
 {"node_address":"g1cccc@10.0.0.3:26656","peer_state":"bm90IGpzb24="},
 {"node_address":"","peer_state":null}
]}}`))
	})
	mux.HandleFunc("/commit", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("height") {
		case "40":
			_, _ = w.Write([]byte(`{"result":{"signed_header":{"commit":{"precommits":[null,{"validator_address":"g1me"}]}}}}`))
		default:
			_, _ = w.Write([]byte(`{"result":{"signed_header":{"commit":{"precommits":[{"validator_address":"g1other"},null]}}}}`))
		}
	})
	mux.HandleFunc("/validators", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("height") == "39" {
			_, _ = w.Write([]byte(`{"result":{"block_height":"39","validators":[{"address":"g1other"}]}}`))
			return
		}
		_, _ = w.Write([]byte(`{"result":{"block_height":"41","validators":[{"address":"g1other"},{"address":"g1me"}]}}`))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestProbeSample(t *testing.T) {
	srv := fakeRPC(t)
	p := &rpcProbe{base: srv.URL, client: &http.Client{Timeout: 5 * time.Second}}
	s := p.Sample(context.Background())
	require.NoError(t, s.Err)
	assert.Equal(t, int64(41), s.Height)
	assert.Equal(t, int64(10), s.VotingPower)
	assert.Nil(t, s.Peers, "a new height: no consensus dump read")
	s = p.Sample(context.Background()) // the same height: peers read
	require.NoError(t, s.Err)
	assert.Equal(t, int64(42), s.Working)
	assert.False(t, s.CatchingUp)
	assert.Equal(t, "g1me", s.Validator)
	assert.Equal(t, time.Date(2026, 12, 10, 12, 0, 0, 500_000_000, time.UTC), s.BlockTime.UTC())
	assert.Equal(t, []heal.Peer{
		{ID: "g1aaaa", Working: 45},
		{ID: "g1bbbb", Working: 43},
		{ID: "g1cccc", Unreadable: true},
	}, s.Peers)
	assert.Equal(t, 1, s.Stateless)

	signed, inSet, err := p.Signed(context.Background(), 40, "g1me")
	require.NoError(t, err)
	assert.True(t, signed)
	assert.True(t, inSet)
	signed, inSet, err = p.Signed(context.Background(), 41, "g1me")
	require.NoError(t, err)
	assert.False(t, signed)
	assert.True(t, inSet, "missed while in the set")
	_, inSet, err = p.Signed(context.Background(), 39, "g1me")
	require.NoError(t, err)
	assert.False(t, inSet)
}

func TestProbeRPCDown(t *testing.T) {
	srv := fakeRPC(t)
	srv.Close()
	p := &rpcProbe{base: srv.URL, client: &http.Client{Timeout: time.Second}}
	assert.Error(t, p.Sample(context.Background()).Err)
}

// The patch gate reads the trusted peers on every sample, a moving height or
// not, and leaves heal's record of the last height alone: the two watchers
// sample the same node at once.
func TestProbeSampleWithPeers(t *testing.T) {
	srv := fakeRPC(t)
	p := &rpcProbe{base: srv.URL, client: &http.Client{Timeout: 5 * time.Second}}
	s := p.SampleWithPeers(context.Background())
	require.NoError(t, s.Err)
	assert.Equal(t, int64(41), s.Height)
	assert.Equal(t, int64(42), s.Working)
	assert.Len(t, s.Peers, 3, "a new height, peers read all the same")
	assert.Nil(t, p.Sample(context.Background()).Peers, "heal still sees a new height")
}

// Heal's watcher and the patch watcher sample one probe at once (run with
// -race).
func TestProbeSampledByTwoWatchers(t *testing.T) {
	srv := fakeRPC(t)
	p := &rpcProbe{base: srv.URL, client: &http.Client{Timeout: 5 * time.Second}}
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 10 {
			p.Sample(context.Background())
		}
	})
	wg.Go(func() {
		for range 10 {
			assert.NotNil(t, samplePeers(context.Background(), p).Peers)
		}
	})
	wg.Wait()
}
