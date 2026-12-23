package supervisor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/samouraiworld/gno-node-supervisor/internal/heal"
)

// Probe reads the running node's health: one heal.Sample per call.
type Probe interface {
	Sample(ctx context.Context) heal.Sample
	// Signed reports whether the commit of block height carries a
	// signature of addr, and whether addr is in that block's validator
	// set at all.
	Signed(ctx context.Context, height int64, addr string) (signed, inSet bool, err error)
}

// maxDumpBytes bounds a /dump_consensus_state response.
const maxDumpBytes = 64 << 20

// rpcProbe reads the node's own RPC: no external RPC (spec 4.1).
type rpcProbe struct {
	base   string
	client *http.Client
	// last is the height of the previous sample: the consensus dump, which
	// copies the whole round state under the consensus lock, is read only
	// when the height has not moved since. Only heal's watcher calls Sample;
	// the patch watcher calls SampleWithPeers, which leaves last alone.
	last int64
}

// peerSampler is a Probe that can read the trusted peers' evidence on
// demand, whether the height moved or not.
type peerSampler interface {
	SampleWithPeers(ctx context.Context) heal.Sample
}

// samplePeers is the patch gate's sample of the node: with the peers'
// evidence when p can read it on demand. The gate patches only a node that
// commits blocks, whose Sample carries no peer evidence, so without it the
// "not behind its trusted peers" check would never apply.
func samplePeers(ctx context.Context, p Probe) heal.Sample {
	if ps, ok := p.(peerSampler); ok {
		return ps.SampleWithPeers(ctx)
	}
	return p.Sample(ctx)
}

// Probe returns a reader of the running node's health over its RPC, or nil
// if the RPC does not listen on TCP.
func (n *Node) Probe() Probe {
	base := n.rpcBase()
	if base == "" {
		return nil
	}
	return &rpcProbe{base: base, client: &http.Client{Timeout: 5 * time.Second}}
}

// TrustedPeerIDs are the peers whose heights count as evidence: the node's
// persistent_peers and private_peer_ids (spec 4.1), plus extra.
func (n *Node) TrustedPeerIDs(extra []string) map[string]bool {
	ids := map[string]bool{}
	add := func(list string, sep string) {
		for _, p := range strings.Split(list, sep) {
			id, _, _ := strings.Cut(strings.TrimSpace(p), "@")
			if id != "" {
				ids[id] = true
			}
		}
	}
	add(n.cfg.P2P.PersistentPeers, ",")
	add(n.cfg.P2P.PrivatePeerIDs, ",")
	for _, e := range extra {
		add(e, ",")
	}
	return ids
}

// aminoInt reads an int64 amino JSON writes as a string ("123"), or a plain
// number.
type aminoInt int64

func (a *aminoInt) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if s == "" || s == "null" {
		*a = 0
		return nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("not an integer: %s", b)
	}
	*a = aminoInt(v)
	return nil
}

type rpcStatus struct {
	Result struct {
		SyncInfo struct {
			Height     aminoInt  `json:"latest_block_height"`
			BlockTime  time.Time `json:"latest_block_time"`
			CatchingUp bool      `json:"catching_up"`
		} `json:"sync_info"`
		ValidatorInfo struct {
			Address     string   `json:"address"`
			VotingPower aminoInt `json:"voting_power"`
		} `json:"validator_info"`
	} `json:"result"`
	Error any `json:"error"`
}

type rpcDump struct {
	Result struct {
		RoundState struct {
			Height aminoInt `json:"height"`
		} `json:"round_state"`
		Peers []struct {
			NodeAddress string          `json:"node_address"`
			PeerState   json.RawMessage `json:"peer_state"`
		} `json:"peers"`
	} `json:"result"`
	Error any `json:"error"`
}

type rpcPeerState struct {
	RoundState struct {
		Height aminoInt `json:"height"`
	} `json:"round_state"`
}

func (p *rpcProbe) Sample(ctx context.Context) heal.Sample {
	s := p.status(ctx)
	if s.Err != nil {
		return s
	}
	if s.Height != p.last {
		p.last = s.Height // a new block: no need for peer evidence
		return s
	}
	return p.dump(ctx, s)
}

// SampleWithPeers is Sample with the consensus dump read whatever the
// height: the patch gate's sample, taken once a minute at most.
func (p *rpcProbe) SampleWithPeers(ctx context.Context) heal.Sample {
	s := p.status(ctx)
	if s.Err != nil {
		return s
	}
	return p.dump(ctx, s)
}

// status reads the node's /status into a sample.
func (p *rpcProbe) status(ctx context.Context) heal.Sample {
	s := heal.Sample{At: time.Now()}
	var st rpcStatus
	if err := getJSON(ctx, p.client, p.base+"/status", &st); err != nil {
		s.Err = err
		return s
	}
	if st.Error != nil {
		s.Err = fmt.Errorf("/status: %v", st.Error)
		return s
	}
	s.Height = int64(st.Result.SyncInfo.Height)
	s.BlockTime = st.Result.SyncInfo.BlockTime
	s.CatchingUp = st.Result.SyncInfo.CatchingUp
	s.Validator = st.Result.ValidatorInfo.Address
	s.VotingPower = int64(st.Result.ValidatorInfo.VotingPower)
	return s
}

// dump adds the consensus dump's working height and peers to s.
func (p *rpcProbe) dump(ctx context.Context, s heal.Sample) heal.Sample {
	var dump rpcDump
	// The dump holds the whole round state, proposed block included (up to
	// tm2's block size, base64 in JSON, up to three times): far above the
	// 1 MiB the other calls get.
	if err := getJSONLimit(ctx, p.client, p.base+"/dump_consensus_state", &dump, maxDumpBytes); err != nil {
		s.Err = fmt.Errorf("/dump_consensus_state: %w", err)
		return s
	}
	if dump.Error != nil {
		s.Err = fmt.Errorf("/dump_consensus_state: %v", dump.Error)
		return s
	}
	s.Working = int64(dump.Result.RoundState.Height)
	for _, peer := range dump.Result.Peers {
		id, _, ok := strings.Cut(peer.NodeAddress, "@")
		if !ok || len(peer.PeerState) == 0 || string(peer.PeerState) == "null" {
			s.Stateless++ // connected, no consensus state yet
			continue
		}
		ps, err := decodePeerState(peer.PeerState)
		if err != nil {
			s.Peers = append(s.Peers, heal.Peer{ID: id, Unreadable: true})
			continue
		}
		s.Peers = append(s.Peers, heal.Peer{ID: id, Working: int64(ps.RoundState.Height)})
	}
	return s
}

// decodePeerState reads a peer's consensus state. tm2 holds it as raw JSON
// bytes (json.RawMessage), which amino's JSON writes as a base64 string; a
// plain JSON object is accepted too.
func decodePeerState(raw json.RawMessage) (rpcPeerState, error) {
	var ps rpcPeerState
	if len(raw) > 0 && raw[0] == '"' {
		var b []byte // encoding/json decodes a base64 string into []byte
		if err := json.Unmarshal(raw, &b); err != nil {
			return ps, err
		}
		raw = b
	}
	if err := json.Unmarshal(raw, &ps); err != nil {
		return ps, err
	}
	return ps, nil
}

type rpcCommit struct {
	Result struct {
		SignedHeader struct {
			Commit struct {
				Precommits []*struct {
					ValidatorAddress string `json:"validator_address"`
				} `json:"precommits"`
			} `json:"commit"`
		} `json:"signed_header"`
	} `json:"result"`
	Error any `json:"error"`
}

type rpcValidators struct {
	Result struct {
		Validators []struct {
			Address string `json:"address"`
		} `json:"validators"`
	} `json:"result"`
	Error any `json:"error"`
}

func (p *rpcProbe) Signed(ctx context.Context, height int64, addr string) (bool, bool, error) {
	var c rpcCommit
	h := strconv.FormatInt(height, 10)
	if err := getJSON(ctx, p.client, p.base+"/commit?height="+h, &c); err != nil {
		return false, false, err
	}
	if c.Error != nil {
		return false, false, fmt.Errorf("/commit: %v", c.Error)
	}
	for _, pc := range c.Result.SignedHeader.Commit.Precommits {
		if pc != nil && pc.ValidatorAddress == addr {
			return true, true, nil
		}
	}
	var v rpcValidators
	if err := getJSON(ctx, p.client, p.base+"/validators?height="+h, &v); err != nil {
		return false, false, err
	}
	if v.Error != nil {
		return false, false, fmt.Errorf("/validators: %v", v.Error)
	}
	for _, val := range v.Result.Validators {
		if val.Address == addr {
			return false, true, nil
		}
	}
	return false, false, nil
}
