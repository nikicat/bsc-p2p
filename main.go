package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"math/big"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/forkid"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/ethereum/go-ethereum/rpc"
)

// eth/68 message codes
const (
	StatusMsg                = 0x00
	NewBlockHashesMsg        = 0x01
	GetBlockHeadersMsg       = 0x03
	BlockHeadersMsg          = 0x04
	GetBlockBodiesMsg        = 0x05
	BlockBodiesMsg           = 0x06
	NewBlockMsg              = 0x07
	GetPooledTransactionsMsg = 0x09
	PooledTransactionsMsg    = 0x0a
	UpgradeStatusMsg         = 0x0b // BSC-specific
	GetReceiptsMsg           = 0x0f
	ReceiptsMsg              = 0x10
)

var (
	bscGenesis = common.HexToHash("0x0d21840abff46b96c84b2ac9e10e4f5cdaeb5693cb665db62a2f3b02d2d57b5b")

	defaultBootnodes = []string{
		"enode://433c8bfdf53a3e2268ccb1b829e47f629793291cbddf0c76ae626da802f90532251fc558e2e0d10d6725e759088439bf1cd4714716b03a259a35d4b2e4acfa7f@52.69.102.73:30311",
		"enode://571bee8fb902a625942f10a770ccf727ae2ba1bab2a2b64e121594a99c9437317f6166a395670a00b7d93647eacafe598b6bbcef15b40b6d1a10243865a3e80f@35.73.84.120:30311",
		"enode://fac42fb0ba082b7d1eebded216db42161163d42e4f52c9e47716946d64468a62da4ba0b1cac0df5e8bf1e5284861d757339751c33d51dfef318be5168803d0b5@18.203.152.54:30311",
		"enode://3063d1c9e1b824cfbb7c7b6abafa34faec6bb4e7e06941d218d760acdd7963b274278c5c3e63914bd6d1b58504c59ec5522c56f883baceb8538674b92da48a96@34.250.32.100:30311",
		"enode://ad78c64a4ade83692488aa42e4c94084516e555d3f340d9802c2bf106a3df8868bc46eae083d2de4018f40e8d9a9952c32a0943cd68855a9bc9fd07aac982a6d@34.204.214.24:30311",
		"enode://5db798deb67df75d073f8e2953dad283148133acb520625ea804c9c4ad09a35f13592a762d8f89056248f3889f6dcc33490c145774ea4ff2966982294909b37a@107.20.191.97:30311",
	}

	// BSC fork schedule for EIP-2124 ForkID (unique non-zero values, sorted).
	// Block forks first, then time forks.
	bscBlockForks = []uint64{
		5_184_000,  // MirrorSync
		13_082_000, // Bruno
		18_907_621, // Euler
		21_962_149, // Nano
		22_107_423, // Moran
		23_846_001, // Gibbs
		27_281_024, // Planck
		29_020_050, // Luban
		30_720_096, // Plato
		31_302_048, // Berlin, London, Hertz
		34_140_700, // HertzFix
	}
	bscTimeForks = []uint64{
		1_705_996_800, // Shanghai, Kepler
		1_713_419_340, // Feynman, FeynmanFix
		1_718_863_500, // Cancun, Haber
		1_727_316_120, // HaberFix
		1_727_317_200, // Bohr
		1_742_436_600, // Pascal, Prague
		1_745_903_100, // Lorentz
		1_751_250_600, // Maxwell
		1_768_357_800, // Fermi
		1_777_343_400, // Osaka, Mendel
	}
)

var (
	rpcFlag       = flag.String("rpc", "https://bsc-dataseed.bnbchain.org", "RPC for initial head fetch")
	portFlag      = flag.Int("port", 0, "TCP/UDP listen port (0 = auto)")
	bootnodesFlag = flag.String("bootnodes", "", "comma-separated bootnode enode URLs (overrides defaults)")
	verbose       = flag.Bool("v", false, "verbose logging")
	vlog          *log.Logger
)

// --- chain state (shared across peer goroutines) ---

type chainState struct {
	mu     sync.Mutex
	number uint64
	hash   common.Hash
	td     *big.Int
	time   uint64
}

func (s *chainState) update(number uint64, hash common.Hash, td *big.Int, t uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if number > s.number {
		s.number = number
		s.hash = hash
		s.td = new(big.Int).Set(td)
		s.time = t
	}
}

func (s *chainState) get() (uint64, common.Hash, *big.Int, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.number, s.hash, new(big.Int).Set(s.td), s.time
}

var head chainState

// --- peer cache ---

type peerCache struct {
	mu    sync.Mutex
	peers map[string]struct{} // enode URLs
}

func (c *peerCache) add(url string) {
	c.mu.Lock()
	c.peers[url] = struct{}{}
	c.mu.Unlock()
}

func (c *peerCache) urls() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.peers))
	for u := range c.peers {
		out = append(out, u)
	}
	return out
}

var cache = peerCache{peers: make(map[string]struct{})}

func cacheFile() string {
	dir, _ := os.UserCacheDir()
	return filepath.Join(dir, "bsc-p2p", "peers")
}

func loadCache() []*enode.Node {
	f, err := os.Open(cacheFile())
	if err != nil {
		return nil
	}
	defer f.Close()
	var nodes []*enode.Node
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		n, err := enode.Parse(enode.ValidSchemes, line)
		if err == nil {
			nodes = append(nodes, n)
			cache.add(line)
		}
	}
	return nodes
}

func saveCache() {
	urls := cache.urls()
	if len(urls) == 0 {
		return
	}
	path := cacheFile()
	os.MkdirAll(filepath.Dir(path), 0o755)
	f, err := os.Create(path)
	if err != nil {
		return
	}
	for _, u := range urls {
		fmt.Fprintln(f, u)
	}
	f.Close()
	vlog.Printf("cached %d peers to %s", len(urls), path)
}

// --- packet types ---

type statusData struct {
	ProtocolVersion uint32
	NetworkID       uint64
	TD              *big.Int
	Head            common.Hash
	Genesis         common.Hash
	ForkID          forkid.ID
}

type upgradeStatusExtension struct {
	DisablePeerTxBroadcast bool
}

type upgradeStatusPacket struct {
	Extension *rlp.RawValue `rlp:"nil"`
}

type emptyResponse struct {
	RequestId uint64
	Data      []rlp.RawValue
}

// --- ForkID (EIP-2124) ---

func computeForkID(headBlock, headTime uint64) forkid.ID {
	hash := crc32.ChecksumIEEE(bscGenesis[:])
	for _, fork := range bscBlockForks {
		if headBlock >= fork {
			hash = forkCRC(hash, fork)
		} else {
			return forkid.ID{Hash: forkBytes(hash), Next: fork}
		}
	}
	for _, fork := range bscTimeForks {
		if headTime >= fork {
			hash = forkCRC(hash, fork)
		} else {
			return forkid.ID{Hash: forkBytes(hash), Next: fork}
		}
	}
	return forkid.ID{Hash: forkBytes(hash), Next: 0}
}

func forkCRC(hash uint32, fork uint64) uint32 {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], fork)
	return crc32.Update(hash, crc32.IEEETable, b[:])
}

func forkBytes(hash uint32) [4]byte {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], hash)
	return b
}

// --- protocol handler ---

func handlePeer(peer *p2p.Peer, rw p2p.MsgReadWriter) error {
	pid := peer.ID().TerminalString()
	err := runPeer(peer, pid, rw)
	if err != nil {
		vlog.Printf("peer %s: %v", pid, err)
	}
	return err
}

func runPeer(peer *p2p.Peer, pid string, rw p2p.MsgReadWriter) error {
	num, hd, td, ht := head.get()
	vlog.Printf("peer %s: handshake (head=#%d)", pid, num)

	// Status handshake: concurrent send + receive, 5s timeout
	errc := make(chan error, 2)
	var peerStatus statusData

	go func() {
		errc <- p2p.Send(rw, StatusMsg, &statusData{
			ProtocolVersion: 68,
			NetworkID:       56,
			TD:              td,
			Head:            hd,
			Genesis:         bscGenesis,
			ForkID:          computeForkID(num, ht),
		})
	}()
	go func() {
		msg, err := rw.ReadMsg()
		if err != nil {
			errc <- err
			return
		}
		if msg.Code != StatusMsg {
			msg.Discard()
			errc <- fmt.Errorf("expected status (0x00), got 0x%02x", msg.Code)
			return
		}
		errc <- msg.Decode(&peerStatus)
	}()

	timer := time.After(5 * time.Second)
	for i := 0; i < 2; i++ {
		select {
		case err := <-errc:
			if err != nil {
				return fmt.Errorf("status: %w", err)
			}
		case <-timer:
			return fmt.Errorf("status timeout")
		}
	}

	if peerStatus.Genesis != bscGenesis {
		return fmt.Errorf("genesis mismatch: %s", peerStatus.Genesis.Hex())
	}
	if peerStatus.NetworkID != 56 {
		return fmt.Errorf("network mismatch: %d", peerStatus.NetworkID)
	}

	vlog.Printf("peer %s: connected (td=%s)", pid, peerStatus.TD)
	cache.add(peer.Node().URLv4())

	// BSC UpgradeStatus exchange
	extBytes, _ := rlp.EncodeToBytes(&upgradeStatusExtension{DisablePeerTxBroadcast: true})
	extRaw := rlp.RawValue(extBytes)
	if err := p2p.Send(rw, UpgradeStatusMsg, &upgradeStatusPacket{Extension: &extRaw}); err != nil {
		return fmt.Errorf("send upgrade status: %w", err)
	}

	// Message loop
	for {
		msg, err := rw.ReadMsg()
		if err != nil {
			return err
		}
		switch msg.Code {
		case NewBlockMsg:
			var pkt struct {
				Block *types.Block
				TD    *big.Int
				Rest  []rlp.RawValue `rlp:"tail"`
			}
			if err := msg.Decode(&pkt); err != nil {
				vlog.Printf("peer %s: decode NewBlock: %v", pid, err)
				continue
			}
			b := pkt.Block
			if cur, _, _, _ := head.get(); b.NumberU64() < cur {
				continue
			}
			bh := b.Hash().Hex()
			gu, gl := b.GasUsed(), b.GasLimit()
			pct := float64(0)
			if gl > 0 {
				pct = float64(gu) / float64(gl) * 100
			}
			log.Printf("#%-10d %s  %s…%s  txs=%-4d gas=%d/%d (%.0f%%)  validator=%s…",
				b.NumberU64(),
				time.Unix(int64(b.Time()), 0).UTC().Format("15:04:05"),
				bh[:10], bh[58:],
				len(b.Transactions()),
				gu, gl, pct,
				b.Coinbase().Hex()[:6],
			)
			head.update(b.NumberU64(), b.Hash(), pkt.TD, b.Time())

		case NewBlockHashesMsg:
			var hashes []struct {
				Hash   common.Hash
				Number uint64
			}
			if err := msg.Decode(&hashes); err == nil {
				for _, h := range hashes {
					vlog.Printf("peer %s: hash #%d %s", pid, h.Number, h.Hash.Hex()[:10])
				}
			}

		case GetBlockHeadersMsg:
			if err := sendEmpty(rw, msg, BlockHeadersMsg); err != nil {
				return err
			}
		case GetBlockBodiesMsg:
			if err := sendEmpty(rw, msg, BlockBodiesMsg); err != nil {
				return err
			}
		case GetReceiptsMsg:
			if err := sendEmpty(rw, msg, ReceiptsMsg); err != nil {
				return err
			}
		case GetPooledTransactionsMsg:
			if err := sendEmpty(rw, msg, PooledTransactionsMsg); err != nil {
				return err
			}

		default:
			msg.Discard()
		}
	}
}

func sendEmpty(rw p2p.MsgReadWriter, msg p2p.Msg, code uint64) error {
	var req struct {
		RequestId uint64
		Rest      rlp.RawValue
	}
	if err := msg.Decode(&req); err != nil {
		return nil
	}
	return p2p.Send(rw, code, emptyResponse{RequestId: req.RequestId})
}

// --- main ---

func main() {
	flag.Parse()
	log.SetFlags(log.Ltime)
	if *verbose {
		vlog = log.New(os.Stderr, "", log.Ltime)
	} else {
		vlog = log.New(io.Discard, "", 0)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Fetch current head from RPC
	log.Printf("fetching head from %s", *rpcFlag)
	client, err := rpc.DialContext(ctx, *rpcFlag)
	if err != nil {
		log.Fatalf("rpc dial: %v", err)
	}
	var rpcHead struct {
		Number          hexutil.Uint64 `json:"number"`
		Hash            common.Hash    `json:"hash"`
		Timestamp       hexutil.Uint64 `json:"timestamp"`
		TotalDifficulty *hexutil.Big   `json:"totalDifficulty"`
	}
	if err := client.CallContext(ctx, &rpcHead, "eth_getBlockByNumber", "latest", false); err != nil {
		log.Fatalf("eth_getBlockByNumber: %v", err)
	}
	client.Close()

	td := new(big.Int)
	if rpcHead.TotalDifficulty != nil {
		td = rpcHead.TotalDifficulty.ToInt()
	}
	head.update(uint64(rpcHead.Number), rpcHead.Hash, td, uint64(rpcHead.Timestamp))
	log.Printf("head: #%d %s td=%s", rpcHead.Number, rpcHead.Hash.Hex()[:10], td)

	// Ephemeral node key
	key, err := crypto.GenerateKey()
	if err != nil {
		log.Fatalf("keygen: %v", err)
	}

	// Bootnodes
	bnURLs := defaultBootnodes
	if *bootnodesFlag != "" {
		bnURLs = strings.Split(*bootnodesFlag, ",")
	}
	var bnodes []*enode.Node
	for _, u := range bnURLs {
		n, err := enode.Parse(enode.ValidSchemes, strings.TrimSpace(u))
		if err != nil {
			log.Fatalf("bad bootnode %q: %v", u, err)
		}
		bnodes = append(bnodes, n)
	}

	// Load cached peers for fast reconnect
	cached := loadCache()
	if len(cached) > 0 {
		vlog.Printf("loaded %d cached peers", len(cached))
	}

	// p2p server
	srv := &p2p.Server{Config: p2p.Config{
		Name:           "bsc-p2p",
		PrivateKey:     key,
		MaxPeers:       200,
		DiscoveryV4:    true,
		BootstrapNodes: bnodes,
		StaticNodes:    cached,
		Protocols: []p2p.Protocol{{
			Name:    "eth",
			Version: 68,
			Length:  17,
			Run:     handlePeer,
		}},
		ListenAddr: fmt.Sprintf(":%d", *portFlag),
	}}
	if err := srv.Start(); err != nil {
		log.Fatalf("p2p: %v", err)
	}
	defer srv.Stop()

	log.Printf("listening on %s, discovering peers…", srv.ListenAddr)

	go func() {
		for {
			select {
			case <-time.After(15 * time.Second):
				vlog.Printf("peers=%d", srv.PeerCount())
			case <-ctx.Done():
				return
			}
		}
	}()

	<-ctx.Done()
	saveCache()
	log.Printf("shutting down")
}
