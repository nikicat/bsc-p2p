# BSC devp2p Block Listener

## Context

We have `arb-wss` (Arbitrum WebSocket feed) and `op-gossip` (OP Stack libp2p gossipsub). Now we want the same for BSC — join the devp2p network as a lightweight listener and print new blocks. BSC is a geth fork using the standard eth/68 protocol over RLPx.

Unlike Arbitrum (public WebSocket) or OP Stack (libp2p gossipsub), BSC uses the original Ethereum p2p protocol: RLPx transport + discv4 discovery + eth/68 message protocol. go-ethereum's `p2p.Server` handles most of the heavy lifting (encryption, peer management, discovery).

## Files

- `/home/nb/src/bsc-p2p/go.mod` — module with `github.com/ethereum/go-ethereum v1.14.12`
- `/home/nb/src/bsc-p2p/main.go` — all code in one file

## Implementation

### 1. Startup: Fetch head from RPC

Call `eth_getBlockByNumber("latest", false)` via `rpc.Client` to get block hash, number, timestamp, and `totalDifficulty`. Needed for the Status handshake. Default RPC: `https://bsc-dataseed.bnbchain.org`.

### 2. ForkID: Hardcoded BSC fork schedule

Compute EIP-2124 ForkID manually via `crc32(genesis_hash)` then fold in each fork block/timestamp. Hardcode BSC's fork schedule (Euler, Nano, Planck, Luban, Plato, Hertz, Kepler, Feynman, Haber, Bohr, Pascal, Lorentz). Can't use upstream `forkid.NewID` because `params.ChainConfig` lacks BSC-specific fork fields.

### 3. p2p.Server setup

```go
srv := &p2p.Server{Config: p2p.Config{
    PrivateKey:     key,          // ephemeral secp256k1
    MaxPeers:       50,
    DiscoveryV4:    true,         // discv4 finds BSC peers
    BootstrapNodes: bscBootnodes, // 6 official BSC bootnodes
    Protocols:      []p2p.Protocol{ethProtocol},
    ListenAddr:     ":30311",
}}
```

Server handles RLPx encryption, discv4 discovery, and connection lifecycle automatically.

### 4. eth/68 protocol handler

Register protocol `{Name: "eth", Version: 68, Length: 17}` with a `Run` function that:

**a) Status handshake** (concurrent send+receive, 5s timeout):
- Send: `StatusPacket{ProtocolVersion: 68, NetworkID: 56, TD, Head, Genesis, ForkID}`
- Receive: peer's StatusPacket, validate genesis/network match

**b) BSC UpgradeStatus exchange** (BSC-specific, msg code `0x0b`):
- Send `UpgradeStatusPacket` with `DisablePeerTxBroadcast: true`
- Read + discard peer's UpgradeStatus
- Without this, BSC peers disconnect after Status handshake

**c) Message loop**:
| Code | Message | Action |
|------|---------|--------|
| `0x07` NewBlockMsg | Decode `{Block, TD}`, print block, update state |
| `0x01` NewBlockHashesMsg | Log hash+number (verbose only) |
| `0x03` GetBlockHeadersMsg | Respond with empty `{RequestId, []}` |
| `0x05` GetBlockBodiesMsg | Respond with empty `{RequestId, []}` |
| Others | `msg.Discard()` |

### 5. Shared chain state

Mutex-protected struct holding current head hash/number/TD. Updated on each NewBlockMsg. All peer goroutines read it for their Status handshake so new connections advertise a recent head.

### 6. Block output

```
#48230145  12:30:15  0x93a07eb9…51cb21ad  txs=120  gas=85000000/140000000 (61%)  validator=0x72b6…
```

Same pattern as op-gossip: `log.Printf` for blocks, `vlog` (io.Discard when not `-v`) for peer events.

### 7. Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--rpc` | `https://bsc-dataseed.bnbchain.org` | RPC for initial head fetch |
| `--port` | `30311` | TCP/UDP listen port |
| `--bootnodes` | | Override default BSC bootnodes |
| `-v` | | Verbose (peer events, discovery) |

## BSC constants

- Network ID: 56
- Genesis: `0x0d21840abff46b96c84b2ac9e10e4f5cdaeb5693cb665db62a2f3b02d2d57b5b`
- Block time: ~3s
- 6 official bootnodes (enode:// format)

## Key differences from op-gossip

| | op-gossip | bsc-p2p |
|-|-----------|---------|
| Transport | libp2p noise | RLPx (ECIES) |
| Discovery | discv5 (manual) | discv4 (built into p2p.Server) |
| Block encoding | SSZ (manual parse) | RLP (auto via `types.Block`) |
| Peer management | manual connect | automatic (p2p.Server scheduler) |

## Risks

- **ForkID staleness**: New BSC hard forks require updating the hardcoded schedule. ~2-3 times/year.
- **UpgradeStatus encoding**: Must match BSC's RLP format exactly or peers disconnect.
- **Empty request responses**: Must echo the correct RequestId or peers ban us.

## Verification

```bash
cd ~/src/bsc-p2p
go build -o bsc-p2p .
./bsc-p2p -v          # should show peer connections, then blocks every ~3s
./bsc-p2p             # quiet mode, just blocks
```

Expect: blocks appearing every ~3 seconds after 10-30s of peer discovery.
