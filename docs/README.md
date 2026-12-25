# Bettor-IPFS node guide

## What works today

Bettor-IPFS is a separate Go project that stores CIDv1 raw blocks and pin records, announces block providers, fetches a block from a selected provider, and serves block requests. All node-to-node discovery and transfer go through Relaytor APIs over Bettor circuits. Bettor-IPFS does not open direct peer TCP connections or fall back to public IP dialing.

The current implementation is a working private block exchange node, not a complete Kubo compatible IPFS implementation. It does not yet implement UnixFS file trees, DAG-PB, Bitswap, IPNS, a gateway, or garbage collection. `add FILE` stores the complete file as one raw block.

## Requirements

- Go 1.26 or newer for building from source.
- A local Bettor node with Relaytor enabled and circuit API ready for `serve` and `get`.
- The local Bettor API Unix socket. This is local IPC only and is never published as a peer address.

## Install

```sh
git clone https://github.com/ipelmar/bettor-ipfs.git
cd bettor-ipfs
./scripts/install.sh
export PATH="$HOME/.local/bin:$PATH"
```

The node data directory defaults to `~/.local/share/bettor-ipfs`. Override it with `BETTOR_IPFS_PATH` or `-data DIR`. The Bettor socket defaults to `$BETTOR_DATA/control/circuits.sock` when `BETTOR_DATA` is set, otherwise `~/.local/share/bettor/control/circuits.sock`. Override it with `-socket PATH`.

## Run two nodes

On Alice's machine, with her Bettor node running and Relaytor ready:

```sh
CID=$(bettor-ipfs add ./document.bin)
bettor-ipfs pin "$CID"
bettor-ipfs serve
```

Copy Alice's Bettor peer ID from Bettor's UI, then share the CID and peer ID with Bob through a separate channel. On Bob's machine:

```sh
bettor-ipfs get "$CID" "$BETTOR_ID"
bettor-ipfs cat "$CID" > document.bin
```

`get` finds the provider record through Relaytor's provider API, opens a Relaytor session to the advertised Relaytor contact, verifies that the authenticated contact matches the record, verifies the returned block against the requested CID, and stores it locally. The public input is the Bettor peer ID; Relaytor contact IDs are used inside the provider/session plumbing.

`serve` announces the local blocks, polls Relaytor for incoming session invites, accepts them, and serves one raw-block request per session. It refreshes announcements while running. Relaytor handles circuit/session recovery underneath the stream API.

## Commands

```text
bettor-ipfs add FILE             store the file as a CIDv1 raw block
bettor-ipfs cat CID              write a local block to stdout
bettor-ipfs get CID BETTOR_ID    fetch via Relaytor and save locally
bettor-ipfs pin CID              create a persistent pin marker
bettor-ipfs unpin CID            remove a pin marker, keep block bytes
bettor-ipfs pins                 list pin markers
bettor-ipfs serve                announce blocks and serve Relaytor sessions
bettor-ipfs status               show local store and Bettor readiness
```

Global options go before the command:

```sh
bettor-ipfs -data /srv/bettor-ipfs -socket /run/user/1000/bettor.sock status
```

## Storage

Blocks are stored as `blocks/<CID>` and pin markers as `pins/<CID>`. Directories are created with owner-only permissions. Every block is rehashed on read and checked against its CID. A pin currently records retention intent; garbage collection is not implemented, so unpinning does not delete block data.

CIDs are CIDv1 with the raw codec and SHA2-256 multihash. The bytes are content addressed and compatible with raw-block CID verification. Because `add` stores a whole file as one raw block, large files are limited by the current 64 MiB transfer cap.

## Network and privacy boundary

The application uses Relaytor for provider lookup, provider announcement, session setup, and block streams. Relaytor carries those operations through Bettor circuits. There is no direct IP-based provider transport in this repository. The node's local Unix socket only connects to its own Bettor process.

This prevents an application peer from learning the other application's endpoint IP from its Bettor peer ID or from a direct connection. It does not hide CID lookups, traffic timing, or all metadata from DHT participants and circuit relays. The provider directory contains a Bettor peer ID and corresponding Relaytor contact ID so a requester can establish the session.

## Development and tests

```sh
./scripts/test.sh
./scripts/build.sh
```

Production Go code is under `src/`. Test sources live separately under `tests/testdata/`; the test script maps them into Go packages with a temporary overlay and runs the race detector and `go vet`.

## Planned IPFS compatibility work

The next major compatibility steps are standard UnixFS and DAG-PB import/export, chunked files and directories, a Bitswap compatible block exchange, and an HTTP gateway. The current custom Relaytor exchange is deliberately not presented as Bitswap or as a complete IPFS network implementation.
