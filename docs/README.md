# Bettor-IPFS detailed guide

## Purpose and status

Bettor-IPFS is a separate Go node intended to provide IPFS-style content addressing, block exchange, and pinning over Bettor. Bettor provides proof-of-work relay admission, discovery, and onion circuits. Relaytor provides recoverable authenticated streams. Bettor-IPFS owns CIDs, block storage, provider records, pin policy, and IPFS-facing commands.

The current release implements local CIDv1 raw blocks, persistent block storage, and pin markers. It does not yet retrieve remote blocks, advertise providers, implement UnixFS, or run a daemon. The `status` command reports that peer transport is not connected.

## Project layout

| Path | Responsibility |
| --- | --- |
| `src/block.go` | CIDv1 raw block creation and verification |
| `src/store.go` | Memory and persistent block stores, pin records |
| `src/cmd/bettor-ipfs/` | Command line entry point |
| `tests/testdata/` | Test sources, separate from production code |
| `scripts/` | Build, test, and install scripts |

The module path is `github.com/ipelmar/bettor-ipfs`.

## Install and configure

Install Go 1.26 or newer, then run:

```sh
./scripts/install.sh
export PATH="$HOME/.local/bin:$PATH"
```

The repo defaults to `~/.local/share/bettor-ipfs`. Set `BETTOR_IPFS_PATH` or pass `-data /absolute/path` before the command. For example:

```sh
bettor-ipfs -data "$HOME/ipfs-data" add ./archive.tar
```

Blocks are saved as `blocks/<cid>` and pin markers as `pins/<cid>`. The directories use mode `0700`; pin markers use `0600`. Reads verify the bytes against their CID.

## Commands that work now

`add FILE` reads a complete file as one raw block, stores it, and prints a CIDv1 with the raw codec and SHA2-256 multihash. Chunking and UnixFS trees are not implemented.

`cat CID` writes locally stored bytes to stdout. It does not query the network. `pin CID` creates a durable marker after checking the block exists. `unpin CID` removes the marker but retains bytes. `pins` lists markers. Garbage collection is not implemented. `status` reports the repo and that networking is unavailable.

Examples:

```sh
CID=$(bettor-ipfs add ./photo.bin)
bettor-ipfs pin "$CID"
bettor-ipfs cat "$CID" > restored.bin
bettor-ipfs unpin "$CID"
```

## Intended network design

1. Bettor-IPFS runs a provider service over Relaytor's public peer stream API.
2. It announces signed CID provider records through Bettor's DHT circuit primitive. Queries and transfers use Bettor circuits, without direct endpoint IP connections.
3. A requester resolves a CID to provider identities and opens a Relaytor session through Bettor.
4. A Bitswap compatible exchange requests blocks and verifies their CIDs. The node stores received blocks and applies its pin policy.
5. UnixFS import and export build standard chunked file and directory DAGs.

Relaytor currently connects known contact IDs. It does not yet expose the general peer listener and dial API needed for public provider discovery. The next network milestone is that API, followed by signed and expiring provider records, then remote block exchange. Direct TCP and public-IP fallback must stay disabled for the intended privacy model.

Provider records need expiry, signatures, bounded size, and replay protection. CIDs and lookup patterns can still be visible to DHT relays unless their record and lookup design hides them. Circuits hide endpoint addresses from content peers at the application layer but do not prevent timing correlation or information visible to relays.

## Build and test

```sh
./scripts/test.sh
./scripts/build.sh
./bin/bettor-ipfs status
```

Test files live under `tests/testdata/`. `scripts/test.sh` maps them into Go packages with a temporary overlay, keeping production directories free of test files.

## Limits

This is not yet a complete IPFS node. Remote provider lookup, remote block exchange, UnixFS, IPNS, gateway, garbage collection, and daemon lifecycle remain future work. Current storage is local and raw-block based.
