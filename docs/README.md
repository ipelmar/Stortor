# Bettor-IPFS guide

## Architecture

Bettor supplies circuit primitives. Relaytor supplies authenticated sessions and circuit-routed provider operations. Bettor-IPFS supplies content storage, UnixFS, retention policy, a local gateway, IPNS naming, and block exchange. All remote application operations use Relaytor; no public-IP peer transport is configured.

Source is under `src/`, tests under `tests/testdata/`, and automation under `scripts/`.

| Package | Responsibility |
| --- | --- |
| `unixfs` | Chunked file DAGs and directory import/export |
| `exchange` | Bitswap message encoding, requests, and responses |
| `network` | Relaytor sessions, provider announcements, recursive fetch, name retrieval |
| `naming` | Persistent signing identity and standard IPNS records |
| `retention` | Pin reachability and garbage collection |
| `gateway` | Read-only local HTTP content serving |
| `cmd/bettor-ipfs` | CLI composition and process locking |

## Setup and storage

Build with Go 1.26: `./scripts/build.sh`. Install with `./scripts/install.sh`.
The default repository is `~/.local/share/bettor-ipfs`; override with `BETTOR_IPFS_PATH` or `-data DIRECTORY` before the command.
The local Bettor API socket defaults to `~/.local/share/bettor/control/circuits.sock`, or `$BETTOR_DATA/control/circuits.sock`; override with `-socket PATH`.

Blocks live in `blocks/`, root pins in `pins/`, and naming keys and records in `names/`. Keep the naming key private and back it up to retain the stable name. Received content is verified against its CID before storage.

## Content commands

```sh
bettor-ipfs add FILE_OR_DIRECTORY
bettor-ipfs get CID PROVIDER_BETTOR_ID
bettor-ipfs cat FILE_CID
bettor-ipfs export CID NEW_DESTINATION
bettor-ipfs pin CID
bettor-ipfs unpin CID
bettor-ipfs pins
bettor-ipfs status
bettor-ipfs serve
```

`add` creates CIDv1 DAG-PB UnixFS roots and 256 KiB raw chunks. Directory traversal refuses symlinks and special files. `get` retrieves the full DAG from the selected provider. `export` refuses existing destinations and unsafe link names. `pin` verifies every descendant before recording a recursive root pin. Import and retrieval do not automatically pin content.

`serve` announces stored blocks and names and accepts Relaytor sessions. Provider records are periodically renewed. Expired IPNS records must be republished explicitly.

## Garbage collection

`gc --dry-run` lists unreferenced blocks. `gc` removes them. Both first verify every pinned DAG; a missing or malformed pinned block aborts collection before any deletion. Shared descendants remain retained. Unpinning itself does not delete content.

CLI repository users hold shared process locks. Collection requires an exclusive lock and fails promptly when another user, including `serve` or `gateway`, is active. Library users must coordinate access themselves; the collector documents this contract.

## Local gateway

`gateway` binds only `127.0.0.1:8080`. GET and HEAD requests at `/ipfs/CID[/path]` read local content. Directory responses are JSON link lists. Files support byte ranges, ETags and immutable caching. Content is served with a restrictive sandbox policy. Fetch missing content explicitly with `get`; the gateway does not perform network fallback.

## Naming

```sh
bettor-ipfs name publish CID
bettor-ipfs name resolve IPNS_NAME PROVIDER_BETTOR_ID
```

Publication verifies and pins the target DAG, updates the repository's stable name with an increasing sequence number, signs a standard IPNS record valid for 24 hours, and announces its naming service through Relaytor. The record is saved even if the network announcement fails; `serve` can announce it later.

Resolution discovers the service through Relaytor, retrieves the record over an authenticated Relaytor session, and validates its signature, name and expiration using Boxo. It prints an `/ipfs/CID` path. One naming identity is currently supported per repository. Resolution validates records but does not persist a highest-sequence cache, so a still-valid older signed record can be replayed. The public IPFS DHT is not queried.

## Exchange compatibility

The block exchange uses Boxo's Bitswap 1.2 protobuf implementation, including BLOCK, HAVE and DONT_HAVE messages. Within a Relaytor session, a JSON service-selection preamble (`bitswap/1.2`) precedes the length-delimited Bitswap message. Each session serves one bounded wantlist. Blocks and responses are capped at 2 MiB, and wantlists at 128 entries. The legacy raw block handler remains accepted.

This is Bitswap message compatibility on a private transport, not direct compatibility with an ordinary Kubo node's libp2p transport. There is no public TCP fallback, general Bitswap scheduler, or public IPFS routing participation.

## Tests

```sh
./scripts/test.sh
./scripts/build.sh
```

The test script uses a Go overlay to keep test files outside production source and runs race detection and vet. Tests cover file/directory round trips, safe export, recursive retention, dry-run behavior, gateway ranges and methods, IPNS record updates and tampering, and Bitswap message exchange.

From a sibling Bettor checkout, run the simulated network test:

```sh
BETTOR_TEST_BETTOR_IPFS_DIR="$PWD/../bettor-ipfs" \
  ./scripts/test.sh -run '^TestBettorIPFSBlockTransferUsesRelaytorOverSimulatedBettorNetwork$' -count=1 -v
```

It starts two endpoint circuit APIs with relay nodes, publishes and resolves an IPNS record, then transfers and reconstructs a multi-block file through Relaytor.

## Practical limits

The current implementation buffers file imports and reconstructed files in memory. Large deployments need streaming import/export and resource quotas. The gateway is local and read-only. IPNS renewal is manual. Directory imports use ordinary DAG-PB directories rather than HAMT sharding. Provider records expose content identifiers and overlay identities to directory participants; circuit transport is not a guarantee against traffic correlation. A full Kubo RPC API is not implemented.
