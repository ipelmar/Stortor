# StorTor guide

## Architecture

Bettor supplies circuit primitives. Relaytor supplies authenticated sessions and circuit-routed provider operations. StorTor supplies content storage, UnixFS, retention policy, a local gateway, IPNS naming, and block exchange. All remote application operations use Relaytor; no public-IP peer transport is configured.

Source is under `src/`, tests under `tests/testdata/`, and automation under `scripts/`.

| Package | Responsibility |
| --- | --- |
| `unixfs` | Chunked file DAGs and directory import/export |
| `exchange` | Bitswap message encoding, requests, and responses |
| `network` | Relaytor sessions, provider announcements, recursive fetch, name retrieval |
| `naming` | Persistent signing identity and standard IPNS records |
| `retention` | Pin reachability and garbage collection |
| `gateway` | Read-only local HTTP content serving |
| `cmd/stortor` | CLI composition and process locking |

## Setup and storage

Build with Go 1.26: `./scripts/build.sh`. Install with `./scripts/install.sh`.
If upgrading an existing installation, stop the old daemon and move `~/.local/share/bettor-ipfs` to `~/.local/share/stortor` before starting StorTor. This preserves stored blocks, pins, and the IPNS signing key. The new provider namespace requires updated Bettor and Relaytor nodes to discover content; run `stortor serve` or restart the daemon to announce stored content again.
The default repository is `~/.local/share/stortor`; override with `STORTOR_PATH` or `-data DIRECTORY` before the command.
The local Bettor API socket defaults to `~/.local/share/bettor/control/circuits.sock`, or `$BETTOR_DATA/control/circuits.sock`; override with `-socket PATH`.

Blocks live in `blocks/`, root pins in `pins/`, and naming keys and records in `names/`. Keep the naming key private and back it up to retain the stable name. Received content is verified against its CID before storage.

## Content commands

```sh
stortor add FILE_OR_DIRECTORY
stortor get CID PROVIDER_BETTOR_ID
stortor cat FILE_CID
stortor export CID NEW_DESTINATION
stortor pin CID
stortor unpin CID
stortor pins
stortor replicate CID SOURCE_BETTOR_ID
stortor replicas CID
stortor status
stortor serve
```

`add` creates CIDv1 DAG-PB UnixFS roots and 256 KiB raw chunks. Directory traversal refuses symlinks and special files. `get` retrieves the full DAG from the selected provider. `export` refuses existing destinations and unsafe link names. `pin` verifies every descendant before recording a recursive root pin. Import and retrieval do not automatically pin content.

`serve` announces stored blocks and names and accepts Relaytor sessions. Provider records are periodically renewed. Expired IPNS records must be republished explicitly.

To keep a replica, run the command on the node that should store the content:

```sh
stortor replicate CID SOURCE_BETTOR_ID
```

This fetches the complete DAG from the source over Relaytor, verifies every block CID, and pins the root locally. The target node chooses the source; no remote request can make it pin content. Run the command on each node that should keep a copy. `stortor replicas CID` checks announced providers over Relaytor and reports which currently hold a complete pinned DAG. Copies are not automatically repaired when a replica goes offline; run `replicate` again on a node that should store another copy.

## Garbage collection

`gc --dry-run` lists unreferenced blocks. `gc` removes them. Both first verify every pinned DAG; a missing or malformed pinned block aborts collection before any deletion. Shared descendants remain retained. Unpinning itself does not delete content.

CLI repository users hold shared process locks. Collection requires an exclusive lock and fails promptly when another user, including `serve` or `gateway`, is active. Library users must coordinate access themselves; the collector documents this contract.

## Local gateway

`gateway` binds only `127.0.0.1:8080`. GET and HEAD requests at `/ipfs/CID[/path]` read local content. Directory responses are JSON link lists. Files support byte ranges, ETags and immutable caching. Content is served with a restrictive sandbox policy. Fetch missing content explicitly with `get`; the gateway does not perform network fallback.

## Naming

```sh
stortor name publish CID
stortor name resolve IPNS_NAME PROVIDER_BETTOR_ID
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
BETTOR_TEST_STORTOR_DIR="$PWD/../stortor" \
  ./scripts/test.sh -run '^TestStorTorBlockTransferUsesRelaytorOverSimulatedBettorNetwork$' -count=1 -v
```

It starts two endpoint circuit APIs with relay nodes, publishes and resolves an IPNS record, then transfers and reconstructs a multi-block file through Relaytor.

## Practical limits

File import, export, daemon reads, and gateway responses stream 256 KiB UnixFS chunks instead of buffering whole files. The upload API enforces a 64 MiB limit. The gateway is local and read-only. IPNS renewal is manual. Directory imports use ordinary DAG-PB directories rather than HAMT sharding. Provider records expose content identifiers and overlay identities to directory participants; circuit transport is not a guarantee against traffic correlation. A full Kubo RPC API is not implemented.

## Background daemon and local API

Run `stortor start` once. It launches an owner-only Unix socket at `~/.local/share/stortor/control/stortor.sock`, starts the local gateway on `127.0.0.1:8080`, and maintains the Relaytor provider listener. It retries when the local Bettor node is temporarily unavailable. `stortor stop` shuts it down; `stortor` or `stortor ui` opens the interactive console. Closing the console leaves the daemon running. The daemon log is in `daemon.log` under its repository directory.

The API is HTTP/1.1 over the Unix socket and is intended for local apps. Every successful JSON response uses `Content-Type: application/json`; errors use normal HTTP status codes. The socket has mode `0600`. Clients do not need a token because filesystem permissions restrict access. Never forward or expose the socket to untrusted users.

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/v1/status` | API version and Bettor readiness/peer ID |
| POST | `/v1/files` | Upload raw file bytes; returns `{"cid":"..."}` |
| GET | `/v1/files/{cid}` | Download a locally stored file |
| POST | `/v1/fetch` | Start a resumable background DAG transfer using `{"cid":"...","bettor_peer_id":"..."}` |
| POST | `/v1/replication` | Fetch a DAG from a Bettor peer and pin it locally |
| GET | `/v1/replicas/{cid}` | Check announced providers for complete pinned copies |
| GET | `/v1/transfers/{cid}` | Poll block and byte progress for a transfer |
| DELETE | `/v1/transfers/{cid}` | Pause a transfer; a later POST resumes from verified local blocks |
| POST | `/v1/announce` | Publish a stored root using `{"cid":"..."}` |
| GET | `/v1/pins` | List pinned root CIDs |
| PUT | `/v1/pins/{cid}` | Pin a complete local DAG |
| DELETE | `/v1/pins/{cid}` | Remove a root pin |
| POST | `/v1/names` | Publish `{"cid":"..."}` as IPNS |
| POST | `/v1/names/resolve` | Resolve `{"name":"...","bettor_peer_id":"..."}` |
| POST | `/v1/stop` | Stop the daemon |

For example:

```sh
SOCKET="$HOME/.local/share/stortor/control/stortor.sock"
curl --unix-socket "$SOCKET" http://localhost/v1/status
curl --unix-socket "$SOCKET" -X POST --data-binary @photo.jpg http://localhost/v1/files
curl --unix-socket "$SOCKET" -X POST -H 'Content-Type: application/json' \
  -d '{"cid":"CID","bettor_peer_id":"BETTOR_ID"}' http://localhost/v1/fetch
```

`POST /v1/files` accepts files up to 64 MiB. The CLI `add` command also accepts directories and announces their root when the daemon is reachable. The daemon keeps repository access coordinated with the CLI, so garbage collection requires stopping it first.

### Go client for other apps

Import `github.com/ipelmar/stortor/src/client` and connect to the local Unix socket:

```go
api := client.New("/home/user/.local/share/stortor/control/stortor.sock")
status, err := api.Status(ctx)
identifier, err := api.AddFile(ctx, strings.NewReader("hello"))
err = api.Fetch(ctx, identifier, providerBettorID)
err = api.Replicate(ctx, identifier, sourceBettorID)
replicas, err := api.Replicas(ctx, identifier)
reader, err := api.ReadFile(ctx, identifier)
```

Fetch jobs distribute work across announced providers, with sequential fallback for each missing block. Each verified block is committed as it arrives; after interruption, submitting the same CID starts again and skips those blocks. Transfer status is available at `/v1/transfers/{cid}` and DELETE pauses active work.

The client also provides `FetchTransfer`, `TransferStatus`, `PauseTransfer`, `Replicate`, and `Pin`, `Unpin`, `PublishName`, `ResolveName`, and `Stop`. Calls accept a context. The daemon API remains available as HTTP over Unix for apps written in other languages.

## Transfer recovery details

Fetch jobs reuse verified local blocks and count each block once across provider retries, including cached blocks. Block and byte totals grow as the DAG is discovered; they are not an advance file-size estimate. Missing blocks are fetched from announced providers in sequence. Canceling during provider lookup no longer leaves a job permanently queued.

Verified blocks survive daemon restarts. Download intent and terminal states are saved under transfers/. Active jobs resume automatically after restart when Bettor becomes ready; explicitly paused jobs remain paused. Progress is rebuilt from verified local blocks. Corrupt stored blocks can be replaced when a valid copy is received.

## Next features

Persistent jobs, bounded parallel fetches and block-storage quotas are implemented. Remaining priorities include coordinated collection while the daemon runs and more efficient persistent provider sessions. Naming needs automatic renewal and a persisted highest-sequence cache to reject older still-valid records. Large directories need HAMT sharding; the current implementation uses ordinary DAG-PB directories.

Replication remains explicitly chosen by the receiving node. Future availability monitoring or repair must preserve that consent: no automatic pinning of strangers' content. Provider announcements describe available content, not a promise to store requested content.

Further release checks should interrupt downloads and daemon processes, fill the disk during import, test concurrent readers and maintenance, and measure memory and throughput with large DAGs. Current tests cover defined cases; they do not establish Kubo feature parity or failure-free operation.


## Persistent transfers and quota configuration

The daemon saves a download record before accepting a new job. A record contains the root CID, preferred provider, last saved state and whether work should resume. On startup it waits for Bettor readiness, loads records, and restarts active jobs. Pausing persists that choice before cancellation. Completed jobs stay completed. Counters are recalculated from verified cached blocks after restart rather than trusting saved byte offsets.

Network failures retain the intent to download and are retried approximately every ten seconds while Bettor is ready. Quota failures stop automatic retries; increase the quota or free unpinned content, then submit the same CID again. Corrupt transfer metadata is reported in the daemon log instead of silently discarded. These semantics apply to daemon fetch jobs, not a standalone foreground get command or the separate replication operation.

The transfer manager limits network block requests to four total, processes DAG children in batches of four, and serializes requests to each Relaytor contact. This avoids overlapping calls in a provider's single pending inbox. With one provider, network fetching stays sequential. Existing verified blocks are reused; missing blocks can fall back to other announced providers. No direct IP transport is introduced.

Use `stortor quota BYTES` to set a persistent block-storage limit, `stortor quota` to inspect it, and `stortor quota 0` for unlimited storage. The API provides GET and PUT `/v1/storage`; PUT accepts `{"limit_bytes":10737418240}` and returns limit_bytes and used_bytes. Limits below current usage are rejected. Settings apply to existing daemon processes without restarting.

The limit covers files in blocks/, including leftover temporary block files. It does not cover histories, transfer metadata, logs, keys or filesystem overhead, and is not an OS disk reservation. The store checks available quota while holding a cross-process write lock. With a quota enabled, usage is enumerated for writes, trading throughput for accurate accounting across processes. A corrupted-block replacement needs enough temporary headroom for the new copy. No content is evicted automatically and pins are never removed by the quota mechanism.

Tests cover restoring active versus paused jobs, completed-state persistence, the four-request network bound, and concurrent writes through independent store instances without exceeding a quota. The suite uses race detection and vet. Optional IPNS commands retain their previous behavior; this release adds no renewal or record-sequence changes.

### Relaytor checkpoints for block downloads

StorTor saves private Relaytor checkpoints under the repository's `relaytor/` directory. Restarting a provider restores saved incoming sessions. A resumed download reuses verified cached blocks and can reopen a checkpoint for a missing block. If the provider lost its checkpoint, StorTor opens a fresh call. A partial response is requested again from the start of that block and verified against its CID before storage. Updated providers support checkpointed block requests. Older providers can still serve the legacy Bitswap exchange when they reject the new request format.

### Provider concurrency

StorTor keeps inbox polling and provider announcements separate. Up to four incoming calls can be establishing routes at a time, within an eight-session cap for new incoming work. An unsuccessful setup has a 15-second retry cooldown. The provider starts serving when one route works in each direction, and Relaytor builds standby paths in the background. These limits apply to the provider's incoming call loop. Bettor's local circuit limit can constrain it further.

### Directory and provider API

The status response includes `directory_api: true` when these routes are supported.
The API listens on the same owner-only Unix socket as the rest of the daemon.

| Method and path | Behavior |
| --- | --- |
| `POST /v1/import` | Import an absolute path supplied as `{"path":"/absolute/path","pin":true}`. StorTor reads regular files and directories from its local filesystem and returns the root CID. `pin` defaults to false. |
| `HEAD /v1/blocks/{cid}` | Check whether the root block is present locally. |
| `GET /v1/directories/{cid}` | List immediate UnixFS directory entries as a map of names to CIDs. |
| `GET /v1/providers/{cid}` | Look up provider Bettor IDs through Relaytor. |
| `POST /v1/fetch` | Submit a download job. The `bettor_peer_id` field is optional; by default the daemon chooses from the announced providers. |
| `GET /v1/files/{cid}?complete=true` | Check that all file blocks are present before streaming bytes, so a client can fetch and retry after a missing-block response. |
