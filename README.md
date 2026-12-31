# StorTor

Content-addressed file and directory sharing over Bettor and Relaytor. Peer discovery, IPNS name resolution, and block transfers travel through the private overlay. Content peers are reached by Bettor IDs, with authenticated Relaytor sessions providing the transport.

## Quick setup

Requires Go 1.26 and a ready local Bettor node.

```sh
git clone https://github.com/ipelmar/stortor.git
cd stortor
./scripts/install.sh
export PATH="$HOME/.local/bin:$PATH"
stortor add ./my-directory
stortor pin CID
stortor replicate CID SOURCE_BETTOR_ID
stortor replicas CID
stortor serve
```

Replication is an explicit local action: run `stortor replicate CID SOURCE_BETTOR_ID` on the node that wants to keep the copy. No peer can make another node pin content remotely.

From another node:

```sh
stortor get CID PROVIDER_BETTOR_ID
stortor export CID ./downloaded
```

Additional commands:

```sh
stortor gateway
stortor gc --dry-run
stortor gc
```

The gateway serves local content at `http://127.0.0.1:8080/ipfs/CID`. Stop repository users before running garbage collection; pin content you want to retain.

Supports UnixFS files/directories, recursive retrieval and pin retention, explicit local replication, garbage collection, signed IPNS records, and Bitswap 1.2 protobuf messages over Relaytor. Ordinary Kubo peers cannot connect without a Relaytor transport adapter.

See [the detailed guide](docs/README.md) for configuration, protocol details, limitations, and testing.

## Interactive use and local API

Run `stortor` for the colored interactive console. Fetches retry announced providers, keep verified blocks on disk, and display transfer progress. Paused or interrupted downloads can be started again by submitting the same CID. Active download jobs resume automatically after daemon restart once Bettor is ready. Explicitly paused jobs remain paused. Choose **Start daemon** once; closing the console leaves it running. The console supports import, fetch, pin management, naming, export, gateway access, and shutdown.

For scripts and other apps, `stortor start` creates an owner-only Unix API socket. See the [local API reference](docs/README.md#background-daemon-and-local-api) for endpoints and examples. Use `stortor stop` to shut it down.


## Storage limits and recovery

```sh
stortor quota 10737418240  # 10 GiB of block storage
stortor quota              # show limit and usage
stortor quota 0            # unlimited (default)
```

The quota applies to block writes from imports and downloads across local processes. Reaching it stops new writes; it does not delete content or alter pins. Unpin unwanted content and run garbage collection, or raise the limit, then resubmit the download.

Daemon downloads persist their intent, reuse verified blocks after restart, and retry network failures while running. Fetching allows at most four network block requests across the daemon's transfer manager and one active request per provider contact. Multiple providers can supply different blocks in parallel.

Pin and unpin work directly with CIDs. IPNS naming is optional and is not required for storage or replication; no automatic naming renewal is enabled.

### Relaytor checkpoints for block downloads

StorTor saves private Relaytor checkpoints under the repository's `relaytor/` directory. Restarting a provider restores saved incoming sessions. A resumed download reuses verified cached blocks and can reopen a checkpoint for a missing block. If the provider lost its checkpoint, StorTor opens a fresh call. A partial response is requested again from the start of that block and verified against its CID before storage. Updated providers support checkpointed block requests. Older providers can still serve the legacy Bitswap exchange when they reject the new request format.
