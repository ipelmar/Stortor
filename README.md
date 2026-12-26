# Bettor-IPFS

Content-addressed file and directory sharing over Bettor and Relaytor. Peer discovery, IPNS name resolution, and block transfers travel through the private overlay. Content peers are reached by Bettor IDs, with authenticated Relaytor sessions providing the transport.

## Quick setup

Requires Go 1.26 and a ready local Bettor node.

```sh
./scripts/install.sh
export PATH="$HOME/.local/bin:$PATH"
bettor-ipfs add ./my-directory
bettor-ipfs pin CID
bettor-ipfs serve
```

From another node:

```sh
bettor-ipfs get CID PROVIDER_BETTOR_ID
bettor-ipfs export CID ./downloaded
```

Additional commands:

```sh
bettor-ipfs name publish CID
bettor-ipfs name resolve IPNS_NAME PROVIDER_BETTOR_ID
bettor-ipfs gateway
bettor-ipfs gc --dry-run
bettor-ipfs gc
```

The gateway serves local content at `http://127.0.0.1:8080/ipfs/CID`. Stop repository users before running garbage collection; pin content you want to retain.

Supports UnixFS files/directories, recursive retrieval and pin retention, garbage collection, signed IPNS records, and Bitswap 1.2 protobuf messages over Relaytor. Ordinary Kubo peers cannot connect without a Relaytor transport adapter.

See [the detailed guide](docs/README.md) for configuration, protocol details, limitations, and testing.
