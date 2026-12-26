# Bettor-IPFS

Bettor-IPFS is a content-addressed block node built on Bettor and Relaytor. Provider discovery travels through Bettor circuits, and block transfer uses Relaytor sessions addressed through Bettor identities. It does not directly dial another Bettor-IPFS node by IP address.

The node provides CIDv1 UnixFS file import and reconstruction, persistent block storage, pin metadata, provider discovery, recursive remote block fetches, and a Relaytor based block service. It does not yet implement the full IPFS protocol or Bitswap compatibility.

## Quick start

Requires Go 1.26 or newer.

```sh
git clone https://github.com/ipelmar/bettor-ipfs.git
cd bettor-ipfs
./scripts/install.sh
export PATH="$HOME/.local/bin:$PATH"
printf 'hello from Bettor-IPFS\n' > hello.txt
CID=$(bettor-ipfs add hello.txt)
bettor-ipfs pin "$CID"
bettor-ipfs cat "$CID"
bettor-ipfs pins
```

For node-to-node use, run `bettor-ipfs serve` with a local Bettor node ready. Share the CID and your Bettor peer ID; another node can fetch with `bettor-ipfs get CID BETTOR_PEER_ID`. Provider discovery and block exchange run through Relaytor and Bettor circuits.

The default repo is `~/.local/share/bettor-ipfs`. Set `BETTOR_IPFS_PATH` or pass `-data DIR` before a command to choose another location.

## Commands

```text
bettor-ipfs add FILE       store a file as a CIDv1 UnixFS DAG
bettor-ipfs cat CID        write a local block to stdout
bettor-ipfs pin CID        keep a local block pinned
bettor-ipfs unpin CID      remove its pin record
bettor-ipfs pins           list local pins
bettor-ipfs status         show local storage and network readiness
bettor-ipfs get CID ID     fetch a file DAG through Relaytor sessions
bettor-ipfs serve          announce local blocks and serve requests
```

See [docs/README.md](docs/README.md) for architecture, setup, command details, storage layout, and the network plan.

## Development

```sh
./scripts/test.sh
./scripts/build.sh
```

Source is under `src/`. Test files are under `tests/`. Bettor-IPFS is separate from Bettor and Relaytor and uses their APIs for private network transport.

Directory support: `bettor-ipfs add DIRECTORY` imports nested files and directories; `bettor-ipfs export CID NEW_DESTINATION` restores them locally. Export refuses existing destinations and rejects unsafe entry names. Recursive network fetch follows directory links through Relaytor.
