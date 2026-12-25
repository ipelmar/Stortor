# Bettor-IPFS

Bettor-IPFS is a content addressed storage node being built on Bettor's circuit network. Its goal is IPFS-style block exchange and pinning where peer discovery, content queries, and transfers travel through Bettor circuits and Relaytor sessions.

This repository currently provides standard CIDv1 raw blocks, persistent local block storage, pin and unpin metadata, and a command line tool. **Provider discovery, remote block exchange, UnixFS, and a network daemon are still under development.**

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

The default repo is `~/.local/share/bettor-ipfs`. Set `BETTOR_IPFS_PATH` or pass `-data DIR` before a command to choose another location.

## Commands

```text
bettor-ipfs add FILE       store a file as one CIDv1 raw block
bettor-ipfs cat CID        write a local block to stdout
bettor-ipfs pin CID        keep a local block pinned
bettor-ipfs unpin CID      remove its pin record
bettor-ipfs pins           list local pins
bettor-ipfs status         show local storage and network readiness
```

See [docs/README.md](docs/README.md) for architecture, setup, command details, storage layout, and the network plan.

## Development

```sh
./scripts/test.sh
./scripts/build.sh
```

Source is under `src/`. Test files are under `tests/`. Bettor-IPFS is separate from Bettor and Relaytor and will use their APIs for private network transport.
