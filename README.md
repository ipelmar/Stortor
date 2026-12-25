# Bettor-IPFS

An IPFS-style content network built on Bettor circuits. This repository starts with content-addressed block storage and a small peer exchange API; UnixFS and full IPFS protocol compatibility are planned after public Relaytor peer sessions are available.

## Current scope

The initial module defines the block identity and local block store. Network retrieval depends on a public peer-session API in Relaytor. Relaytor's current API connects known contact IDs, so it cannot yet serve general IPFS provider discovery by itself.

## Development

```sh
go test ./...
go vet ./...
```
