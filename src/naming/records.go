// Package naming persists and validates standard IPNS records for Relaytor retrieval.
package naming

import (
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"time"

	bettoripfs "github.com/ipelmar/bettor-ipfs/src"
	"github.com/ipfs/boxo/ipns"
	ipfspath "github.com/ipfs/boxo/path"
	"github.com/ipfs/go-cid"
	crypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
)

func RoutingIdentifier(name string) (cid.Cid, error) {
	parsed, err := ipns.NameFromString(name)
	if err != nil {
		return cid.Undef, err
	}
	return bettoripfs.NewBlock([]byte("bettor-ipfs/ipns/" + parsed.String())).CID, nil
}

func Publish(directory string, target cid.Cid) (string, error) {
	directory = filepath.Join(directory, "names")
	if err := os.MkdirAll(directory, 0700); err != nil {
		return "", err
	}
	lock, err := os.OpenFile(filepath.Join(directory, "lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return "", err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return "", err
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	keyPath := filepath.Join(directory, "identity.key")
	encodedKey, err := os.ReadFile(keyPath)
	if errors.Is(err, os.ErrNotExist) {
		privateKey, _, err := crypto.GenerateEd25519Key(rand.Reader)
		if err != nil {
			return "", err
		}
		encodedKey, err = crypto.MarshalPrivateKey(privateKey)
		if err != nil {
			return "", err
		}
		if err := atomicWrite(keyPath, encodedKey); err != nil {
			return "", err
		}
	} else if err != nil {
		return "", err
	}
	privateKey, err := crypto.UnmarshalPrivateKey(encodedKey)
	if err != nil {
		return "", err
	}
	peerID, err := peer.IDFromPrivateKey(privateKey)
	if err != nil {
		return "", err
	}
	name := ipns.NameFromPeer(peerID)
	recordPath := filepath.Join(directory, name.String()+".ipns")
	var sequence uint64
	existing, err := os.ReadFile(recordPath)
	if err == nil {
		record, err := ipns.UnmarshalRecord(existing)
		if err != nil {
			return "", err
		}
		sequence, err = record.Sequence()
		if err != nil {
			return "", err
		}
		if sequence == ^uint64(0) {
			return "", errors.New("IPNS sequence exhausted")
		}
		sequence++
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	value, err := ipfspath.NewPath("/ipfs/" + target.String())
	if err != nil {
		return "", err
	}
	record, err := ipns.NewRecord(privateKey, value, sequence, time.Now().Add(24*time.Hour), time.Minute)
	if err != nil {
		return "", err
	}
	encoded, err := ipns.MarshalRecord(record)
	if err != nil {
		return "", err
	}
	return name.String(), atomicWrite(recordPath, encoded)
}

func Read(directory, name string) ([]byte, error) {
	parsed, err := ipns.NameFromString(name)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(filepath.Join(directory, "names", parsed.String()+".ipns"))
}

func Validate(name string, encoded []byte) (string, error) {
	parsed, err := ipns.NameFromString(name)
	if err != nil {
		return "", err
	}
	record, err := ipns.UnmarshalRecord(encoded)
	if err != nil {
		return "", err
	}
	if err := ipns.ValidateWithName(record, parsed); err != nil {
		return "", err
	}
	value, err := record.Value()
	if err != nil {
		return "", err
	}
	return value.String(), nil
}

func PublishedNames(directory string) ([]string, error) {
	matches, err := filepath.Glob(filepath.Join(directory, "names", "*.ipns"))
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(matches))
	for _, match := range matches {
		name := filepath.Base(match)
		names = append(names, name[:len(name)-5])
	}
	return names, nil
}

func atomicWrite(destination string, data []byte) error {
	temporary, err := os.CreateTemp(filepath.Dir(destination), ".name-")
	if err != nil {
		return err
	}
	defer os.Remove(temporary.Name())
	if _, err := temporary.Write(data); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Sync(); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	return os.Rename(temporary.Name(), destination)
}
