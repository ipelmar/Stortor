package network

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
	"github.com/ipfs/go-cid"
)

const resumableBlockAction = "stortor-block/2"
const maximumResumableBlock = 2 << 20

var errLegacyBlockProvider = errors.New("provider uses the legacy block protocol")

type blockRequest struct {
	Action string `json:"action"`
	ID     string `json:"id"`
	CID    string `json:"cid"`
}
type blockPart struct {
	ID     string `json:"id"`
	Offset int    `json:"offset"`
	Data   []byte `json:"data,omitempty"`
	Done   bool   `json:"done,omitempty"`
	Error  string `json:"error,omitempty"`
}
type checkpointClient interface {
	Resume(context.Context, string, relaytor.SessionOptions) (*relaytor.Session, error)
}

func (node *Node) checkpointPath(direction, key string) string {
	digest := sha256.Sum256([]byte(key))
	return filepath.Join(node.store.Directory(), "relaytor", direction, hex.EncodeToString(digest[:])+".json")
}

func (node *Node) resumableBlock(ctx context.Context, identifier cid.Cid, provider relaytor.Provider, client checkpointClient) (stortor.Block, error) {
	path := node.checkpointPath("outgoing", string(provider.RelaytorContactID)+":"+identifier.String())
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return stortor.Block{}, err
	}
	lock, err := os.OpenFile(path+".request-lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return stortor.Block{}, err
	}
	defer lock.Close()
	for {
		err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return stortor.Block{}, err
		}
		select {
		case <-ctx.Done():
			return stortor.Block{}, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	sessionContext, cancel := context.WithCancel(ctx)
	defer cancel()
	var session *relaytor.Session
	if _, statError := os.Stat(path); statError == nil {
		session, err = client.Resume(sessionContext, path, relaytor.SessionOptions{Recovery: relaytor.RecoveryOptions{SetupTimeout: 20 * time.Second}})
		if err != nil && ctx.Err() == nil {
			// A peer may have lost its checkpoint. Start another request on a fresh stream.
			if removeError := removeIdleCheckpoint(path); removeError != nil {
				return stortor.Block{}, errors.Join(err, removeError)
			}
		}
	} else if !errors.Is(statError, os.ErrNotExist) {
		return stortor.Block{}, statError
	}
	if session == nil && ctx.Err() == nil {
		session, err = node.client.Call(sessionContext, provider.RelaytorContactID, relaytor.SessionOptions{StatePath: path})
	}
	if err != nil {
		return stortor.Block{}, err
	}
	if session == nil {
		return stortor.Block{}, ctx.Err()
	}
	defer session.Suspend()
	if session.PeerID != provider.RelaytorContactID {
		return stortor.Block{}, errors.New("Relaytor authenticated a different provider")
	}
	var randomID [16]byte
	if _, err = rand.Read(randomID[:]); err != nil {
		return stortor.Block{}, err
	}
	request := blockRequest{resumableBlockAction, hex.EncodeToString(randomID[:]), identifier.String()}
	if err = json.NewEncoder(session).Encode(request); err != nil {
		return stortor.Block{}, err
	}
	_ = session.SetReadDeadline(time.Now().Add(2 * time.Minute))
	var data []byte
	done := false
	for !done {
		err = session.ReadLine(16<<10, func(line []byte) error {
			var part blockPart
			if err := json.Unmarshal(line, &part); err != nil {
				return err
			}
			if part.ID == "" && part.Error != "" {
				return errLegacyBlockProvider
			}
			if part.ID != request.ID {
				return nil
			}
			if part.Error != "" {
				return fmt.Errorf("provider: %s", part.Error)
			}
			if part.Offset == 0 {
				data = data[:0]
			}
			if part.Offset != len(data) || len(part.Data) > maximumResumableBlock-len(data) {
				return errors.New("invalid block response")
			}
			data = append(data, part.Data...)
			done = part.Done
			return nil
		})
		if err != nil {
			if errors.Is(err, errLegacyBlockProvider) {
				_ = session.Close()
				_ = session.Suspend()
				_ = removeIdleCheckpoint(path)
			}
			return stortor.Block{}, err
		}
	}
	block := stortor.Block{CID: identifier, Data: data}
	if err = block.Verify(); err != nil {
		return stortor.Block{}, err
	}
	if err = node.store.Put(block); err != nil {
		return stortor.Block{}, err
	}
	_ = session.Close()
	_ = session.Suspend()
	_ = removeIdleCheckpoint(path)
	return block, nil
}

func (node *Node) answerBlock(session *relaytor.Session, request blockRequest) error {
	identifier, err := cid.Decode(request.CID)
	if err != nil || len(request.ID) != 32 {
		return errors.New("invalid resumable block request")
	}
	block, err := node.store.Get(identifier)
	encoder := json.NewEncoder(session)
	if err != nil || len(block.Data) > maximumResumableBlock {
		return encoder.Encode(blockPart{ID: request.ID, Error: "block unavailable or exceeds transfer limit"})
	}
	for offset := 0; offset < len(block.Data); {
		end := min(offset+8192, len(block.Data))
		if err := encoder.Encode(blockPart{ID: request.ID, Offset: offset, Data: block.Data[offset:end]}); err != nil {
			return err
		}
		offset = end
	}
	return encoder.Encode(blockPart{ID: request.ID, Offset: len(block.Data), Done: true})
}

func (node *Node) serveCheckpoint(session *relaytor.Session, path string) {
	defer session.Suspend()
	for {
		var legacy []byte
		err := session.ReadLine(maxFrameSize, func(line []byte) error {
			var request blockRequest
			if err := json.Unmarshal(line, &request); err != nil {
				return err
			}
			if request.Action != resumableBlockAction {
				legacy = append(append([]byte(nil), line...), '\n')
				return nil
			}
			return node.answerBlock(session, request)
		})
		if err != nil {
			if errors.Is(err, io.EOF) {
				_ = os.Remove(path)
			}
			return
		}
		if legacy != nil {
			_ = node.serveBlockStream(&prefixedStream{Session: session, reader: io.MultiReader(bytes.NewReader(legacy), session)})
			_ = session.Close()
			_ = os.Remove(path)
			return
		}
	}
}

type prefixedStream struct {
	*relaytor.Session
	reader io.Reader
}

func (stream *prefixedStream) Read(output []byte) (int, error) { return stream.reader.Read(output) }

func (node *Node) resumeProviders(ctx context.Context, client checkpointClient) {
	directory := filepath.Dir(node.checkpointPath("incoming", ""))
	entries, err := os.ReadDir(directory)
	if err != nil {
		return
	}
	// Bound simultaneous rebuilds so a restart does not launch a circuit burst.
	slots := make(chan struct{}, 4)
	go func() {
		for _, entry := range entries {
			if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
				continue
			}
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			go func(path string) {
				session, err := client.Resume(ctx, path, relaytor.SessionOptions{Recovery: relaytor.RecoveryOptions{SetupTimeout: 30 * time.Second}})
				<-slots
				if err == nil {
					node.serveCheckpoint(session, path)
				}
			}(filepath.Join(directory, entry.Name()))
		}
	}()
}

func removeIdleCheckpoint(path string) error {
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return err
	}
	if err = os.Remove(path); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
