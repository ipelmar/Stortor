package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/ipelmar/Relaytor/src/relaytor"
	ipfsnode "github.com/ipelmar/stortor/src"
	"github.com/ipelmar/stortor/src/daemon"
	"github.com/ipelmar/stortor/src/gateway"
	"github.com/ipelmar/stortor/src/naming"
	"github.com/ipelmar/stortor/src/network"
	"github.com/ipelmar/stortor/src/retention"
	"github.com/ipelmar/stortor/src/unixfs"
	"github.com/ipfs/go-cid"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "stortor:", err)
		os.Exit(1)
	}
}
func run(args []string, input io.Reader, output, diagnostics io.Writer) error {
	flags := flag.NewFlagSet("stortor", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	root := flags.String("data", defaultDataDirectory(), "StorTor repository directory")
	socketPath := flags.String("socket", bettorSocketPath(), "local Bettor circuit API socket")
	if err := flags.Parse(args); err != nil {
		return err
	}
	args = flags.Args()
	if len(args) == 0 {
		return runInteractiveCLI(*root, *socketPath, input, output)
	}
	if args[0] == "ui" {
		return runInteractiveCLI(*root, *socketPath, input, output)
	}
	store, err := ipfsnode.OpenFileStore(*root)
	if err != nil {
		return err
	}
	releaseRepository, err := lockRepository(*root, args[0] == "gc")
	if err != nil {
		return err
	}
	defer releaseRepository()
	switch args[0] {
	case "daemon":
		acceptReplication, maximumReplicaBytes, err := parseReplicationSettings(args[1:], diagnostics)
		if err != nil {
			return err
		}
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		server := &daemon.Server{Repository: store, RepositoryDirectory: *root, BettorSocketPath: *socketPath}
		if acceptReplication {
			server.ReplicationMaxBytes = maximumReplicaBytes
		}
		return server.Serve(ctx, daemon.SocketPath(*root))
	case "start":
		acceptReplication, maximumReplicaBytes, err := parseReplicationSettings(args[1:], diagnostics)
		if err != nil {
			return err
		}
		socket := daemon.SocketPath(*root)
		if response, err := daemon.Request(daemon.Client(socket), "GET", "/v1/status", nil); err == nil {
			response.Body.Close()
			fmt.Fprintln(output, "StorTor is already running")
			return nil
		}
		if socketInformation, statError := os.Lstat(socket); statError == nil {
			if socketInformation.Mode()&os.ModeSocket == 0 {
				return errors.New("daemon socket path is occupied by a regular file")
			}
			connection, dialError := net.DialTimeout("unix", socket, time.Second)
			if dialError == nil {
				connection.Close()
				return errors.New("daemon socket is active but did not answer the status request")
			}
			if err := os.Remove(socket); err != nil {
				return err
			}
		} else if !errors.Is(statError, os.ErrNotExist) {
			return statError
		}
		executable, err := os.Executable()
		if err != nil {
			return err
		}
		logFile, err := os.OpenFile(filepath.Join(*root, "daemon.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			return err
		}
		defer logFile.Close()
		commandArguments := []string{"-data", *root, "-socket", *socketPath, "daemon"}
		if acceptReplication {
			commandArguments = append(commandArguments, "--accept-replication", "--max-replica-bytes", strconv.FormatInt(maximumReplicaBytes, 10))
		}
		command := exec.Command(executable, commandArguments...)
		command.Stdin = nil
		command.Stdout = logFile
		command.Stderr = logFile
		command.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		if err := command.Start(); err != nil {
			return err
		}
		_ = command.Process.Release()
		for attempt := 0; attempt < 40; attempt++ {
			if response, err := daemon.Request(daemon.Client(socket), "GET", "/v1/status", nil); err == nil {
				response.Body.Close()
				fmt.Fprintln(output, "StorTor is running in the background")
				return nil
			}
			time.Sleep(100 * time.Millisecond)
		}
		return fmt.Errorf("daemon did not become ready; see %s", filepath.Join(*root, "daemon.log"))
	case "stop":
		response, err := daemon.Request(daemon.Client(daemon.SocketPath(*root)), "POST", "/v1/stop", nil)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		fmt.Fprintln(output, "StorTor is stopping")
		return nil
	case "gc":
		if len(args) > 2 || (len(args) == 2 && args[1] != "--dry-run") {
			return errors.New("usage: stortor gc [--dry-run]")
		}
		removed, err := retention.Collect(*root, store, len(args) == 2)
		if err != nil {
			return err
		}
		for _, identifier := range removed {
			fmt.Fprintln(output, identifier)
		}
		return nil
	case "gateway":
		server := &http.Server{Addr: "127.0.0.1:8080", Handler: gateway.NewHandler(store), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		go func() {
			<-ctx.Done()
			shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			_ = server.Shutdown(shutdown)
		}()
		fmt.Fprintln(output, "Gateway: http://127.0.0.1:8080/ipfs/CID")
		err = server.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case "add":
		if len(args) != 2 {
			return errors.New("usage: stortor add FILE")
		}
		identifier, err := unixfs.ImportFilesystemPath(args[1], store)
		if err != nil {
			return err
		}
		fmt.Fprintln(output, identifier)
		announcement, _ := json.Marshal(map[string]string{"cid": identifier.String()})
		if response, err := daemon.Request(daemon.Client(daemon.SocketPath(*root)), "POST", "/v1/announce", bytes.NewReader(announcement)); err == nil {
			response.Body.Close()
		}
		return nil
	case "export":
		if len(args) != 3 {
			return errors.New("usage: stortor export CID DESTINATION")
		}
		identifier, err := cid.Parse(args[1])
		if err != nil {
			return err
		}
		return unixfs.ExportFilesystemPath(identifier, args[2], store)
	case "name":
		if len(args) < 3 {
			return errors.New("usage: name publish CID | name resolve NAME BETTOR_PEER_ID")
		}
		if args[1] == "publish" && len(args) == 3 {
			identifier, err := cid.Parse(args[2])
			if err != nil {
				return err
			}
			if _, err := retention.ReachableBlocks(identifier, store); err != nil {
				return err
			}
			if err := store.Pin(identifier); err != nil {
				return err
			}
			name, err := naming.Publish(*root, identifier)
			if err != nil {
				return err
			}
			fmt.Fprintln(output, name)
			node, err := network.New(relaytor.NewClient(*socketPath), store)
			if err != nil {
				return fmt.Errorf("name saved locally; start serve to announce it: %w", err)
			}
			return node.AnnouncePublishedNames(context.Background())
		}
		if args[1] == "resolve" && len(args) == 4 {
			node, err := network.New(relaytor.NewClient(*socketPath), store)
			if err != nil {
				return err
			}
			value, err := node.ResolveName(context.Background(), args[2], args[3])
			if err != nil {
				return err
			}
			fmt.Fprintln(output, value)
			return nil
		}
		return errors.New("usage: name publish CID | name resolve NAME BETTOR_PEER_ID")
	case "get":
		if len(args) != 3 {
			return errors.New("usage: stortor get CID BETTOR_PEER_ID")
		}
		identifier, err := cid.Parse(args[1])
		if err != nil {
			return err
		}
		client := relaytor.NewClient(*socketPath)
		node, err := network.New(client, store)
		if err != nil {
			return err
		}
		if err := node.FetchRecursive(context.Background(), identifier, args[2]); err != nil {
			return err
		}
		block, err := store.Get(identifier)
		if err != nil {
			return err
		}
		fmt.Fprintf(output, "fetched %s from Bettor peer %s (%d root bytes)\n", block.CID, args[2], len(block.Data))
		return nil
	case "replicate":
		if len(args) != 3 {
			return errors.New("usage: stortor replicate CID BETTOR_PEER_ID")
		}
		identifier, err := cid.Parse(args[1])
		if err != nil {
			return err
		}
		node, err := network.New(relaytor.NewClient(*socketPath), store)
		if err != nil {
			return err
		}
		if err := node.RequestReplica(context.Background(), identifier, args[2]); err != nil {
			return err
		}
		fmt.Fprintf(output, "replica confirmed: %s on Bettor peer %s\n", identifier, args[2])
		return nil
	case "replicas":
		if len(args) != 2 {
			return errors.New("usage: stortor replicas CID")
		}
		identifier, err := cid.Parse(args[1])
		if err != nil {
			return err
		}
		node, err := network.New(relaytor.NewClient(*socketPath), store)
		if err != nil {
			return err
		}
		statuses, err := node.ListReplicas(context.Background(), identifier)
		if err != nil {
			return err
		}
		for _, status := range statuses {
			state := "offline"
			if status.Online && status.Pinned {
				state = "pinned"
			} else if status.Online {
				state = "online, not pinned"
			}
			if status.Error != "" {
				state += ": " + status.Error
			}
			fmt.Fprintf(output, "%s\t%s\n", status.BettorPeerID, state)
		}
		if len(statuses) == 0 {
			fmt.Fprintln(output, "No providers found for this CID")
		}
		return nil
	case "cat":
		if len(args) != 2 {
			return errors.New("usage: stortor cat CID")
		}
		identifier, err := cid.Parse(args[1])
		if err != nil {
			return err
		}
		return unixfs.WriteFile(identifier, store.Get, output)
	case "pin":
		if len(args) != 2 {
			return errors.New("usage: stortor pin CID")
		}
		identifier, err := cid.Parse(args[1])
		if err != nil {
			return err
		}
		if _, err := retention.ReachableBlocks(identifier, store); err != nil {
			return err
		}
		if err := store.Pin(identifier); err != nil {
			return err
		}
		fmt.Fprintln(output, "pinned", identifier)
		return nil
	case "unpin":
		if len(args) != 2 {
			return errors.New("usage: stortor unpin CID")
		}
		identifier, err := cid.Parse(args[1])
		if err != nil {
			return err
		}
		if err := store.Unpin(identifier); err != nil {
			return err
		}
		fmt.Fprintln(output, "unpinned", identifier)
		return nil
	case "pins":
		entries, err := os.ReadDir(filepath.Join(*root, "pins"))
		if err != nil {
			return err
		}
		for _, entry := range entries {
			fmt.Fprintln(output, entry.Name())
		}
		return nil
	case "serve":
		acceptReplication, maximumReplicaBytes, err := parseReplicationSettings(args[1:], diagnostics)
		if err != nil {
			return err
		}
		client := relaytor.NewClient(*socketPath)
		node, err := network.New(client, store)
		if err != nil {
			return err
		}
		if acceptReplication {
			if err := node.EnableReplication(maximumReplicaBytes); err != nil {
				return err
			}
		}
		node.OnError = func(nodeErr error) {
			fmt.Fprintln(diagnostics, "provider service:", nodeErr)
		}
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		if err := node.AnnounceAll(ctx); err != nil {
			fmt.Fprintln(diagnostics, "provider announcement:", err)
		}
		fmt.Fprintf(output, "Serving Bettor peer %s; replication requests accepted: %t\n", node.PeerID(), acceptReplication)
		return node.Serve(ctx)
	case "status":
		status, statusErr := relaytor.NewClient(*socketPath).Status(context.Background())
		if statusErr != nil {
			fmt.Fprintf(output, "Repository: %s\nBettor circuit socket: %s\nNetwork: unavailable (%v)\n", *root, *socketPath, statusErr)
			return nil
		}
		fmt.Fprintf(output, "Repository: %s\nBettor peer ID: %s\nRelaytor contact ID: %s\nBettor circuits ready: %t\n", *root, status.BettorID, status.ContactID, status.Ready)
		return nil
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}
func bettorSocketPath() string {
	if data := os.Getenv("BETTOR_DATA"); data != "" {
		return filepath.Join(data, "control", "circuits.sock")
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "share", "bettor", "control", "circuits.sock")
}
func defaultDataDirectory() string {
	if value := os.Getenv("STORTOR_PATH"); value != "" {
		return value
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "share", "stortor")
}

const defaultReplicaByteLimit int64 = 1 << 30

func parseReplicationSettings(arguments []string, diagnostics io.Writer) (bool, int64, error) {
	settings := flag.NewFlagSet("replication", flag.ContinueOnError)
	settings.SetOutput(diagnostics)
	accept := settings.Bool("accept-replication", false, "allow peers to store and pin replicas")
	maximumBytes := settings.Int64("max-replica-bytes", defaultReplicaByteLimit, "maximum bytes accepted for one replica")
	if err := settings.Parse(arguments); err != nil {
		return false, 0, err
	}
	if settings.NArg() != 0 {
		return false, 0, errors.New("unexpected replication option argument")
	}
	if *maximumBytes < 1 {
		return false, 0, errors.New("max-replica-bytes must be positive")
	}
	return *accept, *maximumBytes, nil
}
