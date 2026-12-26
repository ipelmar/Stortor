package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/ipelmar/Relaytor/src/relaytor"
	ipfsnode "github.com/ipelmar/bettor-ipfs/src"
	"github.com/ipelmar/bettor-ipfs/src/network"
	"github.com/ipelmar/bettor-ipfs/src/unixfs"
	"github.com/ipfs/go-cid"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
)

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "bettor-ipfs:", err)
		os.Exit(1)
	}
}
func run(args []string, input io.Reader, output, diagnostics io.Writer) error {
	flags := flag.NewFlagSet("bettor-ipfs", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	root := flags.String("data", defaultDataDirectory(), "Bettor-IPFS repository directory")
	socketPath := flags.String("socket", bettorSocketPath(), "local Bettor circuit API socket")
	if err := flags.Parse(args); err != nil {
		return err
	}
	args = flags.Args()
	if len(args) == 0 {
		return errors.New("commands: add, export, cat, get, pin, unpin, pins, serve, status")
	}
	store, err := ipfsnode.OpenFileStore(*root)
	if err != nil {
		return err
	}
	switch args[0] {
	case "add":
		if len(args) != 2 {
			return errors.New("usage: bettor-ipfs add FILE")
		}
		root, err := unixfs.ImportFilesystemPath(args[1], store)
		if err != nil {
			return err
		}
		fmt.Fprintln(output, root)
		return nil
	case "export":
		if len(args) != 3 {
			return errors.New("usage: bettor-ipfs export CID DESTINATION")
		}
		identifier, err := cid.Parse(args[1])
		if err != nil {
			return err
		}
		return unixfs.ExportFilesystemPath(identifier, args[2], store)
	case "get":
		if len(args) != 3 {
			return errors.New("usage: bettor-ipfs get CID BETTOR_PEER_ID")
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
	case "cat":
		if len(args) != 2 {
			return errors.New("usage: bettor-ipfs cat CID")
		}
		identifier, err := cid.Parse(args[1])
		if err != nil {
			return err
		}
		data, err := unixfs.ReadFile(identifier, store.Get)
		if err != nil {
			return err
		}
		_, err = output.Write(data)
		return err
	case "pin":
		if len(args) != 2 {
			return errors.New("usage: bettor-ipfs pin CID")
		}
		identifier, err := cid.Parse(args[1])
		if err != nil {
			return err
		}
		if err := store.Pin(identifier); err != nil {
			return err
		}
		fmt.Fprintln(output, "pinned", identifier)
		return nil
	case "unpin":
		if len(args) != 2 {
			return errors.New("usage: bettor-ipfs unpin CID")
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
		client := relaytor.NewClient(*socketPath)
		node, err := network.New(client, store)
		if err != nil {
			return err
		}
		node.OnError = func(nodeErr error) {
			fmt.Fprintln(diagnostics, "provider service:", nodeErr)
		}
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		if err := node.AnnounceAll(ctx); err != nil {
			fmt.Fprintln(diagnostics, "provider announcement:", err)
		}
		fmt.Fprintf(output, "Serving Bettor peer %s; provider records use Bettor circuits\n", node.PeerID())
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
	if value := os.Getenv("BETTOR_IPFS_PATH"); value != "" {
		return value
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "share", "bettor-ipfs")
}
