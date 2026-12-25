package main

import (
	"errors"
	"flag"
	"fmt"
	ipfsnode "github.com/ipelmar/bettor-ipfs/src"
	"github.com/ipfs/go-cid"
	"io"
	"os"
	"path/filepath"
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
	if err := flags.Parse(args); err != nil {
		return err
	}
	args = flags.Args()
	if len(args) == 0 {
		return errors.New("commands: add, cat, pin, unpin, pins, status")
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
		data, err := os.ReadFile(args[1])
		if err != nil {
			return err
		}
		block := ipfsnode.NewBlock(data)
		if err := store.Put(block); err != nil {
			return err
		}
		fmt.Fprintln(output, block.CID)
		return nil
	case "cat":
		if len(args) != 2 {
			return errors.New("usage: bettor-ipfs cat CID")
		}
		identifier, err := cid.Parse(args[1])
		if err != nil {
			return err
		}
		block, err := store.Get(identifier)
		if err != nil {
			return err
		}
		_, err = output.Write(block.Data)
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
	case "status":
		fmt.Fprintf(output, "Repository: %s\nBettor circuit socket: %s\nNetwork: peer transport API not connected\n", *root, bettorSocketPath())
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
