package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAddThenCatAndPin(t *testing.T) {
	root := t.TempDir()
	inputPath := filepath.Join(t.TempDir(), "message.txt")
	if err := os.WriteFile(inputPath, []byte("hello through Relaytor"), 0600); err != nil {
		t.Fatal(err)
	}
	var addOutput, diagnostics bytes.Buffer
	if err := run([]string{"-data", root, "add", inputPath}, strings.NewReader(""), &addOutput, &diagnostics); err != nil {
		t.Fatal(err)
	}
	cid := strings.TrimSpace(addOutput.String())
	if cid == "" {
		t.Fatal("add did not print a CID")
	}

	var catOutput bytes.Buffer
	if err := run([]string{"-data", root, "cat", cid}, strings.NewReader(""), &catOutput, &diagnostics); err != nil {
		t.Fatal(err)
	}
	if got := catOutput.String(); got != "hello through Relaytor" {
		t.Fatalf("cat returned %q", got)
	}
	if err := run([]string{"-data", root, "pin", cid}, strings.NewReader(""), &bytes.Buffer{}, &diagnostics); err != nil {
		t.Fatal(err)
	}
	var pins bytes.Buffer
	if err := run([]string{"-data", root, "pins"}, strings.NewReader(""), &pins, &diagnostics); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(pins.String(), cid) {
		t.Fatalf("pins output %q does not contain %s", pins.String(), cid)
	}
}
