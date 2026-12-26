package naming

import (
	bettoripfs "github.com/ipelmar/bettor-ipfs/src"
	"github.com/ipfs/boxo/ipns"
	"testing"
)

func TestPublicationKeepsNameAndAdvancesSequence(t *testing.T) {
	directory := t.TempDir()
	first := bettoripfs.NewBlock([]byte("first"))
	second := bettoripfs.NewBlock([]byte("second"))
	name, err := Publish(directory, first.CID)
	if err != nil {
		t.Fatal(err)
	}
	updated, err := Publish(directory, second.CID)
	if err != nil || name != updated {
		t.Fatalf("name changed: %s %v", updated, err)
	}
	encoded, err := Read(directory, name)
	if err != nil {
		t.Fatal(err)
	}
	value, err := Validate(name, encoded)
	if err != nil || value != "/ipfs/"+second.CID.String() {
		t.Fatalf("%s %v", value, err)
	}
	record, err := ipns.UnmarshalRecord(encoded)
	if err != nil {
		t.Fatal(err)
	}
	sequence, err := record.Sequence()
	if err != nil || sequence != 1 {
		t.Fatalf("sequence=%d %v", sequence, err)
	}
	encoded[len(encoded)/2] ^= 255
	if _, err := Validate(name, encoded); err == nil {
		t.Fatal("accepted modified record")
	}
}
