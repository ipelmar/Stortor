package gateway

import (
	stortor "github.com/ipelmar/stortor/src"
	"net/http/httptest"
	"testing"
)

func TestGatewayRangeAndMethodRestrictions(t *testing.T) {
	repository := stortor.NewMemoryStore()
	block := stortor.NewBlock([]byte("abcdefgh"))
	if err := repository.Put(block); err != nil {
		t.Fatal(err)
	}
	handler := NewHandler(repository)
	request := httptest.NewRequest("GET", "/ipfs/"+block.CID.String(), nil)
	request.Header.Set("Range", "bytes=2-4")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != 206 || response.Body.String() != "cde" {
		t.Fatalf("%d %q", response.Code, response.Body.String())
	}
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest("POST", "/ipfs/"+block.CID.String(), nil))
	if response.Code != 405 {
		t.Fatal(response.Code)
	}
}
