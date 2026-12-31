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

func TestGatewayConditionalRequestsAndRangeLength(t *testing.T) {
	repository := stortor.NewMemoryStore()
	block := stortor.NewBlock([]byte("abcdefgh"))
	if err := repository.Put(block); err != nil {
		t.Fatal(err)
	}
	etag := `"` + block.CID.String() + `"`
	for _, test := range []struct {
		name, method, noneMatch, ifRange string
		status                           int
		body, length                     string
	}{
		{"matched range", "GET", "", etag, 206, "cde", "3"},
		{"stale range", "GET", "", `"stale"`, 200, "abcdefgh", "8"},
		{"cached result", "GET", "W/" + etag, "", 304, "", ""},
		{"head ignores range", "HEAD", "", "", 200, "", "8"},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(test.method, "/ipfs/"+block.CID.String(), nil)
			request.Header.Set("Range", "bytes=2-4")
			request.Header.Set("If-None-Match", test.noneMatch)
			request.Header.Set("If-Range", test.ifRange)
			response := httptest.NewRecorder()
			NewHandler(repository).ServeHTTP(response, request)
			result := response.Result()
			defer result.Body.Close()
			if response.Code != test.status || response.Body.String() != test.body || result.Header.Get("Content-Length") != test.length {
				t.Fatalf("status=%d content length=%q body=%q", response.Code, result.Header.Get("Content-Length"), response.Body.String())
			}
		})
	}
}
