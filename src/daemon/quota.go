package daemon

import (
	"encoding/json"
	"io"
	"net/http"
)

func (server *Server) storageQuota(response http.ResponseWriter, request *http.Request) {
	if request.Method == http.MethodPut {
		var input struct {
			LimitBytes *int64 `json:"limit_bytes"`
		}
		if err := json.NewDecoder(io.LimitReader(request.Body, 4096)).Decode(&input); err != nil || input.LimitBytes == nil {
			http.Error(response, "invalid quota", 400)
			return
		}
		if err := server.Repository.SetQuota(*input.LimitBytes); err != nil {
			http.Error(response, err.Error(), 409)
			return
		}
	}
	usage, err := server.Repository.StorageUsage()
	if err != nil {
		http.Error(response, err.Error(), 500)
		return
	}
	writeJSON(response, 200, usage)
}
