// Package client provides a small Go client for the local StorTor daemon.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"
)

type Client struct {
	HTTP       *http.Client
	SocketPath string
}

type Status struct {
	APIVersion   int    `json:"api_version"`
	BettorReady  bool   `json:"bettor_ready"`
	BettorPeerID string `json:"bettor_peer_id"`
	Error        string `json:"error"`
}

type TransferProgress struct {
	CID               string   `json:"cid"`
	State             string   `json:"state"`
	ProviderBettorIDs []string `json:"provider_bettor_ids"`
	BlocksComplete    int      `json:"blocks_complete"`
	BlocksTotal       int      `json:"blocks_total"`
	BytesComplete     int64    `json:"bytes_complete"`
	BytesTotal        int64    `json:"bytes_total"`
	Error             string   `json:"error,omitempty"`
}

type ReplicaStatus struct {
	BettorPeerID string `json:"bettor_peer_id"`
	Online       bool   `json:"online"`
	Pinned       bool   `json:"pinned"`
	Error        string `json:"error,omitempty"`
}

func New(socketPath string) *Client {
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
	}}
	return &Client{HTTP: &http.Client{Transport: transport, Timeout: 15 * time.Minute}, SocketPath: socketPath}
}

func (client *Client) request(ctx context.Context, method, path string, body io.Reader) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, method, "http://stortor.local"+path, body)
	if err != nil {
		return nil, err
	}
	response, err := client.HTTP.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode >= 400 {
		defer response.Body.Close()
		description, _ := io.ReadAll(io.LimitReader(response.Body, 2048))
		return nil, fmt.Errorf("StorTor API %s: %s", response.Status, description)
	}
	return response, nil
}

func (client *Client) Status(ctx context.Context) (Status, error) {
	response, err := client.request(ctx, http.MethodGet, "/v1/status", nil)
	if err != nil {
		return Status{}, err
	}
	defer response.Body.Close()
	var status Status
	err = json.NewDecoder(response.Body).Decode(&status)
	return status, err
}

func (client *Client) AddFile(ctx context.Context, contents io.Reader) (string, error) {
	response, err := client.request(ctx, http.MethodPost, "/v1/files", contents)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	var result struct {
		CID string `json:"cid"`
	}
	err = json.NewDecoder(response.Body).Decode(&result)
	return result.CID, err
}

func (client *Client) ReadFile(ctx context.Context, identifier string) (io.ReadCloser, error) {
	response, err := client.request(ctx, http.MethodGet, "/v1/files/"+url.PathEscape(identifier), nil)
	if err != nil {
		return nil, err
	}
	return response.Body, nil
}

func (client *Client) Fetch(ctx context.Context, identifier, bettorPeerID string) error {
	_, err := client.FetchTransfer(ctx, identifier, bettorPeerID)
	return err
}

func (client *Client) Replicate(ctx context.Context, identifier, bettorPeerID string) error {
	encoded, err := json.Marshal(map[string]string{"cid": identifier, "bettor_peer_id": bettorPeerID})
	if err != nil {
		return err
	}
	response, err := client.request(ctx, http.MethodPost, "/v1/replication", bytes.NewReader(encoded))
	if err != nil {
		return err
	}
	defer response.Body.Close()
	return nil
}

func (client *Client) Replicas(ctx context.Context, identifier string) ([]ReplicaStatus, error) {
	response, err := client.request(ctx, http.MethodGet, "/v1/replicas/"+url.PathEscape(identifier), nil)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	var result struct {
		Replicas []ReplicaStatus `json:"replicas"`
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result.Replicas, nil
}

func (client *Client) FetchTransfer(ctx context.Context, identifier, bettorPeerID string) (TransferProgress, error) {
	encoded, err := json.Marshal(map[string]string{"cid": identifier, "bettor_peer_id": bettorPeerID})
	if err != nil {
		return TransferProgress{}, err
	}
	response, err := client.request(ctx, http.MethodPost, "/v1/fetch", bytes.NewReader(encoded))
	if err != nil {
		return TransferProgress{}, err
	}
	defer response.Body.Close()
	var progress TransferProgress
	err = json.NewDecoder(response.Body).Decode(&progress)
	return progress, err
}

func (client *Client) TransferStatus(ctx context.Context, identifier string) (TransferProgress, error) {
	response, err := client.request(ctx, http.MethodGet, "/v1/transfers/"+url.PathEscape(identifier), nil)
	if err != nil {
		return TransferProgress{}, err
	}
	defer response.Body.Close()
	var progress TransferProgress
	err = json.NewDecoder(response.Body).Decode(&progress)
	return progress, err
}

func (client *Client) PauseTransfer(ctx context.Context, identifier string) error {
	response, err := client.request(ctx, http.MethodDelete, "/v1/transfers/"+url.PathEscape(identifier), nil)
	if err != nil {
		return err
	}
	return response.Body.Close()
}

func (client *Client) Pin(ctx context.Context, identifier string) error {
	response, err := client.request(ctx, http.MethodPut, "/v1/pins/"+url.PathEscape(identifier), nil)
	if err != nil {
		return err
	}
	return response.Body.Close()
}

func (client *Client) Unpin(ctx context.Context, identifier string) error {
	response, err := client.request(ctx, http.MethodDelete, "/v1/pins/"+url.PathEscape(identifier), nil)
	if err != nil {
		return err
	}
	return response.Body.Close()
}

func (client *Client) PublishName(ctx context.Context, identifier string) (string, error) {
	response, err := client.sendJSON(ctx, http.MethodPost, "/v1/names", map[string]string{"cid": identifier})
	if err != nil {
		return "", err
	}
	return response["name"], nil
}

func (client *Client) ResolveName(ctx context.Context, name, bettorPeerID string) (string, error) {
	response, err := client.sendJSON(ctx, http.MethodPost, "/v1/names/resolve", map[string]string{"name": name, "bettor_peer_id": bettorPeerID})
	if err != nil {
		return "", err
	}
	return response["value"], nil
}

func (client *Client) Stop(ctx context.Context) error {
	response, err := client.request(ctx, http.MethodPost, "/v1/stop", nil)
	if err != nil {
		return err
	}
	return response.Body.Close()
}

func (client *Client) sendJSON(ctx context.Context, method, path string, value any) (map[string]string, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	response, err := client.request(ctx, method, path, bytes.NewReader(encoded))
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	result := make(map[string]string)
	err = json.NewDecoder(response.Body).Decode(&result)
	return result, err
}
