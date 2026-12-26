package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/ipelmar/stortor/src/daemon"
)

func runInteractiveCLI(repositoryDirectory, bettorSocketPath string, input io.Reader, output io.Writer) error {
	reader := bufio.NewReader(input)
	apiSocket := daemon.SocketPath(repositoryDirectory)
	for {
		client := daemon.Client(apiSocket)
		status := "○ OFFLINE"
		bettor := "Bettor status unavailable"
		if response, err := daemon.Request(client, http.MethodGet, "/v1/status", nil); err == nil {
			status = "● RUNNING"
			var information struct {
				BettorReady  bool   `json:"bettor_ready"`
				BettorPeerID string `json:"bettor_peer_id"`
			}
			_ = json.NewDecoder(response.Body).Decode(&information)
			response.Body.Close()
			if information.BettorReady {
				bettor = "Bettor circuits ready · " + information.BettorPeerID
			} else {
				bettor = "Waiting for Bettor circuits"
			}
		}
		fmt.Fprint(output, "\033[2J\033[H\033[1;36m╭────────────────────────────────────────────────────────────╮\n│  STORTOR  ·  Private content network                    │\n╰────────────────────────────────────────────────────────────╯\033[0m\n")
		fmt.Fprintf(output, "\033[1;32m%s\033[0m  %s\n\n", status, bettor)
		fmt.Fprint(output, "  1  Start daemon          2  Add a file or directory\n  3  Fetch from Bettor ID  4  View pins\n  5  Pin content           6  Unpin content\n  7  Publish a name        8  Resolve a name\n  9  Export a CID          10 Local gateway\n  11 Stop daemon          12 Garbage collection\n  13 Replicate content     14 Check replicas\n  0  Quit interface\n\nSelect › ")
		choice, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		choice = strings.TrimSpace(choice)
		if choice == "0" || strings.EqualFold(choice, "q") {
			return nil
		}
		if choice == "1" {
			if status == "○ OFFLINE" {
				arguments := []string{"-data", repositoryDirectory, "-socket", bettorSocketPath, "start"}
				if strings.EqualFold(readPrompt(reader, output, "Accept incoming replication requests? (y/N)"), "y") {
					arguments = append(arguments, "--accept-replication")
				}
				if err := run(arguments, reader, output, output); err != nil {
					fmt.Fprintln(output, err)
				}
			}
			continue
		}
		if choice == "12" {
			if status != "○ OFFLINE" {
				fmt.Fprintln(output, "Stop the daemon before garbage collection.")
			} else {
				if err := run([]string{"-data", repositoryDirectory, "gc", "--dry-run"}, reader, output, output); err != nil {
					fmt.Fprintln(output, err)
				} else if strings.EqualFold(readPrompt(reader, output, "Delete the listed unpinned blocks? (y/N)"), "y") {
					if err := run([]string{"-data", repositoryDirectory, "gc"}, reader, output, output); err != nil {
						fmt.Fprintln(output, err)
					}
				}
			}
			continue
		}
		if status == "○ OFFLINE" && choice != "2" && choice != "9" {
			fmt.Fprintln(output, "Start the daemon with option 1 first.")
			continue
		}
		switch choice {
		case "2":
			path := readPrompt(reader, output, "File path")
			if err := run([]string{"-data", repositoryDirectory, "-socket", bettorSocketPath, "add", path}, reader, output, output); err != nil {
				fmt.Fprintln(output, err)
			}
		case "3":
			identifier := readPrompt(reader, output, "CID")
			peerID := readPrompt(reader, output, "Provider Bettor ID")
			body, _ := json.Marshal(map[string]string{"cid": identifier, "bettor_peer_id": peerID})
			response, err := daemon.Request(client, http.MethodPost, "/v1/fetch", bytes.NewReader(body))
			if err != nil {
				fmt.Fprintln(output, err)
				break
			}
			var progress struct {
				CID            string `json:"cid"`
				State          string `json:"state"`
				BlocksComplete int    `json:"blocks_complete"`
				BlocksTotal    int    `json:"blocks_total"`
				BytesComplete  int64  `json:"bytes_complete"`
				BytesTotal     int64  `json:"bytes_total"`
				Error          string `json:"error"`
			}
			err = json.NewDecoder(response.Body).Decode(&progress)
			response.Body.Close()
			if err != nil {
				fmt.Fprintln(output, err)
				break
			}
			for progress.State == "queued" || progress.State == "running" {
				fmt.Fprintf(output, "\r%s · %d/%d blocks · %d/%d bytes", progress.State, progress.BlocksComplete, progress.BlocksTotal, progress.BytesComplete, progress.BytesTotal)
				time.Sleep(time.Second)
				statusResponse, statusErr := daemon.Request(client, http.MethodGet, "/v1/transfers/"+progress.CID, nil)
				if statusErr != nil {
					fmt.Fprintln(output, statusErr)
					break
				}
				err = json.NewDecoder(statusResponse.Body).Decode(&progress)
				statusResponse.Body.Close()
				if err != nil {
					fmt.Fprintln(output, err)
					break
				}
			}
			fmt.Fprintf(output, "\rTransfer %s: %s (%d/%d blocks, %d bytes) %s\n", progress.CID, progress.State, progress.BlocksComplete, progress.BlocksTotal, progress.BytesComplete, progress.Error)
		case "4":
			response, err := daemon.Request(client, http.MethodGet, "/v1/pins", nil)
			showResponse(output, response, err)
		case "5":
			identifier := readPrompt(reader, output, "CID to pin")
			response, err := daemon.Request(client, http.MethodPut, "/v1/pins/"+identifier, nil)
			showResponse(output, response, err)
		case "6":
			identifier := readPrompt(reader, output, "CID to unpin")
			response, err := daemon.Request(client, http.MethodDelete, "/v1/pins/"+identifier, nil)
			showResponse(output, response, err)
		case "7":
			identifier := readPrompt(reader, output, "CID to publish")
			body, _ := json.Marshal(map[string]string{"cid": identifier})
			response, err := daemon.Request(client, http.MethodPost, "/v1/names", bytes.NewReader(body))
			showResponse(output, response, err)
		case "8":
			name := readPrompt(reader, output, "IPNS name")
			peerID := readPrompt(reader, output, "Provider Bettor ID")
			body, _ := json.Marshal(map[string]string{"name": name, "bettor_peer_id": peerID})
			response, err := daemon.Request(client, http.MethodPost, "/v1/names/resolve", bytes.NewReader(body))
			showResponse(output, response, err)
		case "9":
			identifier := readPrompt(reader, output, "CID to export")
			destination := readPrompt(reader, output, "New destination path")
			if err := run([]string{"-data", repositoryDirectory, "-socket", bettorSocketPath, "export", identifier, destination}, reader, output, output); err != nil {
				fmt.Fprintln(output, err)
			}
		case "10":
			fmt.Fprintln(output, "Local gateway: http://127.0.0.1:8080/ipfs/CID")
		case "11":
			response, err := daemon.Request(client, http.MethodPost, "/v1/stop", nil)
			showResponse(output, response, err)
		case "13":
			identifier := readPrompt(reader, output, "CID to replicate")
			peerID := readPrompt(reader, output, "Replica Bettor ID")
			body, _ := json.Marshal(map[string]string{"cid": identifier, "bettor_peer_id": peerID})
			response, err := daemon.Request(client, http.MethodPost, "/v1/replication", bytes.NewReader(body))
			showResponse(output, response, err)
		case "14":
			identifier := readPrompt(reader, output, "CID to check")
			response, err := daemon.Request(client, http.MethodGet, "/v1/replicas/"+identifier, nil)
			showResponse(output, response, err)
		}
		fmt.Fprint(output, "\nPress Enter to continue...")
		_, _ = reader.ReadString('\n')
	}
}

func readPrompt(reader *bufio.Reader, output io.Writer, label string) string {
	fmt.Fprintf(output, "%s › ", label)
	value, _ := reader.ReadString('\n')
	return strings.TrimSpace(value)
}
func showResponse(output io.Writer, response *http.Response, err error) {
	if err != nil {
		fmt.Fprintln(output, err)
		return
	}
	defer response.Body.Close()
	_, _ = io.Copy(output, response.Body)
}
