package daemon

import (
	"context"
	"log"
	"time"
)

func (server *Server) transferParent() context.Context {
	if server.transferContext != nil {
		return server.transferContext
	}
	return context.Background()
}
func (server *Server) maintainTransfers(ctx context.Context) {
	for ctx.Err() == nil {
		node, err := server.node()
		if err == nil {
			manager, loadError := server.transfers(node)
			if loadError != nil {
				log.Printf("restore transfers: %v", loadError)
			} else {
				manager.RetryInterrupted(ctx)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(10 * time.Second):
		}
	}
}
