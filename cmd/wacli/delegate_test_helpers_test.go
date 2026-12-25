package main

import (
	"context"
	"net"
)

// Test-only conveniences: a delegate server without call delegation, and
// a direct connection handler with an optional media slot. Production
// always goes through startSendDelegateServer / delegateServer.handleConn.

func startSendDelegateServerForStore(ctx context.Context, storeDir string, spacing sendSpacing, execute sendDelegateExecutor) (func(), error) {
	return startSendDelegateServerForStoreWithCalls(ctx, storeDir, spacing, execute, nil)
}

func handleSendDelegateConn(ctx context.Context, conn net.Conn, execute sendDelegateExecutor, sendSlot chan struct{}, pacer *sendPacer, mediaSlots ...chan struct{}) {
	var mediaSlot chan struct{}
	if len(mediaSlots) != 0 {
		mediaSlot = mediaSlots[0]
	}
	srv := &delegateServer{execute: execute, sendSlot: sendSlot, mediaSlot: mediaSlot, pacer: pacer}
	srv.handleConn(ctx, conn)
}
