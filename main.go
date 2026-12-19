package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	managerURL := strings.TrimSpace(os.Getenv("FAAS_MANAGER_URL"))
	if managerURL == "" {
		managerURL = defaultManagerURL
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	fswitch := &FaaSwitch{
		managerURL:      managerURL,
		refreshInterval: Duration(1 * time.Second),
		syncInterval:    defaultSyncInterval,
		devices:         make(map[int64]*Device),
		managerClient:   &http.Client{Timeout: 10 * time.Second},
		metricsClient:   &http.Client{Timeout: 5 * time.Second},
	}

	if err := fswitch.syncDevices(ctx); err != nil {
		log.Printf("-> [Sync] aviso no sync inicial: %v", err)
	}

	go fswitch.syncLoop(ctx)
	fswitch.monitorLoop(ctx)
}
