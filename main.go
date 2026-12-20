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
		runtimeInterval: defaultRuntimeInterval,
		syncInterval:    defaultSyncInterval,
		devices:         make(map[int64]*Device),
		functions:       make(map[int64]*Function),
		instances:       make(map[int64]*FunctionInstance),
		managerClient:   &http.Client{Timeout: 10 * time.Second},
		metricsClient:   &http.Client{Timeout: 5 * time.Second},
	}

	if err := fswitch.syncDevices(ctx); err != nil {
		log.Printf("-> [Sync] aviso no sync inicial de dispositivos: %v", err)
	}
	if err := fswitch.syncFunctions(ctx); err != nil {
		log.Printf("-> [Sync] aviso no sync inicial de funções: %v", err)
	}
	if err := fswitch.syncFunctionInstances(ctx); err != nil {
		log.Printf("-> [Runtime] aviso na coleta inicial de instâncias: %v", err)
	}

	go fswitch.syncLoop(ctx)
	go fswitch.runtimeLoop(ctx)
	fswitch.monitorLoop(ctx)
}
