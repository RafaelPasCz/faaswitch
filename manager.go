package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"strings"
	"time"
)

func normalizeNodeLayer(raw string) NodeLayer {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(LayerFog):
		return LayerFog
	case string(LayerCloud):
		return LayerCloud
	default:
		return LayerEdge
	}
}

func cloneInt64Ptr(v *int64) *int64 {
	if v == nil {
		return nil
	}
	copyVal := *v
	return &copyVal
}

func equalInt64Ptr(a, b *int64) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func resolveManagerPolicies(md ManagerDevice) (layer NodeLayer, gatewayPort int, priority, maxCPU, maxRAM float64, maxConcurrency int, minInterval Duration) {
	layer = normalizeNodeLayer(md.Layer)

	gatewayPort = defaultAgentPort
	if md.GatewayPort != nil && *md.GatewayPort > 0 {
		gatewayPort = *md.GatewayPort
	}

	priority = defaultDevicePriority
	if md.Priority != nil && !math.IsNaN(*md.Priority) && !math.IsInf(*md.Priority, 0) && *md.Priority >= 0 {
		priority = *md.Priority
	}

	maxCPU = defaultMaxCPU
	if md.MaxCPU != nil && !math.IsNaN(*md.MaxCPU) && !math.IsInf(*md.MaxCPU, 0) && *md.MaxCPU > 0 && *md.MaxCPU <= 100 {
		maxCPU = *md.MaxCPU
	}

	maxRAM = defaultMaxRAM
	if md.MaxRAM != nil && !math.IsNaN(*md.MaxRAM) && !math.IsInf(*md.MaxRAM, 0) && *md.MaxRAM > 0 && *md.MaxRAM <= 100 {
		maxRAM = *md.MaxRAM
	}

	maxConcurrency = defaultMaxConcurrency
	if md.MaxConcurrency != nil && *md.MaxConcurrency > 0 {
		maxConcurrency = *md.MaxConcurrency
	}

	minInterval = defaultMinInterval
	if md.MinInterval >= 0 {
		minInterval = md.MinInterval
	}

	return layer, gatewayPort, priority, maxCPU, maxRAM, maxConcurrency, minInterval
}

func fetchManagerDevices(ctx context.Context, client *http.Client, managerURL string) ([]ManagerDevice, error) {
	if ctx == nil {
		return nil, fmt.Errorf("contexto HTTP não pode ser nil")
	}
	if client == nil {
		return nil, fmt.Errorf("cliente HTTP não pode ser nil")
	}

	normalizedBase := normalizeHTTPURL(managerURL)
	if normalizedBase == "" {
		return nil, fmt.Errorf("managerURL não pode ser vazia")
	}

	fullURL := normalizedBase + "/api/devices"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return nil, fmt.Errorf("erro ao montar requisição ao faas-manager: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("erro ao consultar faas-manager (%s): %w", fullURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("faas-manager retornou HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	var devices []ManagerDevice
	if err := json.NewDecoder(resp.Body).Decode(&devices); err != nil {
		return nil, fmt.Errorf("erro ao decodificar dispositivos do faas-manager: %w", err)
	}

	return devices, nil
}

// reconcileDevices mescla a lista remota em f.devices preservando métricas coletadas pelo monitorLoop.
func (f *FaaSwitch) reconcileDevices(remoteDevices []ManagerDevice) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.devices == nil {
		f.devices = make(map[int64]*Device)
	}

	seen := make(map[int64]bool, len(remoteDevices))
	for _, md := range remoteDevices {
		if md.ID <= 0 {
			continue
		}
		if md.Active != nil && !*md.Active {
			continue
		}

		seen[md.ID] = true

		name := strings.TrimSpace(md.Name)
		ip := strings.TrimSpace(md.IPAddress)
		promURL := normalizeHTTPURL(md.PrometheusURL)
		nodeExURL := strings.TrimSpace(md.NodeExporterURL)
		layer, gatewayPort, priority, maxCPU, maxRAM, maxConcurrency, minInterval := resolveManagerPolicies(md)

		existing, ok := f.devices[md.ID]
		if ok && existing != nil {
			existing.mu.Lock()
			topologyChanged := existing.IP != ip ||
				existing.Layer != layer ||
				existing.IsPrometheusHost != md.IsPrometheusHost ||
				normalizeHTTPURL(existing.PrometheusURL) != promURL ||
				strings.TrimSpace(existing.NodeExporterURL) != nodeExURL ||
				!equalInt64Ptr(existing.PrometheusHostID, md.PrometheusHostID)

			existing.Name = name
			existing.Layer = layer
			existing.IP = ip
			existing.IsFunctionHost = md.IsFunctionHost
			existing.GatewayPort = gatewayPort
			existing.IsPrometheusHost = md.IsPrometheusHost
			existing.PrometheusURL = promURL
			existing.NodeExporterURL = nodeExURL
			existing.PrometheusHostID = cloneInt64Ptr(md.PrometheusHostID)
			existing.Priority = priority
			existing.MaxCPU = maxCPU
			existing.MaxRAM = maxRAM
			existing.MaxConcurrency = maxConcurrency
			existing.MinInterval = minInterval

			if topologyChanged {
				if layer == LayerCloud {
					existing.Health = HealthHealthy
				} else {
					existing.Health = HealthUnknown
				}
			}
			existing.mu.Unlock()
			continue
		}

		health := HealthUnknown
		if layer == LayerCloud {
			health = HealthHealthy
		}

		f.devices[md.ID] = &Device{
			ID:               md.ID,
			Name:             name,
			Layer:            layer,
			IP:               ip,
			IsFunctionHost:   md.IsFunctionHost,
			GatewayPort:      gatewayPort,
			IsPrometheusHost: md.IsPrometheusHost,
			PrometheusURL:    promURL,
			NodeExporterURL:  nodeExURL,
			PrometheusHostID: cloneInt64Ptr(md.PrometheusHostID),
			Priority:         priority,
			MaxCPU:           maxCPU,
			MaxRAM:           maxRAM,
			MaxConcurrency:   maxConcurrency,
			MinInterval:      minInterval,
			Health:           health,
		}
	}

	for id := range f.devices {
		if !seen[id] {
			delete(f.devices, id)
		}
	}

	return len(seen)
}

func (f *FaaSwitch) syncDevices(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	f.mu.RLock()
	managerURL := f.managerURL
	client := f.managerClient
	f.mu.RUnlock()

	if strings.TrimSpace(managerURL) == "" {
		managerURL = defaultManagerURL
	}
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}

	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	remoteDevices, err := fetchManagerDevices(reqCtx, client, managerURL)
	cancel()
	if err != nil {
		return err
	}

	count := f.reconcileDevices(remoteDevices)
	log.Printf("-> [Sync] %d dispositivo(s) sincronizado(s) com o faas-manager (%s)", count, normalizeHTTPURL(managerURL))
	return nil
}

func (f *FaaSwitch) syncLoop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	f.mu.RLock()
	interval := f.syncInterval.Std()
	f.mu.RUnlock()
	if interval <= 0 {
		interval = defaultSyncInterval.Std()
	}

	for {
		if ctx.Err() != nil {
			return nil
		}

		if err := f.syncDevices(ctx); err != nil {
			log.Printf("-> [Sync] erro ao sincronizar dispositivos: %v", err)
		}

		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}
