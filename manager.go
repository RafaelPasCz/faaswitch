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

		devInstances := make(map[int64]*FunctionInstance)
		for _, inst := range f.instances {
			if inst == nil || inst.DeviceID != md.ID {
				continue
			}
			instCopy := *inst
			devInstances[inst.FunctionID] = &instCopy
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
			Instances:        devInstances,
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

func fetchManagerFunctions(ctx context.Context, client *http.Client, managerURL string) ([]ManagerFunction, error) {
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

	fullURL := normalizedBase + "/api/function/find-all"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return nil, fmt.Errorf("erro ao montar requisição de funções ao faas-manager: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("erro ao consultar funções no faas-manager (%s): %w", fullURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("faas-manager retornou HTTP %d ao listar funções: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	var functions []ManagerFunction
	if err := json.NewDecoder(resp.Body).Decode(&functions); err != nil {
		return nil, fmt.Errorf("erro ao decodificar funções do faas-manager: %w", err)
	}

	return functions, nil
}

// reconcileFunctions mescla o catálogo remoto em f.functions preservando ponteiros existentes em updates/renames.
func (f *FaaSwitch) reconcileFunctions(remoteFunctions []ManagerFunction) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.functions == nil {
		f.functions = make(map[int64]*Function)
	}

	seen := make(map[int64]bool, len(remoteFunctions))
	for _, mf := range remoteFunctions {
		if mf.ID <= 0 {
			continue
		}
		if mf.Active != nil && !*mf.Active {
			continue
		}

		name := strings.TrimSpace(mf.Name)
		if name == "" {
			continue
		}

		seen[mf.ID] = true
		dockerImage := strings.TrimSpace(mf.DockerImage)
		runtime := strings.TrimSpace(mf.Runtime)

		existing, ok := f.functions[mf.ID]
		if ok && existing != nil {
			existing.Name = name
			existing.DockerImage = dockerImage
			existing.Runtime = runtime
			continue
		}

		f.functions[mf.ID] = &Function{
			ID:          mf.ID,
			Name:        name,
			DockerImage: dockerImage,
			Runtime:     runtime,
		}
	}

	for id := range f.functions {
		if !seen[id] {
			delete(f.functions, id)
		}
	}

	return len(seen)
}

func (f *FaaSwitch) syncFunctions(ctx context.Context) error {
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
	remoteFunctions, err := fetchManagerFunctions(reqCtx, client, managerURL)
	cancel()
	if err != nil {
		return err
	}

	count := f.reconcileFunctions(remoteFunctions)
	log.Printf("-> [Sync] %d função(ões) sincronizada(s) com o faas-manager (%s)", count, normalizeHTTPURL(managerURL))
	return nil
}

func normalizeInstanceStatus(raw string) FunctionInstanceStatus {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case string(InstanceStatusDeploying):
		return InstanceStatusDeploying
	case string(InstanceStatusIdle):
		return InstanceStatusIdle
	case string(InstanceStatusExecuting):
		return InstanceStatusExecuting
	case string(InstanceStatusStopped):
		return InstanceStatusStopped
	case string(InstanceStatusMissing):
		return InstanceStatusMissing
	case string(InstanceStatusError):
		return InstanceStatusError
	default:
		return InstanceStatusUnknown
	}
}

func fetchManagerFunctionInstances(ctx context.Context, client *http.Client, managerURL string) ([]ManagerFunctionInstance, error) {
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

	fullURL := normalizedBase + "/api/function-instances/find-all"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return nil, fmt.Errorf("erro ao montar requisição de instâncias ao faas-manager: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("erro ao consultar instâncias no faas-manager (%s): %w", fullURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("faas-manager retornou HTTP %d ao listar instâncias: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	var instances []ManagerFunctionInstance
	if err := json.NewDecoder(resp.Body).Decode(&instances); err != nil {
		return nil, fmt.Errorf("erro ao decodificar instâncias do faas-manager: %w", err)
	}

	return instances, nil
}

func nonNegativeInt(ptr *int) int {
	if ptr == nil || *ptr < 0 {
		return 0
	}
	return *ptr
}

func parseOptionalRFC3339(raw string) time.Time {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.HasPrefix(trimmed, "0001-") {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339Nano, trimmed)
	if err != nil {
		parsed, err = time.Parse(time.RFC3339, trimmed)
		if err != nil {
			return time.Time{}
		}
	}
	if parsed.Year() <= 1 {
		return time.Time{}
	}
	return parsed
}

type unreachableInstanceWarning struct {
	functionName string
	deviceID     int64
	status       FunctionInstanceStatus
}

type instanceSyncSummary struct {
	total          int
	reachable      int
	warm           int
	activeRequests int
	unreachable    []unreachableInstanceWarning
}

// reconcileFunctionInstances atualiza f.instances e reconstrói dev.Instances com cópias isoladas por dispositivo.
func (f *FaaSwitch) reconcileFunctionInstances(remoteInstances []ManagerFunctionInstance) int {
	return f.reconcileFunctionInstancesWithSummary(remoteInstances).total
}

func (f *FaaSwitch) reconcileFunctionInstancesWithSummary(remoteInstances []ManagerFunctionInstance) instanceSyncSummary {
	f.mu.Lock()
	defer f.mu.Unlock()

	now := time.Now()
	newInstances := make(map[int64]*FunctionInstance, len(remoteInstances))
	instancesByDevice := make(map[int64]map[int64]*FunctionInstance)
	var summary instanceSyncSummary

	for _, mi := range remoteInstances {
		if mi.ID <= 0 {
			continue
		}
		if mi.Active != nil && !*mi.Active {
			continue
		}
		if mi.Function.ID <= 0 || (mi.Function.Active != nil && !*mi.Function.Active) {
			continue
		}
		if mi.Device.ID <= 0 || (mi.Device.Active != nil && !*mi.Device.Active) {
			continue
		}

		fnName := strings.TrimSpace(mi.Function.Name)
		if fnName == "" && f.functions != nil {
			if fn, ok := f.functions[mi.Function.ID]; ok && fn != nil {
				fnName = fn.Name
			}
		}

		status := normalizeInstanceStatus(mi.Status)
		agentReachable := mi.AgentReachable != nil && *mi.AgentReachable

		inst := &FunctionInstance{
			ID:             mi.ID,
			FunctionID:     mi.Function.ID,
			FunctionName:   fnName,
			DeviceID:       mi.Device.ID,
			Status:         status,
			DeployedAt:     strings.TrimSpace(mi.DeployedAt),
			AgentReachable: agentReachable,
		}

		if agentReachable {
			runningReplicas := nonNegativeInt(mi.RunningReplicas)
			warm := runningReplicas > 0
			if mi.Warm != nil {
				warm = *mi.Warm
			}

			inst.ActiveRequests = nonNegativeInt(mi.ActiveRequests)
			inst.RunningReplicas = runningReplicas
			inst.TotalReplicas = nonNegativeInt(mi.TotalReplicas)
			inst.MaxReplicas = nonNegativeInt(mi.MaxReplicas)
			inst.MaxConcurrency = nonNegativeInt(mi.MaxConcurrency)
			inst.IdleTimeoutSeconds = nonNegativeInt(mi.IdleTimeoutSeconds)
			inst.Warm = warm
			inst.LastUsedAt = parseOptionalRFC3339(mi.LastUsedAt)
			inst.RuntimeUpdatedAt = now

			summary.reachable++
			if warm {
				summary.warm++
			}
			summary.activeRequests += inst.ActiveRequests
		} else {
			if prev, ok := f.instances[mi.ID]; ok && prev != nil {
				inst.RuntimeUpdatedAt = prev.RuntimeUpdatedAt
				inst.LastUsedAt = prev.LastUsedAt
			}
			summary.unreachable = append(summary.unreachable, unreachableInstanceWarning{
				functionName: fnName,
				deviceID:     mi.Device.ID,
				status:       status,
			})
		}

		newInstances[mi.ID] = inst

		if instancesByDevice[mi.Device.ID] == nil {
			instancesByDevice[mi.Device.ID] = make(map[int64]*FunctionInstance)
		}
		instCopy := *inst
		instancesByDevice[mi.Device.ID][mi.Function.ID] = &instCopy
	}

	f.instances = newInstances

	for devID, dev := range f.devices {
		if dev == nil {
			continue
		}
		dev.mu.Lock()
		if devInsts, ok := instancesByDevice[devID]; ok {
			dev.Instances = devInsts
		} else {
			dev.Instances = make(map[int64]*FunctionInstance)
		}
		dev.mu.Unlock()
	}

	summary.total = len(newInstances)
	return summary
}

func (f *FaaSwitch) syncFunctionInstances(ctx context.Context) error {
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
	remoteInstances, err := fetchManagerFunctionInstances(reqCtx, client, managerURL)
	cancel()
	if err != nil {
		return err
	}

	summary := f.reconcileFunctionInstancesWithSummary(remoteInstances)
	log.Printf("-> [Runtime] %d instância(s) coletada(s) via faas-manager (%s) | alcançáveis=%d | quentes=%d | reqsAtivas=%d",
		summary.total, normalizeHTTPURL(managerURL), summary.reachable, summary.warm, summary.activeRequests)
	for _, warn := range summary.unreachable {
		log.Printf("-> [Runtime] aviso: agente inacessível via faas-manager para '%s' (deviceId=%d, statusPersistido=%s)",
			warn.functionName, warn.deviceID, warn.status)
	}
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
		if err := f.syncFunctions(ctx); err != nil {
			log.Printf("-> [Sync] erro ao sincronizar funções: %v", err)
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

func (f *FaaSwitch) runtimeLoop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	f.mu.RLock()
	interval := f.runtimeInterval.Std()
	f.mu.RUnlock()
	if interval <= 0 {
		interval = defaultRuntimeInterval.Std()
	}

	for {
		if ctx.Err() != nil {
			return nil
		}

		if err := f.syncFunctionInstances(ctx); err != nil {
			log.Printf("-> [Runtime] erro ao coletar estado das instâncias: %v", err)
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
