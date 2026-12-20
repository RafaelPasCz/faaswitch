package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFetchAndSyncDevices(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/devices" {
			t.Fatalf("requisição inesperada: %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`[
			{
				"id": 1,
				"active": true,
				"name": "fog-custom",
				"ipAddress": "192.168.1.10",
				"isPrometheusHost": true,
				"prometheusUrl": "192.168.1.10:9090/",
				"prometheusHostId": 2,
				"gatewayPort": 9081,
				"savedAt": "2026-12-18T21:00:00",
				"isFunctionHost": true,
				"nodeExporterUrl": "http://192.168.1.10:9100/metrics",
				"layer": "FOG",
				"priority": 2.5,
				"maxCpu": 75,
				"maxRam": 70,
				"maxConcurrency": 8,
				"minInterval": "500ms"
			},
			{
				"id": 2,
				"active": true,
				"name": "edge-defaults",
				"ipAddress": "192.168.1.20",
				"isPrometheusHost": false,
				"prometheusUrl": null,
				"prometheusHostId": null,
				"gatewayPort": null,
				"savedAt": "2026-12-18T21:05:00",
				"isFunctionHost": true,
				"nodeExporterUrl": "",
				"layer": null,
				"priority": null,
				"maxCpu": null,
				"maxRam": null,
				"maxConcurrency": null,
				"minInterval": null
			},
			{
				"id": 3,
				"active": true,
				"name": "cloud-node",
				"ipAddress": "34.10.20.30",
				"isPrometheusHost": false,
				"isFunctionHost": true,
				"layer": "cloud"
			},
			{
				"id": 4,
				"active": false,
				"name": "inactive-node",
				"ipAddress": "192.168.1.99"
			}
		]`))
	}))
	defer server.Close()

	sw := &FaaSwitch{
		managerURL:    server.URL + "/",
		managerClient: server.Client(),
		devices:       make(map[int64]*Device),
	}

	if err := sw.syncDevices(context.Background()); err != nil {
		t.Fatalf("syncDevices falhou: %v", err)
	}

	if len(sw.devices) != 3 {
		t.Fatalf("esperava 3 dispositivos ativos, obteve %d: %+v", len(sw.devices), sw.devices)
	}

	fog := sw.devices[1].Snapshot()
	if fog.Name != "fog-custom" || fog.Layer != LayerFog || fog.GatewayPort != 9081 || !fog.IsFunctionHost || !fog.IsPrometheusHost {
		t.Fatalf("dados básicos inesperados para fog-custom: %+v", fog)
	}
	if fog.PrometheusURL != "http://192.168.1.10:9090" || fog.PrometheusHostID == nil || *fog.PrometheusHostID != 2 {
		t.Fatalf("configuração Prometheus inesperada para fog-custom: %+v", fog)
	}
	if fog.Priority != 2.5 || fog.MaxCPU != 75 || fog.MaxRAM != 70 || fog.MaxConcurrency != 8 || fog.MinInterval.Std() != 500*time.Millisecond {
		t.Fatalf("políticas inesperadas para fog-custom: %+v", fog)
	}
	if fog.Health != HealthUnknown {
		t.Fatalf("dispositivo novo edge/fog deveria nascer UNKNOWN, veio %s", fog.Health)
	}

	def := sw.devices[2].Snapshot()
	if def.Layer != LayerEdge || def.GatewayPort != defaultAgentPort || def.Priority != defaultDevicePriority ||
		def.MaxCPU != defaultMaxCPU || def.MaxRAM != defaultMaxRAM || def.MaxConcurrency != defaultMaxConcurrency ||
		def.MinInterval != defaultMinInterval {
		t.Fatalf("defaults não aplicados corretamente para edge-defaults: %+v", def)
	}

	cloud := sw.devices[3].Snapshot()
	if cloud.Layer != LayerCloud || cloud.Health != HealthHealthy {
		t.Fatalf("nó cloud deveria nascer HEALTHY: %+v", cloud)
	}

	if _, exists := sw.devices[4]; exists {
		t.Fatalf("dispositivo inativo não deveria ter sido adicionado")
	}
}

func TestReconcileDevicesPreservesMetricsHandlesRenameAndRemoval(t *testing.T) {
	now := time.Date(2026, 12, 18, 22, 0, 0, 0, time.UTC)
	promID := int64(10)
	maxCPU80 := 80.0
	maxCPU65 := 65.0
	prio2 := 2.0

	sw := &FaaSwitch{
		devices: map[int64]*Device{
			1: {
				ID:               1,
				Name:             "edge-1",
				Layer:            LayerEdge,
				IP:               "192.168.1.11",
				PrometheusHostID: &promID,
				NodeExporterURL:  "http://192.168.1.11:9100",
				CPUUse:           33.5,
				RAMUse:           51.2,
				Health:           HealthHealthy,
				MetricsUpdatedAt: now,
			},
			2: {
				ID:               2,
				Name:             "edge-2",
				Layer:            LayerEdge,
				IP:               "192.168.1.12",
				PrometheusHostID: &promID,
				NodeExporterURL:  "http://192.168.1.12:9100",
				CPUUse:           12.0,
				RAMUse:           24.0,
				Health:           HealthHealthy,
				MetricsUpdatedAt: now,
			},
			3: {
				ID:     3,
				Name:   "removed-edge",
				Layer:  LayerEdge,
				IP:     "192.168.1.13",
				Health: HealthHealthy,
			},
		},
	}

	// Device 1 é renomeado e tem políticas alteradas (topologia de coleta intacta -> preserva métricas e Health).
	// Device 2 muda NodeExporterURL (topologia alterada -> reseta Health para UNKNOWN, preserva últimos valores de CPU/RAM).
	// Device 3 some da lista -> deve ser removido.
	sw.reconcileDevices([]ManagerDevice{
		{
			ID:               1,
			Name:             "edge-1-renamed",
			Layer:            "edge",
			IPAddress:        "192.168.1.11",
			PrometheusHostID: &promID,
			NodeExporterURL:  "http://192.168.1.11:9100",
			Priority:         &prio2,
			MaxCPU:           &maxCPU65,
		},
		{
			ID:               2,
			Name:             "edge-2",
			Layer:            "edge",
			IPAddress:        "192.168.1.12",
			PrometheusHostID: &promID,
			NodeExporterURL:  "http://192.168.1.12:9200",
			MaxCPU:           &maxCPU80,
		},
	})

	if len(sw.devices) != 2 {
		t.Fatalf("esperava 2 dispositivos após remoção de id=3, obteve %d", len(sw.devices))
	}

	d1 := sw.devices[1].Snapshot()
	if d1.Name != "edge-1-renamed" || d1.Priority != 2.0 || d1.MaxCPU != 65.0 {
		t.Fatalf("rename/políticas não aplicadas em device 1: %+v", d1)
	}
	if d1.CPUUse != 33.5 || d1.RAMUse != 51.2 || d1.Health != HealthHealthy || !d1.MetricsUpdatedAt.Equal(now) {
		t.Fatalf("métricas/health de device 1 deveriam ter sido preservados: %+v", d1)
	}

	d2 := sw.devices[2].Snapshot()
	if d2.NodeExporterURL != "http://192.168.1.12:9200" {
		t.Fatalf("NodeExporterURL não atualizada em device 2: %s", d2.NodeExporterURL)
	}
	if d2.Health != HealthUnknown {
		t.Fatalf("Health de device 2 deveria ter resetado para UNKNOWN após mudar NodeExporterURL, veio %s", d2.Health)
	}

	// Erro HTTP 500 no manager não pode limpar a topologia em memória.
	errServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "manager indisponível", http.StatusInternalServerError)
	}))
	defer errServer.Close()

	sw.managerURL = errServer.URL
	sw.managerClient = errServer.Client()
	if err := sw.syncDevices(context.Background()); err == nil {
		t.Fatalf("esperava erro quando faas-manager retorna HTTP 500")
	}
	if len(sw.devices) != 2 {
		t.Fatalf("falha HTTP no sync não deveria limpar devices em memória, restaram %d", len(sw.devices))
	}
}

func TestFetchAndSyncFunctions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/function/find-all" {
			t.Fatalf("requisição inesperada: %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`[
			{
				"id": 1,
				"active": true,
				"name": "  hello-python  ",
				"dockerImage": " switchfaas/hello-python:latest ",
				"runtime": " python3 ",
				"savedAt": "2026-12-20T20:00:00.123456"
			},
			{
				"id": 2,
				"active": true,
				"name": "img-resize",
				"dockerImage": "switchfaas/img-resize:v1",
				"runtime": "go",
				"savedAt": "2026-12-20T20:05:00"
			},
			{
				"id": 3,
				"active": false,
				"name": "deleted-fn",
				"dockerImage": "switchfaas/deleted:v1",
				"runtime": "python3",
				"savedAt": "2026-12-20T19:00:00"
			},
			{
				"id": 4,
				"active": true,
				"name": "   ",
				"dockerImage": "switchfaas/blank:v1",
				"runtime": "python3"
			}
		]`))
	}))
	defer server.Close()

	sw := &FaaSwitch{
		managerURL:    server.URL + "/",
		managerClient: server.Client(),
		functions:     make(map[int64]*Function),
	}

	if err := sw.syncFunctions(context.Background()); err != nil {
		t.Fatalf("syncFunctions falhou: %v", err)
	}

	if len(sw.functions) != 2 {
		t.Fatalf("esperava 2 funções ativas válidas, obteve %d: %+v", len(sw.functions), sw.functions)
	}

	fn1 := sw.functions[1]
	if fn1 == nil || fn1.Name != "hello-python" || fn1.DockerImage != "switchfaas/hello-python:latest" || fn1.Runtime != "python3" {
		t.Fatalf("função 1 inesperada: %+v", fn1)
	}

	fn2 := sw.functions[2]
	if fn2 == nil || fn2.Name != "img-resize" || fn2.DockerImage != "switchfaas/img-resize:v1" || fn2.Runtime != "go" {
		t.Fatalf("função 2 inesperada: %+v", fn2)
	}

	if _, exists := sw.functions[3]; exists {
		t.Fatalf("função soft-deleted (active=false) não deveria estar no catálogo")
	}
	if _, exists := sw.functions[4]; exists {
		t.Fatalf("função com nome em branco não deveria estar no catálogo")
	}
}

func TestReconcileFunctionsHandlesRenameUpdateRemovalAndError(t *testing.T) {
	activeTrue := true
	activeFalse := false

	originalPtr := &Function{
		ID:          1,
		Name:        "hello-python",
		DockerImage: "switchfaas/hello-python:v1",
		Runtime:     "python3",
	}

	sw := &FaaSwitch{
		functions: map[int64]*Function{
			1: originalPtr,
			2: {
				ID:          2,
				Name:        "old-fn",
				DockerImage: "switchfaas/old:v1",
				Runtime:     "go",
			},
			3: {
				ID:          3,
				Name:        "missing-fn",
				DockerImage: "switchfaas/missing:v1",
				Runtime:     "node",
			},
		},
	}

	count := sw.reconcileFunctions([]ManagerFunction{
		{
			ID:          1,
			Active:      &activeTrue,
			Name:        "hello-python-v2",
			DockerImage: "switchfaas/hello-python:v2",
			Runtime:     "python3.12",
		},
		{
			ID:          2,
			Active:      &activeFalse,
			Name:        "old-fn",
			DockerImage: "switchfaas/old:v1",
			Runtime:     "go",
		},
	})

	if count != 1 || len(sw.functions) != 1 {
		t.Fatalf("esperava 1 função após reconciliação, obteve count=%d len=%d", count, len(sw.functions))
	}

	if sw.functions[1] != originalPtr {
		t.Fatalf("ponteiro *Function deveria ter sido preservado no update/rename pelo mesmo ID")
	}
	if originalPtr.Name != "hello-python-v2" || originalPtr.DockerImage != "switchfaas/hello-python:v2" || originalPtr.Runtime != "python3.12" {
		t.Fatalf("campos atualizados inesperados para função 1: %+v", originalPtr)
	}

	errServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "manager indisponível", http.StatusInternalServerError)
	}))
	defer errServer.Close()

	sw.managerURL = errServer.URL
	sw.managerClient = errServer.Client()
	if err := sw.syncFunctions(context.Background()); err == nil {
		t.Fatalf("esperava erro quando faas-manager retorna HTTP 500")
	}
	if len(sw.functions) != 1 || sw.functions[1] != originalPtr {
		t.Fatalf("falha HTTP no sync não deveria limpar catálogo em memória: %+v", sw.functions)
	}
}

func TestFetchAndSyncFunctionInstances(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/function-instances/find-all" {
			t.Fatalf("requisição inesperada: %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`[
			{
				"id": 100,
				"active": true,
				"status": "idle",
				"deployedAt": "2026-12-20T20:30:00",
				"agentReachable": true,
				"warm": true,
				"activeRequests": 2,
				"runningReplicas": 2,
				"totalReplicas": 3,
				"maxReplicas": 5,
				"maxConcurrency": 4,
				"idleTimeoutSeconds": 60,
				"lastUsedAt": "2026-12-20T20:15:30Z",
				"function": {"id": 10, "active": true, "name": "hello-python"},
				"device": {"id": 1, "active": true, "name": "edge-1"}
			},
			{
				"id": 101,
				"active": true,
				"status": "STOPPED",
				"deployedAt": "2026-12-20T20:31:00",
				"agentReachable": true,
				"warm": false,
				"activeRequests": 0,
				"runningReplicas": 0,
				"totalReplicas": 1,
				"maxReplicas": 3,
				"maxConcurrency": 4,
				"idleTimeoutSeconds": 45,
				"lastUsedAt": "0001-01-01T00:00:00Z",
				"function": {"id": 11, "active": true, "name": ""},
				"device": {"id": 1, "active": true, "name": "edge-1"}
			},
			{
				"id": 105,
				"active": true,
				"status": "IDLE",
				"deployedAt": "2026-12-20T20:32:00",
				"agentReachable": false,
				"warm": null,
				"activeRequests": null,
				"runningReplicas": null,
				"totalReplicas": null,
				"maxReplicas": null,
				"maxConcurrency": null,
				"idleTimeoutSeconds": null,
				"lastUsedAt": null,
				"function": {"id": 13, "active": true, "name": "offline-fn"},
				"device": {"id": 2, "active": true, "name": "edge-2"}
			},
			{
				"id": 102,
				"active": false,
				"status": "STOPPED",
				"function": {"id": 10, "active": true, "name": "hello-python"},
				"device": {"id": 2, "active": true, "name": "edge-2"}
			},
			{
				"id": 103,
				"active": true,
				"status": "IDLE",
				"function": {"id": 12, "active": false, "name": "deleted-fn"},
				"device": {"id": 2, "active": true, "name": "edge-2"}
			},
			{
				"id": 104,
				"active": true,
				"status": "IDLE",
				"function": {"id": 10, "active": true, "name": "hello-python"},
				"device": {"id": 3, "active": false, "name": "deleted-dev"}
			}
		]`))
	}))
	defer server.Close()

	dev1 := &Device{ID: 1, Name: "edge-1", Instances: make(map[int64]*FunctionInstance)}
	dev2 := &Device{ID: 2, Name: "edge-2", Instances: make(map[int64]*FunctionInstance)}

	sw := &FaaSwitch{
		managerURL:    server.URL + "/",
		managerClient: server.Client(),
		devices: map[int64]*Device{
			1: dev1,
			2: dev2,
		},
		functions: map[int64]*Function{
			11: {ID: 11, Name: "fallback-name"},
		},
		instances: make(map[int64]*FunctionInstance),
	}

	if err := sw.syncFunctionInstances(context.Background()); err != nil {
		t.Fatalf("syncFunctionInstances falhou: %v", err)
	}

	if len(sw.instances) != 3 {
		t.Fatalf("esperava 3 instâncias ativas, obteve %d: %+v", len(sw.instances), sw.instances)
	}

	wantLastUsed := time.Date(2026, 12, 20, 20, 15, 30, 0, time.UTC)
	inst100 := sw.instances[100]
	if inst100 == nil || inst100.Status != InstanceStatusIdle || inst100.FunctionName != "hello-python" || inst100.DeviceID != 1 {
		t.Fatalf("instância 100 inesperada: %+v", inst100)
	}
	if !inst100.AgentReachable || !inst100.Warm || inst100.ActiveRequests != 2 || inst100.RunningReplicas != 2 ||
		inst100.TotalReplicas != 3 || inst100.MaxReplicas != 5 || inst100.MaxConcurrency != 4 ||
		inst100.IdleTimeoutSeconds != 60 || !inst100.LastUsedAt.Equal(wantLastUsed) || inst100.RuntimeUpdatedAt.IsZero() {
		t.Fatalf("telemetria runtime inesperada para instância 100: %+v", inst100)
	}

	inst101 := sw.instances[101]
	if inst101 == nil || inst101.Status != InstanceStatusStopped || inst101.FunctionName != "fallback-name" {
		t.Fatalf("instância 101 inesperada (deveria resolver nome via f.functions): %+v", inst101)
	}
	if !inst101.AgentReachable || inst101.Warm || inst101.ActiveRequests != 0 || inst101.RunningReplicas != 0 ||
		inst101.TotalReplicas != 1 || inst101.MaxReplicas != 3 || inst101.MaxConcurrency != 4 ||
		inst101.IdleTimeoutSeconds != 45 || !inst101.LastUsedAt.IsZero() || inst101.RuntimeUpdatedAt.IsZero() {
		t.Fatalf("telemetria runtime inesperada para instância 101: %+v", inst101)
	}

	inst105 := sw.instances[105]
	if inst105 == nil || inst105.Status != InstanceStatusIdle || inst105.AgentReachable || inst105.Warm ||
		inst105.ActiveRequests != 0 || inst105.RunningReplicas != 0 || inst105.TotalReplicas != 0 ||
		!inst105.LastUsedAt.IsZero() || !inst105.RuntimeUpdatedAt.IsZero() {
		t.Fatalf("instância inacessível 105 inesperada: %+v", inst105)
	}

	snap1 := dev1.Snapshot()
	if len(snap1.Instances) != 2 || snap1.Instances[10].ID != 100 || snap1.Instances[11].ID != 101 {
		t.Fatalf("dev1.Instances inesperada: %+v", snap1.Instances)
	}

	snap2 := dev2.Snapshot()
	if len(snap2.Instances) != 1 || snap2.Instances[13].ID != 105 || snap2.Instances[13].AgentReachable {
		t.Fatalf("dev2.Instances deveria conter apenas instância 105 inacessível: %+v", snap2.Instances)
	}
}

func TestReconcileFunctionInstancesUpdatesRemovalsAndError(t *testing.T) {
	activeTrue := true
	dev1 := &Device{
		ID:   1,
		Name: "edge-1",
		Instances: map[int64]*FunctionInstance{
			10: {ID: 100, FunctionID: 10, FunctionName: "hello-python", DeviceID: 1, Status: InstanceStatusIdle},
			20: {ID: 200, FunctionID: 20, FunctionName: "old-fn", DeviceID: 1, Status: InstanceStatusIdle},
		},
	}

	sw := &FaaSwitch{
		devices: map[int64]*Device{1: dev1},
		instances: map[int64]*FunctionInstance{
			100: {ID: 100, FunctionID: 10, FunctionName: "hello-python", DeviceID: 1, Status: InstanceStatusIdle},
			200: {ID: 200, FunctionID: 20, FunctionName: "old-fn", DeviceID: 1, Status: InstanceStatusIdle},
		},
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 50 {
			_ = dev1.Snapshot()
		}
	}()

	count := sw.reconcileFunctionInstances([]ManagerFunctionInstance{
		{
			ID:         100,
			Active:     &activeTrue,
			Status:     "EXECUTING",
			DeployedAt: "2026-12-20T20:32:00",
			Function:   ManagerFunction{ID: 10, Active: &activeTrue, Name: "hello-python"},
			Device:     ManagerDevice{ID: 1, Active: &activeTrue, Name: "edge-1"},
		},
	})
	wg.Wait()

	if count != 1 || len(sw.instances) != 1 {
		t.Fatalf("esperava 1 instância após remoção de 200, obteve count=%d len=%d", count, len(sw.instances))
	}
	if sw.instances[100].Status != InstanceStatusExecuting {
		t.Fatalf("status de instância 100 deveria ter atualizado para EXECUTING, veio %s", sw.instances[100].Status)
	}

	snap1 := dev1.Snapshot()
	if len(snap1.Instances) != 1 || snap1.Instances[10].Status != InstanceStatusExecuting {
		t.Fatalf("dev1.Instances inesperada após update/remoção: %+v", snap1.Instances)
	}

	errServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "manager indisponível", http.StatusInternalServerError)
	}))
	defer errServer.Close()

	sw.managerURL = errServer.URL
	sw.managerClient = errServer.Client()
	if err := sw.syncFunctionInstances(context.Background()); err == nil {
		t.Fatalf("esperava erro quando faas-manager retorna HTTP 500")
	}
	if len(sw.instances) != 1 || len(dev1.Snapshot().Instances) != 1 {
		t.Fatalf("falha HTTP no sync não deveria limpar instâncias em memória")
	}
}

func TestReconcileFunctionInstancesUnreachablePreservesLastRuntimeAndNewDeviceHydration(t *testing.T) {
	activeTrue := true
	reachableTrue := true
	reachableFalse := false
	warmTrue := true
	activeReqs := 3
	runningReps := 2
	totalReps := 2
	prevLastUsed := time.Date(2026, 12, 20, 20, 10, 0, 0, time.UTC)

	sw := &FaaSwitch{
		devices:   make(map[int64]*Device),
		instances: make(map[int64]*FunctionInstance),
	}

	// Primeira coleta: instância alcançável e quente antes de o dispositivo 1 existir em sw.devices.
	sw.reconcileFunctionInstances([]ManagerFunctionInstance{
		{
			ID:              100,
			Active:          &activeTrue,
			Status:          "EXECUTING",
			AgentReachable:  &reachableTrue,
			Warm:            &warmTrue,
			ActiveRequests:  &activeReqs,
			RunningReplicas: &runningReps,
			TotalReplicas:   &totalReps,
			LastUsedAt:      prevLastUsed.Format(time.RFC3339),
			Function:        ManagerFunction{ID: 10, Active: &activeTrue, Name: "hello-python"},
			Device:          ManagerDevice{ID: 1, Active: &activeTrue, Name: "edge-1"},
		},
	})

	firstUpdatedAt := sw.instances[100].RuntimeUpdatedAt
	if firstUpdatedAt.IsZero() {
		t.Fatalf("esperava RuntimeUpdatedAt preenchido na coleta alcançável")
	}

	// Dispositivo 1 é descoberto depois: reconcileDevices deve hidratar Device.Instances com cópia isolada.
	sw.reconcileDevices([]ManagerDevice{
		{ID: 1, Active: &activeTrue, Name: "edge-1", IPAddress: "192.168.1.10", IsFunctionHost: true},
	})
	hydrated := sw.devices[1].Snapshot()
	if len(hydrated.Instances) != 1 || hydrated.Instances[10].ID != 100 || !hydrated.Instances[10].Warm || hydrated.Instances[10].ActiveRequests != 3 {
		t.Fatalf("reconcileDevices não hidratou instâncias existentes no novo device: %+v", hydrated.Instances)
	}
	hydrated.Instances[10].ActiveRequests = 99
	if sw.instances[100].ActiveRequests != 3 {
		t.Fatalf("cópia hidratada compartilhou ponteiro com f.instances")
	}

	// Segunda coleta: agente fica inacessível -> zera Warm/ActiveRequests, preserva RuntimeUpdatedAt e LastUsedAt anteriores.
	sw.reconcileFunctionInstances([]ManagerFunctionInstance{
		{
			ID:             100,
			Active:         &activeTrue,
			Status:         "EXECUTING",
			AgentReachable: &reachableFalse,
			Function:       ManagerFunction{ID: 10, Active: &activeTrue, Name: "hello-python"},
			Device:         ManagerDevice{ID: 1, Active: &activeTrue, Name: "edge-1"},
		},
	})

	after := sw.instances[100]
	if after.AgentReachable || after.Warm || after.ActiveRequests != 0 || after.RunningReplicas != 0 || after.TotalReplicas != 0 {
		t.Fatalf("instância inacessível deveria zerar warm/contadores: %+v", after)
	}
	if !after.RuntimeUpdatedAt.Equal(firstUpdatedAt) || !after.LastUsedAt.Equal(prevLastUsed) {
		t.Fatalf("instância inacessível deveria preservar RuntimeUpdatedAt e LastUsedAt anteriores: got updated=%v lastUsed=%v", after.RuntimeUpdatedAt, after.LastUsedAt)
	}
}

func TestRuntimeLoopPollsAndStopsOnCancel(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			w.Write([]byte(`[{"id":100,"active":true,"status":"IDLE","agentReachable":true,"warm":false,"activeRequests":0,"runningReplicas":0,"totalReplicas":0,"function":{"id":10,"active":true,"name":"hello-python"},"device":{"id":1,"active":true,"name":"edge-1"}}]`))
			return
		}
		w.Write([]byte(`[{"id":100,"active":true,"status":"EXECUTING","agentReachable":true,"warm":true,"activeRequests":2,"runningReplicas":1,"totalReplicas":1,"function":{"id":10,"active":true,"name":"hello-python"},"device":{"id":1,"active":true,"name":"edge-1"}}]`))
	}))
	defer server.Close()

	dev := &Device{ID: 1, Name: "edge-1", Instances: make(map[int64]*FunctionInstance)}
	sw := &FaaSwitch{
		managerURL:      server.URL,
		managerClient:   server.Client(),
		runtimeInterval: Duration(10 * time.Millisecond),
		devices:         map[int64]*Device{1: dev},
		instances:       make(map[int64]*FunctionInstance),
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- sw.runtimeLoop(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for hits.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runtimeLoop retornou erro inesperado: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("runtimeLoop não encerrou após cancelamento do contexto")
	}

	if hits.Load() < 2 {
		t.Fatalf("esperava ao menos 2 polls no runtimeLoop, obteve %d", hits.Load())
	}

	snap := dev.Snapshot()
	inst := snap.Instances[10]
	if inst == nil || !inst.AgentReachable || !inst.Warm || inst.ActiveRequests != 2 || inst.Status != InstanceStatusExecuting {
		t.Fatalf("estado runtime inesperado após polling no runtimeLoop: %+v", inst)
	}
}
