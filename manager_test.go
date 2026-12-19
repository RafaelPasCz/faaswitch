package main

import (
	"context"
	"net/http"
	"net/http/httptest"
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
