package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestDurationJSON(t *testing.T) {
	type sample struct {
		Interval Duration `json:"interval"`
	}

	raw, err := json.Marshal(sample{Interval: Duration(500 * time.Millisecond)})
	if err != nil {
		t.Fatalf("erro ao serializar Duration: %v", err)
	}
	if string(raw) != `{"interval":"500ms"}` {
		t.Fatalf("JSON inesperado: %s", raw)
	}

	validCases := []struct {
		payload string
		want    time.Duration
	}{
		{`{"interval":"500ms"}`, 500 * time.Millisecond},
		{`{"interval":"15s"}`, 15 * time.Second},
		{`{"interval":"1m30s"}`, 90 * time.Second},
		{`{"interval":""}`, 0},
		{`{"interval":null}`, 0},
	}
	for _, tc := range validCases {
		var got sample
		if err := json.Unmarshal([]byte(tc.payload), &got); err != nil {
			t.Fatalf("erro inesperado ao decodificar %s: %v", tc.payload, err)
		}
		if got.Interval.Std() != tc.want {
			t.Errorf("%s -> obteve %v, esperava %v", tc.payload, got.Interval.Std(), tc.want)
		}
	}

	invalidPayloads := []string{
		`{"interval":500}`,
		`{"interval":"invalid"}`,
		`{"interval":"-5s"}`,
	}
	for _, payload := range invalidPayloads {
		var got sample
		if err := json.Unmarshal([]byte(payload), &got); err == nil {
			t.Errorf("esperava erro para %s, mas decodificou como %v", payload, got.Interval)
		}
	}
}

func TestDeviceSnapshot(t *testing.T) {
	promID := int64(2)
	updatedAt := time.Date(2026, 12, 18, 20, 0, 0, 0, time.UTC)

	dev := &Device{
		ID:               1,
		Name:             "edge-pi-01",
		Layer:            LayerEdge,
		IP:               "192.168.1.20",
		IsFunctionHost:   true,
		GatewayPort:      8081,
		PrometheusURL:    "http://192.168.1.10:9090",
		NodeExporterURL:  "http://192.168.1.20:9100",
		IsPrometheusHost: false,
		PrometheusHostID: &promID,
		Priority:         1.5,
		MaxCPU:           75.0,
		MaxRAM:           70.0,
		MaxConcurrency:   6,
		MinInterval:      Duration(250 * time.Millisecond),
		CPUUse:           42.5,
		RAMUse:           68.0,
		MetricsUpdatedAt: updatedAt,
		Health:           HealthHealthy,
		Instances: map[int64]*FunctionInstance{
			10: {
				ID:               100,
				FunctionID:       10,
				FunctionName:     "hello-python",
				DeviceID:         1,
				Status:           InstanceStatusIdle,
				DeployedAt:       "2026-12-20T20:30:00",
				AgentReachable:   true,
				Warm:             true,
				ActiveRequests:   2,
				RunningReplicas:  1,
				TotalReplicas:    2,
				LastUsedAt:       updatedAt,
				RuntimeUpdatedAt: updatedAt,
			},
		},
	}

	snap := dev.Snapshot()
	if snap.Name != "edge-pi-01" || snap.Layer != LayerEdge || !snap.IsFunctionHost || snap.GatewayPort != 8081 {
		t.Fatalf("snapshot inesperado (identificação): %+v", snap)
	}
	if snap.Priority != 1.5 || snap.MaxCPU != 75.0 || snap.MaxRAM != 70.0 || snap.MaxConcurrency != 6 || snap.MinInterval.Std() != 250*time.Millisecond {
		t.Fatalf("snapshot inesperado (políticas): %+v", snap)
	}
	if snap.CPUUse != 42.5 || snap.RAMUse != 68.0 || snap.Health != HealthHealthy || !snap.MetricsUpdatedAt.Equal(updatedAt) {
		t.Fatalf("snapshot inesperado (métricas): %+v", snap)
	}
	if len(snap.Instances) != 1 || snap.Instances[10].Status != InstanceStatusIdle || !snap.Instances[10].AgentReachable ||
		!snap.Instances[10].Warm || snap.Instances[10].ActiveRequests != 2 || snap.Instances[10].RunningReplicas != 1 ||
		!snap.Instances[10].LastUsedAt.Equal(updatedAt) || !snap.Instances[10].RuntimeUpdatedAt.Equal(updatedAt) {
		t.Fatalf("snapshot inesperado (instâncias): %+v", snap.Instances)
	}

	snap.Name = "alterado"
	snap.Layer = LayerCloud
	*snap.PrometheusHostID = 99
	snap.Priority = 9.0
	snap.MaxCPU = 10.0
	snap.CPUUse = 99.9
	snap.RAMUse = 99.9
	snap.Health = HealthUnhealthy
	snap.Instances[10].Status = InstanceStatusError
	snap.Instances[10].AgentReachable = false
	snap.Instances[10].Warm = false
	snap.Instances[10].ActiveRequests = 99
	snap.Instances[10].RunningReplicas = 99
	snap.Instances[10].LastUsedAt = time.Time{}
	snap.Instances[10].RuntimeUpdatedAt = time.Time{}

	if dev.Name != "edge-pi-01" || dev.Layer != LayerEdge || *dev.PrometheusHostID != 2 {
		t.Fatalf("Snapshot alterou campos de identificação do Device: %+v", dev)
	}
	if dev.Priority != 1.5 || dev.MaxCPU != 75.0 || dev.CPUUse != 42.5 || dev.RAMUse != 68.0 || dev.Health != HealthHealthy {
		t.Fatalf("Snapshot alterou políticas/métricas do Device: %+v", dev)
	}
	if dev.Instances[10].Status != InstanceStatusIdle || !dev.Instances[10].AgentReachable || !dev.Instances[10].Warm ||
		dev.Instances[10].ActiveRequests != 2 || dev.Instances[10].RunningReplicas != 1 ||
		!dev.Instances[10].LastUsedAt.Equal(updatedAt) || !dev.Instances[10].RuntimeUpdatedAt.Equal(updatedAt) {
		t.Fatalf("Snapshot compartilhou ponteiro de FunctionInstance com Device: %+v", dev.Instances[10])
	}

	rawSnap, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("erro ao serializar DeviceSnapshot: %v", err)
	}
	if !strings.Contains(string(rawSnap), `"deviceName":"alterado"`) || !strings.Contains(string(rawSnap), `"minInterval":"250ms"`) ||
		!strings.Contains(string(rawSnap), `"prometheusHostId":99`) || !strings.Contains(string(rawSnap), `"instances"`) ||
		!strings.Contains(string(rawSnap), `"agentReachable":false`) || !strings.Contains(string(rawSnap), `"warm":false`) ||
		!strings.Contains(string(rawSnap), `"activeRequests":99`) || !strings.Contains(string(rawSnap), `"runningReplicas":99`) {
		t.Fatalf("JSON inesperado para DeviceSnapshot: %s", rawSnap)
	}
}
