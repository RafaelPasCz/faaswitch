package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
)

func TestBuildPrometheusMap(t *testing.T) {
	promHostID := int64(1)
	dedicatedPromID := int64(3)

	sw := &FaaSwitch{
		devices: map[int64]*Device{
			// Host Prometheus que também executa node_exporter e funções
			1: {
				ID:               1,
				Name:             "prom-and-node",
				Layer:            LayerEdge,
				IP:               "192.168.1.10",
				IsPrometheusHost: true,
				PrometheusURL:    "http://127.0.0.1:9090/",
				NodeExporterURL:  "http://192.168.1.10:9100",
			},
			// Dispositivo comum apontando para o host 1 via PrometheusHostID
			2: {
				ID:               2,
				Name:             "edge-worker-by-id",
				Layer:            LayerEdge,
				PrometheusHostID: &promHostID,
				NodeExporterURL:  "http://192.168.1.20:9100",
			},
			// Host Prometheus dedicado (sem NodeExporterURL nem IP): fornece a URL para quem aponta para ele, mas não entra como alvo
			3: {
				ID:               3,
				Name:             "dedicated-prom",
				Layer:            LayerFog,
				IsPrometheusHost: true,
				PrometheusURL:    "127.0.0.1:9090",
			},
			// Dispositivo usando somente IP (sem NodeExporterURL), apontando para o host 3 (mesma URL normalizada)
			4: {
				ID:               4,
				Name:             "edge-ip-only",
				Layer:            LayerFog,
				IP:               "192.168.1.30",
				PrometheusHostID: &dedicatedPromID,
			},
			// Dispositivo sem PrometheusHostID nem PrometheusURL: deve ser ignorado sem panic
			5: {
				ID:              5,
				Name:            "orphan-device",
				Layer:           LayerEdge,
				IP:              "192.168.1.40",
				NodeExporterURL: "http://192.168.1.40:9100",
			},
			// Nó Cloud: deve ser ignorado mesmo tendo PrometheusHostID e IP
			6: {
				ID:               6,
				Name:             "cloud-fallback",
				Layer:            LayerCloud,
				IP:               "34.10.10.10",
				PrometheusHostID: &promHostID,
			},
		},
	}

	got := sw.buildPrometheusMap()

	if len(got) != 1 {
		t.Fatalf("esperava 1 grupo normalizado de Prometheus, obteve %d: %+v", len(got), got)
	}

	const expectedKey = "http://127.0.0.1:9090"
	group, ok := got[expectedKey]
	if !ok {
		t.Fatalf("chave esperada %q ausente no mapa: %+v", expectedKey, got)
	}

	seen := make(map[string]bool, len(group))
	for _, dev := range group {
		seen[dev.Name] = true
	}

	wantIncluded := []string{"prom-and-node", "edge-worker-by-id", "edge-ip-only"}
	for _, name := range wantIncluded {
		if !seen[name] {
			t.Errorf("dispositivo %q deveria estar no grupo %q", name, expectedKey)
		}
	}

	wantExcluded := []string{"dedicated-prom", "orphan-device", "cloud-fallback"}
	for _, name := range wantExcluded {
		if seen[name] {
			t.Errorf("dispositivo %q não deveria estar no grupo %q", name, expectedKey)
		}
	}

	if len(group) != len(wantIncluded) {
		t.Fatalf("esperava %d dispositivos no grupo, obteve %d", len(wantIncluded), len(group))
	}
}

func TestParsePrometheusVector(t *testing.T) {
	if _, err := parsePrometheusVector(nil); err == nil {
		t.Fatalf("esperava erro para resposta nil")
	}

	if _, err := parsePrometheusVector(&PrometheusResponse{Status: "error"}); err == nil {
		t.Fatalf("esperava erro para status diferente de success")
	}

	emptyResp := &PrometheusResponse{Status: "success"}
	emptyMap, err := parsePrometheusVector(emptyResp)
	if err != nil {
		t.Fatalf("Data.Result vazio não deveria retornar erro: %v", err)
	}
	if len(emptyMap) != 0 {
		t.Fatalf("esperava mapa vazio, obteve %+v", emptyMap)
	}

	resp := &PrometheusResponse{Status: "success"}
	resp.Data.ResultType = "vector"
	resp.Data.Result = []PrometheusSample{
		{
			Metric: map[string]string{"instance": "192.168.1.10:9100"},
			Value:  [2]json.RawMessage{json.RawMessage(`1732582384.1`), json.RawMessage(`"42.5"`)},
		},
		{
			Metric: map[string]string{"instance": "192.168.1.20:9100"},
			Value:  [2]json.RawMessage{json.RawMessage(`1732582384.1`), json.RawMessage(`"78.25"`)},
		},
		{
			Metric: map[string]string{"instance": "nan-node:9100"},
			Value:  [2]json.RawMessage{json.RawMessage(`1732582384.1`), json.RawMessage(`"NaN"`)},
		},
		{
			Metric: map[string]string{"instance": "inf-pos:9100"},
			Value:  [2]json.RawMessage{json.RawMessage(`1732582384.1`), json.RawMessage(`"+Inf"`)},
		},
		{
			Metric: map[string]string{"instance": "inf-neg:9100"},
			Value:  [2]json.RawMessage{json.RawMessage(`1732582384.1`), json.RawMessage(`"-Inf"`)},
		},
		{
			Metric: map[string]string{"instance": "bad-json:9100"},
			Value:  [2]json.RawMessage{json.RawMessage(`1732582384.1`), json.RawMessage(`42.5`)}, // não é string
		},
		{
			Metric: map[string]string{"job": "node_exporter"}, // sem label instance
			Value:  [2]json.RawMessage{json.RawMessage(`1732582384.1`), json.RawMessage(`"15.0"`)},
		},
	}

	got, err := parsePrometheusVector(resp)
	if err != nil {
		t.Fatalf("erro inesperado em parsePrometheusVector: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("esperava apenas 2 instâncias válidas, obteve %d: %+v", len(got), got)
	}
	if got["192.168.1.10:9100"] != 42.5 {
		t.Errorf("valor inesperado para 192.168.1.10:9100: %v", got["192.168.1.10:9100"])
	}
	if got["192.168.1.20:9100"] != 78.25 {
		t.Errorf("valor inesperado para 192.168.1.20:9100: %v", got["192.168.1.20:9100"])
	}
}

func TestQueryPrometheusMetric(t *testing.T) {
	const wantedQuery = `up{job="node"}`

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" {
			t.Fatalf("path inesperado: %s", r.URL.Path)
		}
		if gotQuery := r.URL.Query().Get("query"); gotQuery != wantedQuery {
			t.Fatalf("query esperada %q, recebida %q", wantedQuery, gotQuery)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{
			"status": "success",
			"data": {
				"resultType": "vector",
				"result": [
					{"metric": {"instance": "node-a:9100"}, "value": [1732582384.0, "12.5"]},
					{"metric": {"instance": "node-b:9100"}, "value": [1732582384.0, "63.0"]}
				]
			}
		}`))
	}))
	defer server.Close()

	values, err := queryPrometheusMetric(context.Background(), server.Client(), server.URL+"/", wantedQuery)
	if err != nil {
		t.Fatalf("queryPrometheusMetric falhou: %v", err)
	}
	if len(values) != 2 || values["node-a:9100"] != 12.5 || values["node-b:9100"] != 63.0 {
		t.Fatalf("mapa inesperado: %+v", values)
	}

	errServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "prometheus indisponível", http.StatusInternalServerError)
	}))
	defer errServer.Close()

	if _, err := queryPrometheusMetric(context.Background(), errServer.Client(), errServer.URL, wantedQuery); err == nil {
		t.Fatalf("esperava erro para HTTP 500")
	}

	invalidCases := []struct {
		name    string
		ctx     context.Context
		client  *http.Client
		baseURL string
		query   string
	}{
		{"ctx nil", nil, server.Client(), server.URL, wantedQuery},
		{"client nil", context.Background(), nil, server.URL, wantedQuery},
		{"baseURL vazia", context.Background(), server.Client(), "   ", wantedQuery},
		{"query vazia", context.Background(), server.Client(), server.URL, "  "},
	}
	for _, tc := range invalidCases {
		if _, err := queryPrometheusMetric(tc.ctx, tc.client, tc.baseURL, tc.query); err == nil {
			t.Errorf("caso %q deveria retornar erro", tc.name)
		}
	}
}

func TestDeviceInstanceCandidates(t *testing.T) {
	cases := []struct {
		name string
		dev  *Device
		want []string
	}{
		{
			name: "NodeExporter com path e IP remoto igual (sem duplicata nem loopback)",
			dev: &Device{
				NodeExporterURL: "http://192.168.1.20:9100/metrics",
				IP:              "192.168.1.20",
			},
			want: []string{"192.168.1.20:9100"},
		},
		{
			name: "Loopback 127.0.0.1 adiciona localhost e deduplica com IP",
			dev: &Device{
				NodeExporterURL: "http://127.0.0.1:9100",
				IP:              "127.0.0.1",
			},
			want: []string{"127.0.0.1:9100", "localhost:9100"},
		},
		{
			name: "Loopback localhost adiciona 127.0.0.1 preservando porta customizada",
			dev: &Device{
				NodeExporterURL: "localhost:9200/metrics",
			},
			want: []string{"localhost:9200", "127.0.0.1:9200"},
		},
		{
			name: "Fallback apenas por IP com porta padrão 9100",
			dev: &Device{
				IP: "192.168.1.30",
			},
			want: []string{"192.168.1.30:9100"},
		},
	}

	for _, tc := range cases {
		got := tc.dev.instanceCandidates()
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: obteve %v, esperava %v", tc.name, got, tc.want)
		}
	}
}

func TestCollectPrometheusMetrics(t *testing.T) {
	var serverARequests atomic.Int32
	serverA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serverARequests.Add(1)
		query := r.URL.Query().Get("query")
		w.Header().Set("Content-Type", "application/json")

		switch {
		case strings.Contains(query, "node_cpu_seconds_total"):
			w.Write([]byte(`{
				"status": "success",
				"data": {
					"resultType": "vector",
					"result": [
						{"metric": {"instance": "localhost:9100"}, "value": [1732582384.0, "23.5"]},
						{"metric": {"instance": "192.168.1.30:9100"}, "value": [1732582384.0, "61.0"]}
					]
				}
			}`))
		case strings.Contains(query, "node_memory_MemAvailable_bytes"):
			w.Write([]byte(`{
				"status": "success",
				"data": {
					"resultType": "vector",
					"result": [
						{"metric": {"instance": "localhost:9100"}, "value": [1732582384.0, "48.25"]},
						{"metric": {"instance": "192.168.1.30:9100"}, "value": [1732582384.0, "74.5"]}
					]
				}
			}`))
		default:
			t.Fatalf("query inesperada recebida no servidor A: %s", query)
		}
	}))
	defer serverA.Close()

	serverB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "falha simulada no prometheus B", http.StatusInternalServerError)
	}))
	defer serverB.Close()

	promHostA := int64(1)
	localDev := &Device{
		ID:               1,
		Name:             "local-prom-node",
		Layer:            LayerEdge,
		IsPrometheusHost: true,
		PrometheusURL:    serverA.URL,
		NodeExporterURL:  "http://127.0.0.1:9100",
		IP:               "127.0.0.1",
		Health:           HealthUnknown,
	}
	remoteOK := &Device{
		ID:               2,
		Name:             "remote-edge-ok",
		Layer:            LayerEdge,
		PrometheusHostID: &promHostA,
		IP:               "192.168.1.30",
		Health:           HealthUnknown,
	}
	remoteMissing := &Device{
		ID:               3,
		Name:             "remote-edge-down",
		Layer:            LayerFog,
		PrometheusHostID: &promHostA,
		IP:               "192.168.1.40",
		Health:           HealthHealthy,
	}
	nodeOnFailedProm := &Device{
		ID:               4,
		Name:             "node-on-prom-b",
		Layer:            LayerFog,
		IsPrometheusHost: true,
		PrometheusURL:    serverB.URL,
		IP:               "192.168.2.10",
		Health:           HealthHealthy,
	}
	cloudDev := &Device{
		ID:            5,
		Name:          "cloud-fallback",
		Layer:         LayerCloud,
		PrometheusURL: serverB.URL,
		IP:            "34.10.10.10",
		Health:        HealthHealthy,
	}

	sw := &FaaSwitch{
		metricsClient: serverA.Client(),
		devices: map[int64]*Device{
			localDev.ID:         localDev,
			remoteOK.ID:         remoteOK,
			remoteMissing.ID:    remoteMissing,
			nodeOnFailedProm.ID: nodeOnFailedProm,
			cloudDev.ID:         cloudDev,
		},
	}

	sw.collectPrometheusMetrics(context.Background())

	if gotReqs := serverARequests.Load(); gotReqs != 2 {
		t.Fatalf("esperava exatamente 2 requisições no Servidor A (1 CPU + 1 RAM), recebeu %d", gotReqs)
	}

	localSnap := localDev.Snapshot()
	if localSnap.Health != HealthHealthy || localSnap.CPUUse != 23.5 || localSnap.RAMUse != 48.25 || localSnap.MetricsUpdatedAt.IsZero() {
		t.Fatalf("métricas inesperadas para localDev: %+v", localSnap)
	}

	remoteSnap := remoteOK.Snapshot()
	if remoteSnap.Health != HealthHealthy || remoteSnap.CPUUse != 61.0 || remoteSnap.RAMUse != 74.5 || remoteSnap.MetricsUpdatedAt.IsZero() {
		t.Fatalf("métricas inesperadas para remoteOK: %+v", remoteSnap)
	}

	if missingSnap := remoteMissing.Snapshot(); missingSnap.Health != HealthUnhealthy {
		t.Fatalf("remoteMissing deveria ter virado UNHEALTHY, veio %s", missingSnap.Health)
	}

	if failedSnap := nodeOnFailedProm.Snapshot(); failedSnap.Health != HealthUnhealthy {
		t.Fatalf("nodeOnFailedProm deveria ter virado UNHEALTHY, veio %s", failedSnap.Health)
	}

	if cloudSnap := cloudDev.Snapshot(); cloudSnap.Health != HealthHealthy || !cloudSnap.MetricsUpdatedAt.IsZero() {
		t.Fatalf("cloudDev não deveria ter sido alterado pela coleta: %+v", cloudSnap)
	}
}

func TestBuildPrometheusMapPromHostMonitoredByAnother(t *testing.T) {
	promAID := int64(1)
	promBID := int64(2)
	missingID := int64(999)

	sw := &FaaSwitch{
		devices: map[int64]*Device{
			// Dispositivo A roda o Prometheus A, mas seu próprio node_exporter é monitorado pelo Prometheus B.
			1: {
				ID:               1,
				Name:             "dev-a",
				Layer:            LayerFog,
				IsPrometheusHost: true,
				PrometheusURL:    "http://prom-a:9090",
				PrometheusHostID: &promBID,
				NodeExporterURL:  "http://192.168.1.10:9100",
			},
			// Dispositivo B roda o Prometheus B (dedicado, sem node_exporter/IP).
			2: {
				ID:               2,
				Name:             "dev-b",
				Layer:            LayerFog,
				IsPrometheusHost: true,
				PrometheusURL:    "http://prom-b:9090",
			},
			// Dispositivo C é monitorado pelo Prometheus A.
			3: {
				ID:               3,
				Name:             "dev-c",
				Layer:            LayerEdge,
				IP:               "192.168.1.30",
				PrometheusHostID: &promAID,
			},
			// Host Prometheus com PrometheusHostID inexistente: não deve cair por engano na própria PrometheusURL.
			4: {
				ID:               4,
				Name:             "dev-d-dangling-ref",
				Layer:            LayerEdge,
				IsPrometheusHost: true,
				PrometheusURL:    "http://prom-d:9090",
				PrometheusHostID: &missingID,
				IP:               "192.168.1.40",
			},
		},
	}

	got := sw.buildPrometheusMap()

	if len(got) != 2 {
		t.Fatalf("esperava exatamente 2 grupos (prom-a e prom-b), obteve %d: %+v", len(got), got)
	}

	groupA := got["http://prom-a:9090"]
	if len(groupA) != 1 || groupA[0].Name != "dev-c" {
		t.Fatalf("grupo prom-a deveria conter apenas [dev-c], obteve %+v", groupA)
	}

	groupB := got["http://prom-b:9090"]
	if len(groupB) != 1 || groupB[0].Name != "dev-a" {
		t.Fatalf("grupo prom-b deveria conter apenas [dev-a], obteve %+v", groupB)
	}

	if _, exists := got["http://prom-d:9090"]; exists {
		t.Fatalf("dev-d-dangling-ref não deveria cair na própria PrometheusURL quando PrometheusHostID não existe")
	}
}

func TestSelfMonitoredLoopbackFallback(t *testing.T) {
	promAID := int64(1)
	promBID := int64(2)

	selfMonitored := &Device{
		ID:               1,
		Name:             "meu-computador",
		Layer:            LayerEdge,
		IsPrometheusHost: true,
		PrometheusURL:    "http://192.168.100.103:9090",
		NodeExporterURL:  "http://192.168.100.103:9100",
		IP:               "192.168.100.103",
		Health:           HealthUnknown,
	}

	gotCandidates := selfMonitored.instanceCandidatesForPrometheus("http://192.168.100.103:9090")
	wantCandidates := []string{"192.168.100.103:9100", "localhost:9100", "127.0.0.1:9100"}
	if !reflect.DeepEqual(gotCandidates, wantCandidates) {
		t.Fatalf("candidatos inesperados para nó auto-monitorado: obteve %v, esperava %v", gotCandidates, wantCandidates)
	}

	remoteNode := &Device{
		ID:               3,
		Name:             "remote-node",
		Layer:            LayerEdge,
		PrometheusHostID: &promAID,
		IP:               "192.168.100.104",
		Health:           HealthHealthy,
	}
	if got := remoteNode.instanceCandidatesForPrometheus("http://192.168.100.103:9090"); !reflect.DeepEqual(got, []string{"192.168.100.104:9100"}) {
		t.Fatalf("nó remoto não deveria receber fallback de loopback: %v", got)
	}

	promAMonitoredByB := &Device{
		ID:               4,
		Name:             "prom-a-monitored-by-b",
		Layer:            LayerFog,
		IsPrometheusHost: true,
		PrometheusURL:    "http://prom-a:9090",
		PrometheusHostID: &promBID,
		NodeExporterURL:  "http://192.168.100.105:9100",
		IP:               "192.168.100.105",
		Health:           HealthUnknown,
	}
	if got := promAMonitoredByB.instanceCandidatesForPrometheus("http://prom-b:9090"); !reflect.DeepEqual(got, []string{"192.168.100.105:9100"}) {
		t.Fatalf("host Prometheus monitorado por outro Prometheus (Caso 1) não deveria receber fallback de loopback: %v", got)
	}

	// Teste ponta a ponta: Prometheus responde apenas "localhost:9100" enquanto o nó local está cadastrado com IP de LAN.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query().Get("query")
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(query, "node_cpu_seconds_total") {
			w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"instance":"localhost:9100"},"value":[1732582384.0,"18.5"]}]}}`))
			return
		}
		w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"instance":"localhost:9100"},"value":[1732582384.0,"52.0"]}]}}`))
	}))
	defer server.Close()

	selfMonitored.PrometheusURL = server.URL
	sw := &FaaSwitch{
		metricsClient: server.Client(),
		devices: map[int64]*Device{
			selfMonitored.ID: selfMonitored,
			remoteNode.ID:    remoteNode,
		},
	}

	sw.collectPrometheusMetrics(context.Background())

	selfSnap := selfMonitored.Snapshot()
	if selfSnap.Health != HealthHealthy || selfSnap.CPUUse != 18.5 || selfSnap.RAMUse != 52.0 {
		t.Fatalf("nó auto-monitorado deveria casar com localhost:9100 e ficar HEALTHY: %+v", selfSnap)
	}
	if remoteSnap := remoteNode.Snapshot(); remoteSnap.Health != HealthUnhealthy {
		t.Fatalf("nó remoto não deveria capturar métrica localhost:9100; esperava UNHEALTHY, veio %s", remoteSnap.Health)
	}
}
