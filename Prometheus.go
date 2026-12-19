package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const defaultNodeExporterPort = "9100"

func fetchPrometheus(ctx context.Context, client *http.Client, baseURL, query string) (*PrometheusResponse, error) {
	if ctx == nil {
		return nil, fmt.Errorf("contexto HTTP não pode ser nil")
	}
	if client == nil {
		return nil, fmt.Errorf("cliente HTTP não pode ser nil")
	}

	normalizedBase := normalizeHTTPURL(baseURL)
	if normalizedBase == "" {
		return nil, fmt.Errorf("baseURL do Prometheus não pode ser vazia")
	}
	if strings.TrimSpace(query) == "" {
		return nil, fmt.Errorf("query PromQL não pode ser vazia")
	}

	params := url.Values{}
	params.Set("query", query)

	fullURL := normalizedBase + "/api/v1/query?" + params.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return nil, fmt.Errorf("erro ao montar requisição %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("erro na requisição do Prometheus: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("Prometheus retornou HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	var out PrometheusResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("erro ao decodificar resposta do Prometheus: %w", err)
	}

	if out.Status != "success" {
		return nil, fmt.Errorf("status inesperado do Prometheus: %s", out.Status)
	}

	return &out, nil
}

// parsePrometheusVector extrai os valores de uma resposta vetorial do Prometheus indexados pelo label "instance".
// Amostras inválidas (sem instance, não numéricas, NaN ou Inf) são ignoradas sem descartar o restante.
func parsePrometheusVector(resp *PrometheusResponse) (map[string]float64, error) {
	if resp == nil {
		return nil, fmt.Errorf("resposta do Prometheus nula")
	}
	if resp.Status != "success" {
		return nil, fmt.Errorf("status inesperado do Prometheus: %s", resp.Status)
	}

	values := make(map[string]float64, len(resp.Data.Result))
	for _, sample := range resp.Data.Result {
		instance := strings.TrimSpace(sample.Metric["instance"])
		if instance == "" || len(sample.Value[1]) == 0 {
			continue
		}

		var rawVal string
		if err := json.Unmarshal(sample.Value[1], &rawVal); err != nil {
			continue
		}

		val, err := strconv.ParseFloat(strings.TrimSpace(rawVal), 64)
		if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}

		values[instance] = val
	}

	return values, nil
}

// queryPrometheusMetric consulta o endpoint /api/v1/query e devolve o mapa instance -> valor.
func queryPrometheusMetric(ctx context.Context, client *http.Client, baseURL, query string) (map[string]float64, error) {
	resp, err := fetchPrometheus(ctx, client, baseURL, query)
	if err != nil {
		return nil, err
	}
	return parsePrometheusVector(resp)
}

// instanceCandidates extrai os identificadores "host:porta" possíveis para casar com o label "instance" do Prometheus.
// Prioriza NodeExporterURL, faz fallback para IP:9100 e espelha loopback (127.0.0.1 <-> localhost) apenas para nós locais.
func (d *Device) instanceCandidates() []string {
	return d.instanceCandidatesForPrometheus("")
}

// instanceCandidatesForPrometheus adiciona fallback de loopback (localhost / 127.0.0.1) somente quando
// o dispositivo é auto-monitorado pelo próprio Prometheus consultado, evitando contaminação de nós remotos.
func (d *Device) instanceCandidatesForPrometheus(promURL string) []string {
	if d == nil {
		return nil
	}

	d.mu.RLock()
	id := d.ID
	isPromHost := d.IsPrometheusHost
	promHostID := cloneInt64Ptr(d.PrometheusHostID)
	rawNodeExporter := strings.TrimSpace(d.NodeExporterURL)
	rawIP := strings.TrimSpace(d.IP)
	d.mu.RUnlock()

	seen := make(map[string]bool)
	var candidates []string
	appendUnique := func(host, port string) {
		if host == "" {
			return
		}
		if port == "" {
			port = defaultNodeExporterPort
		}
		addr := net.JoinHostPort(host, port)
		if !seen[addr] {
			seen[addr] = true
			candidates = append(candidates, addr)
		}
	}

	var promHost string
	if normalizedProm := normalizeHTTPURL(promURL); normalizedProm != "" {
		if parsedProm, err := url.Parse(normalizedProm); err == nil {
			promHost = strings.TrimSpace(parsedProm.Hostname())
		}
	}

	preferredPort := defaultNodeExporterPort
	hostMatchesProm := false

	for idx, raw := range []string{rawNodeExporter, rawIP} {
		normalized := normalizeHTTPURL(raw)
		if normalized == "" {
			continue
		}
		parsed, err := url.Parse(normalized)
		if err != nil {
			continue
		}

		host := strings.TrimSpace(parsed.Hostname())
		port := strings.TrimSpace(parsed.Port())
		if host == "" {
			continue
		}
		if idx == 0 && port != "" {
			preferredPort = port
		}
		if promHost != "" && strings.EqualFold(host, promHost) {
			hostMatchesProm = true
		}

		appendUnique(host, port)
		switch strings.ToLower(host) {
		case "127.0.0.1":
			appendUnique("localhost", port)
		case "localhost":
			appendUnique("127.0.0.1", port)
		}
	}

	if promURL != "" {
		explicitlyMonitoredByOther := promHostID != nil && *promHostID != id
		selfMonitored := !explicitlyMonitoredByOther && ((isPromHost && (promHostID == nil || *promHostID == id)) || hostMatchesProm)
		if selfMonitored {
			appendUnique("localhost", preferredPort)
			appendUnique("127.0.0.1", preferredPort)
		}
	}

	return candidates
}

func (d *Device) updateMetrics(cpu, ram float64, updatedAt time.Time) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	d.CPUUse = cpu
	d.RAMUse = ram
	d.Health = HealthHealthy
	d.MetricsUpdatedAt = updatedAt
}

func (d *Device) markUnhealthy() {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	d.Health = HealthUnhealthy
}

func findMetricForDevice(dev *Device, promURL string, metrics map[string]float64) (float64, string, bool) {
	if dev == nil || len(metrics) == 0 {
		return 0, "", false
	}
	for _, candidate := range dev.instanceCandidatesForPrometheus(promURL) {
		if val, ok := metrics[candidate]; ok {
			return val, candidate, true
		}
	}
	return 0, "", false
}

func sortedMapKeys(m map[string]float64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// collectPrometheusMetrics agrupa os dispositivos por servidor Prometheus, dispara 2 queries por servidor (CPU e RAM)
// e atualiza cada Device de forma isolada sob o mutex individual do dispositivo.
func (f *FaaSwitch) collectPrometheusMetrics(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}

	f.mu.RLock()
	queryCPU := f.queryCPU
	queryRAM := f.queryRAM
	client := f.metricsClient
	f.mu.RUnlock()

	if strings.TrimSpace(queryCPU) == "" {
		queryCPU = defaultCPUquery
	}
	if strings.TrimSpace(queryRAM) == "" {
		queryRAM = defaultRAMquery
	}
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}

	prometheusMap := f.buildPrometheusMap()
	for promURL, groupDevices := range prometheusMap {
		reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		cpuByInstance, errCPU := queryPrometheusMetric(reqCtx, client, promURL, queryCPU)
		ramByInstance, errRAM := queryPrometheusMetric(reqCtx, client, promURL, queryRAM)
		cancel()

		if errCPU != nil || errRAM != nil {
			log.Printf("-> [Monitor] erro ao consultar Prometheus (%s): cpuErr=%v | ramErr=%v", promURL, errCPU, errRAM)
			for _, dev := range groupDevices {
				dev.markUnhealthy()
			}
			continue
		}

		now := time.Now()
		for _, dev := range groupDevices {
			if dev == nil {
				continue
			}
			dev.mu.RLock()
			devName := dev.Name
			dev.mu.RUnlock()

			cpu, cpuInstance, cpuOK := findMetricForDevice(dev, promURL, cpuByInstance)
			ram, ramInstance, ramOK := findMetricForDevice(dev, promURL, ramByInstance)
			if !cpuOK || !ramOK {
				dev.markUnhealthy()
				log.Printf("-> [Monitor] métricas incompletas para '%s' em %s (cpuOK=%t, ramOK=%t, candidatos=%v, instanciasCPU=%v, instanciasRAM=%v)",
					devName, promURL, cpuOK, ramOK, dev.instanceCandidatesForPrometheus(promURL), sortedMapKeys(cpuByInstance), sortedMapKeys(ramByInstance))
				continue
			}

			dev.updateMetrics(cpu, ram, now)
			instanceLabel := cpuInstance
			if ramInstance != cpuInstance {
				instanceLabel = cpuInstance + "/" + ramInstance
			}
			log.Printf("-> [Monitor] %s (%s) | CPU: %.2f%% | RAM: %.2f%%", devName, instanceLabel, cpu, ram)
		}
	}
}

func normalizeHTTPURL(raw string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return ""
	}
	lower := strings.ToLower(trimmed)
	if !strings.HasPrefix(lower, "http://") && !strings.HasPrefix(lower, "https://") {
		return "http://" + trimmed
	}
	return trimmed
}

func (f *FaaSwitch) buildPrometheusMap() map[string][]*Device {
	f.mu.RLock()
	defer f.mu.RUnlock()

	// 1ª passada: indexa ID -> URL normalizada para qualquer ordem de iteração no map.
	promURLByID := make(map[int64]string)
	for _, dev := range f.devices {
		if dev == nil {
			continue
		}
		dev.mu.RLock()
		id := dev.ID
		isPromHost := dev.IsPrometheusHost
		rawPromURL := dev.PrometheusURL
		dev.mu.RUnlock()

		if !isPromHost {
			continue
		}
		promURL := normalizeHTTPURL(rawPromURL)
		if promURL == "" {
			continue
		}
		promURLByID[id] = promURL
	}

	// 2ª passada: agrupa apenas dispositivos monitoráveis pela URL do Prometheus.
	prometheusMap := make(map[string][]*Device)
	for _, dev := range f.devices {
		if dev == nil {
			continue
		}
		dev.mu.RLock()
		layer := dev.Layer
		promHostID := dev.PrometheusHostID
		rawPromURL := dev.PrometheusURL
		nodeExURL := strings.TrimSpace(dev.NodeExporterURL)
		ip := strings.TrimSpace(dev.IP)
		dev.mu.RUnlock()

		if layer == LayerCloud {
			continue
		}
		if nodeExURL == "" && ip == "" {
			continue
		}

		var promURL string
		if promHostID != nil {
			promURL = promURLByID[*promHostID]
		} else {
			promURL = normalizeHTTPURL(rawPromURL)
		}
		if promURL == "" {
			continue
		}

		prometheusMap[promURL] = append(prometheusMap[promURL], dev)
	}

	return prometheusMap
}

func (f *FaaSwitch) monitorLoop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	f.mu.RLock()
	interval := f.refreshInterval.Std()
	f.mu.RUnlock()
	if interval <= 0 {
		interval = defaultRefreshInterval.Std()
	}

	for {
		if ctx.Err() != nil {
			return nil
		}

		f.collectPrometheusMetrics(ctx)

		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}
