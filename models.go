package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	defaultManagerURL      = "http://localhost:8080"
	defaultAgentPort       = 8081
	defaultRefreshInterval = Duration(15 * time.Second)
	defaultRuntimeInterval = Duration(2 * time.Second)
	defaultSyncInterval    = Duration(30 * time.Second)
	defaultDevicePriority  = 1.0
	defaultMaxCPU          = 80.0
	defaultMaxRAM          = 80.0
	defaultMaxConcurrency  = 4
	defaultMinInterval     = Duration(0)
	defaultCPUquery        = `100 - (avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[1m])) * 100)`
	defaultRAMquery        = `avg by (instance) (100 * (1 - (node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)))`
)

// Duration representa intervalos de tempo serializados como strings legíveis em JSON (ex.: "500ms", "15s").
type Duration time.Duration

// Std converte Duration para time.Duration da biblioteca padrão.
func (d Duration) Std() time.Duration {
	return time.Duration(d)
}

// String formata a duração no padrão legível do Go.
func (d Duration) String() string {
	return time.Duration(d).String()
}

// MarshalJSON serializa Duration como string legível em vez de nanossegundos numéricos.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.String())
}

// UnmarshalJSON aceita null, "" ou strings no formato de time.ParseDuration e rejeita números ou negativos.
func (d *Duration) UnmarshalJSON(b []byte) error {
	trimmed := bytes.TrimSpace(b)
	if bytes.Equal(trimmed, []byte("null")) {
		*d = 0
		return nil
	}

	var raw string
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return fmt.Errorf("duração inválida %s: informe uma string legível como \"500ms\" ou \"15s\"", string(trimmed))
	}

	raw = strings.TrimSpace(raw)
	if raw == "" {
		*d = 0
		return nil
	}

	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("duração inválida %q: %w", raw, err)
	}
	if parsed < 0 {
		return fmt.Errorf("duração não pode ser negativa: %q", raw)
	}

	*d = Duration(parsed)
	return nil
}

// HealthStatus representa o estado de saúde de um dispositivo monitorado.
type HealthStatus string

const (
	HealthUnknown   HealthStatus = "UNKNOWN"
	HealthHealthy   HealthStatus = "HEALTHY"
	HealthUnhealthy HealthStatus = "UNHEALTHY"
)

// NodeLayer representa a camada física/lógica do dispositivo na topologia Edge/Fog/Cloud.
type NodeLayer string

const (
	LayerEdge  NodeLayer = "edge"
	LayerFog   NodeLayer = "fog"
	LayerCloud NodeLayer = "cloud"
)

// FunctionInstanceStatus representa o estado operacional de uma instância de função em um Device.
type FunctionInstanceStatus string

const (
	InstanceStatusUnknown   FunctionInstanceStatus = "UNKNOWN"
	InstanceStatusDeploying FunctionInstanceStatus = "DEPLOYING"
	InstanceStatusIdle      FunctionInstanceStatus = "IDLE"
	InstanceStatusExecuting FunctionInstanceStatus = "EXECUTING"
	InstanceStatusStopped   FunctionInstanceStatus = "STOPPED"
	InstanceStatusMissing   FunctionInstanceStatus = "MISSING"
	InstanceStatusError     FunctionInstanceStatus = "ERROR"
)

// FaaSwitch mantém o estado global do roteador adaptativo e os clientes HTTP compartilhados.
type FaaSwitch struct {
	mu              sync.RWMutex
	managerURL      string
	refreshInterval Duration
	runtimeInterval Duration
	syncInterval    Duration
	devices         map[int64]*Device
	functions       map[int64]*Function
	instances       map[int64]*FunctionInstance
	managerClient   *http.Client
	metricsClient   *http.Client
	queryCPU        string
	queryRAM        string
}

// Function representa uma definição abstrata de função sincronizada do catálogo do faas-manager.
type Function struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	DockerImage string `json:"dockerImage"`
	Runtime     string `json:"runtime"`
}

// FunctionInstance representa a associação entre uma Function e um Device sincronizada do faas-manager.
type FunctionInstance struct {
	ID                 int64                  `json:"id"`
	FunctionID         int64                  `json:"functionId"`
	FunctionName       string                 `json:"functionName"`
	DeviceID           int64                  `json:"deviceId"`
	Status             FunctionInstanceStatus `json:"status"`
	DeployedAt         string                 `json:"deployedAt,omitempty"`
	AgentReachable     bool                   `json:"agentReachable"`
	Warm               bool                   `json:"warm"`
	ActiveRequests     int                    `json:"activeRequests"`
	RunningReplicas    int                    `json:"runningReplicas"`
	TotalReplicas      int                    `json:"totalReplicas"`
	MaxReplicas        int                    `json:"maxReplicas,omitempty"`
	MaxConcurrency     int                    `json:"maxConcurrency,omitempty"`
	IdleTimeoutSeconds int                    `json:"idleTimeoutSeconds,omitempty"`
	LastUsedAt         time.Time              `json:"lastUsedAt,omitzero"`
	RuntimeUpdatedAt   time.Time              `json:"runtimeUpdatedAt,omitzero"`
}

// Device representa um nó monitorado pelo FaaSwitch.
type Device struct {
	mu sync.RWMutex

	ID               int64                       `json:"id,omitempty"`
	Name             string                      `json:"deviceName"`
	Layer            NodeLayer                   `json:"layer,omitempty"`
	IP               string                      `json:"deviceIp"`
	IsFunctionHost   bool                        `json:"isFunctionHost"`
	GatewayPort      int                         `json:"gatewayPort,omitempty"`
	PrometheusURL    string                      `json:"prometheusApi"`
	NodeExporterURL  string                      `json:"nodeExporterUrl,omitempty"`
	IsPrometheusHost bool                        `json:"isPrometheusHost"`
	PrometheusHostID *int64                      `json:"prometheusHostId,omitempty"`
	Priority         float64                     `json:"priority"`
	MaxCPU           float64                     `json:"maxCpu"`
	MaxRAM           float64                     `json:"maxRam"`
	MaxConcurrency   int                         `json:"maxConcurrency"`
	MinInterval      Duration                    `json:"minInterval"`
	CPUUse           float64                     `json:"cpuUse"`
	RAMUse           float64                     `json:"ramUse"`
	MetricsUpdatedAt time.Time                   `json:"metricsUpdatedAt"`
	Health           HealthStatus                `json:"health"`
	Instances        map[int64]*FunctionInstance `json:"instances,omitempty"`
}

// DeviceSnapshot representa uma cópia imutável e sem mutex de Device, segura para serialização JSON.
type DeviceSnapshot struct {
	ID               int64                       `json:"id,omitempty"`
	Name             string                      `json:"deviceName"`
	Layer            NodeLayer                   `json:"layer,omitempty"`
	IP               string                      `json:"deviceIp"`
	IsFunctionHost   bool                        `json:"isFunctionHost"`
	GatewayPort      int                         `json:"gatewayPort,omitempty"`
	PrometheusURL    string                      `json:"prometheusApi"`
	NodeExporterURL  string                      `json:"nodeExporterUrl,omitempty"`
	IsPrometheusHost bool                        `json:"isPrometheusHost"`
	PrometheusHostID *int64                      `json:"prometheusHostId,omitempty"`
	Priority         float64                     `json:"priority"`
	MaxCPU           float64                     `json:"maxCpu"`
	MaxRAM           float64                     `json:"maxRam"`
	MaxConcurrency   int                         `json:"maxConcurrency"`
	MinInterval      Duration                    `json:"minInterval"`
	CPUUse           float64                     `json:"cpuUse"`
	RAMUse           float64                     `json:"ramUse"`
	MetricsUpdatedAt time.Time                   `json:"metricsUpdatedAt"`
	Health           HealthStatus                `json:"health"`
	Instances        map[int64]*FunctionInstance `json:"instances,omitempty"`
}

// Snapshot retorna uma cópia isolada e livre de mutex do Device.
func (d *Device) Snapshot() DeviceSnapshot {
	d.mu.RLock()
	defer d.mu.RUnlock()

	var promHostIDCopy *int64
	if d.PrometheusHostID != nil {
		v := *d.PrometheusHostID
		promHostIDCopy = &v
	}

	instCopies := make(map[int64]*FunctionInstance, len(d.Instances))
	for fnID, inst := range d.Instances {
		if inst == nil {
			continue
		}
		instCopy := *inst
		instCopies[fnID] = &instCopy
	}

	return DeviceSnapshot{
		ID:               d.ID,
		Name:             d.Name,
		Layer:            d.Layer,
		IP:               d.IP,
		IsFunctionHost:   d.IsFunctionHost,
		GatewayPort:      d.GatewayPort,
		PrometheusURL:    d.PrometheusURL,
		NodeExporterURL:  d.NodeExporterURL,
		IsPrometheusHost: d.IsPrometheusHost,
		PrometheusHostID: promHostIDCopy,
		Priority:         d.Priority,
		MaxCPU:           d.MaxCPU,
		MaxRAM:           d.MaxRAM,
		MaxConcurrency:   d.MaxConcurrency,
		MinInterval:      d.MinInterval,
		CPUUse:           d.CPUUse,
		RAMUse:           d.RAMUse,
		MetricsUpdatedAt: d.MetricsUpdatedAt,
		Health:           d.Health,
		Instances:        instCopies,
	}
}

// ManagerDevice espelha o DTO JSON retornado por GET /api/devices no faas-manager.
type ManagerDevice struct {
	ID               int64    `json:"id"`
	Active           *bool    `json:"active"`
	Name             string   `json:"name"`
	IPAddress        string   `json:"ipAddress"`
	IsPrometheusHost bool     `json:"isPrometheusHost"`
	PrometheusURL    string   `json:"prometheusUrl"`
	PrometheusHostID *int64   `json:"prometheusHostId"`
	GatewayPort      *int     `json:"gatewayPort"`
	SavedAt          string   `json:"savedAt"`
	IsFunctionHost   bool     `json:"isFunctionHost"`
	NodeExporterURL  string   `json:"nodeExporterUrl"`
	Layer            string   `json:"layer"`
	Priority         *float64 `json:"priority"`
	MaxCPU           *float64 `json:"maxCpu"`
	MaxRAM           *float64 `json:"maxRam"`
	MaxConcurrency   *int     `json:"maxConcurrency"`
	MinInterval      Duration `json:"minInterval"`
}

// ManagerFunction espelha o DTO JSON retornado por GET /api/function/find-all no faas-manager.
type ManagerFunction struct {
	ID          int64  `json:"id"`
	Active      *bool  `json:"active"`
	Name        string `json:"name"`
	DockerImage string `json:"dockerImage"`
	Runtime     string `json:"runtime"`
	SavedAt     string `json:"savedAt"`
}

// ManagerFunctionInstance espelha o DTO JSON retornado por GET /api/function-instances/find-all no faas-manager.
type ManagerFunctionInstance struct {
	ID                 int64           `json:"id"`
	Active             *bool           `json:"active"`
	Function           ManagerFunction `json:"function"`
	Device             ManagerDevice   `json:"device"`
	Status             string          `json:"status"`
	DeployedAt         string          `json:"deployedAt"`
	AgentReachable     *bool           `json:"agentReachable"`
	Warm               *bool           `json:"warm"`
	ActiveRequests     *int            `json:"activeRequests"`
	RunningReplicas    *int            `json:"runningReplicas"`
	TotalReplicas      *int            `json:"totalReplicas"`
	MaxReplicas        *int            `json:"maxReplicas"`
	MaxConcurrency     *int            `json:"maxConcurrency"`
	IdleTimeoutSeconds *int            `json:"idleTimeoutSeconds"`
	LastUsedAt         string          `json:"lastUsedAt"`
}

// PrometheusSample representa uma amostra individual retornada por /api/v1/query no Prometheus.
type PrometheusSample struct {
	Metric map[string]string  `json:"metric"`
	Value  [2]json.RawMessage `json:"value"`
}

// PrometheusResponse representa o envelope JSON retornado por /api/v1/query no Prometheus.
type PrometheusResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string             `json:"resultType"`
		Result     []PrometheusSample `json:"result"`
	} `json:"data"`
}
