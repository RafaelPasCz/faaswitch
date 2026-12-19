# FaaSwitch

Roteador serverless adaptativo escrito em **Go** (100% biblioteca padrão, sem dependências externas) para ambientes **Edge/Fog/Cloud**.

O `FaaSwitch` é a camada intermediária de decisão do ecossistema **FaaSwitch v2.0**: ele sincroniza a topologia de nós e políticas de roteamento com o **`faas-manager`**, monitora métricas de recursos via **Prometheus** e, nas próximas etapas, direcionará invocações de funções de forma adaptativa para os nós **`faas-agent`**.

> [!WARNING]
> **Projeto em desenvolvimento ativo.** Atualmente, estão implementados o núcleo de dados (`models.go`), a sincronização de dispositivos com o `faas-manager` (`manager.go`) e a coleta agrupada de CPU/RAM via Prometheus (`Prometheus.go`). O sync de funções, o motor de decisão e o servidor HTTP (`POST /invoke/{functionName}` e `GET /route/{functionName}`) estão nas próximas etapas do roadmap.

---

## Pré-requisito: Branch `faaswitch` do `faas-manager`

> [!IMPORTANT]
> Para usar esta versão do `FaaSwitch`, utilize **obrigatoriamente a branch `faaswitch`** do repositório **[faas-manager](https://github.com/RafaelPasCz/faas-manager)** (não a `main`).
>
> Essa branch adiciona os campos de topologia e política de roteamento exigidos no cadastro/edição de dispositivos (`Device`) — tanto no backend (API REST e validação) quanto no frontend (dashboard):
> - `layer` (`edge`, `fog` ou `cloud`, padrão `edge`)
> - `priority` (padrão `1.0`)
> - `maxCpu` (padrão `80.0`)
> - `maxRam` (padrão `80.0`)
> - `maxConcurrency` (padrão `4`)
> - `minInterval` (string legível no formato Go, ex.: `0s`, `500ms`, `2s`, `1m30s`, padrão `0s`)

Como obter a branch correta do `faas-manager`:

```bash
# Se ainda não clonou o repositório:
git clone -b faaswitch https://github.com/RafaelPasCz/faas-manager.git

# Se já possui o repositório clonado:
cd faas-manager
git fetch origin
git checkout faaswitch
```

*(As colunas foram adicionadas como anuláveis no PostgreSQL, mantendo compatibilidade com `hibernate.ddl-auto=update` em bancos existentes.)*

---

## Ecossistema FaaSwitch

- **[`faas-manager`](https://github.com/RafaelPasCz/faas-manager)** *(use a branch `faaswitch`)* — Control Plane (dispositivos, políticas de roteamento, catálogo e instâncias de funções).
- **`faaSwitch`** *(este repositório)* — Camada intermediária de monitoramento e roteamento adaptativo.
- **[`faas-agent`](https://github.com/RafaelPasCz/faas-agent)** — Data Plane standalone nos nós de borda (gerencia containers Docker, *Auto-Scaling*, *Cold Start* e logs).
- **[`faas-agent-cli`](https://github.com/RafaelPasCz/faas-agent-cli)** — CLI independente para criação de funções a partir de templates e operação de instâncias `faas-agent`.

---

## O que já está implementado

- **Models concorrentes e leves ([`models.go`](models.go)):**
  - `FaaSwitch` com mapa de dispositivos indexado pelo `ID` do `faas-manager` (`map[int64]*Device`) e `sync.RWMutex`.
  - Tipo `Duration` customizado para serializar/desserializar intervalos como strings legíveis em JSON (`"500ms"`, `"15s"`, `"1m30s"`), rejeitando números nus e valores negativos.
  - `DeviceSnapshot` / `Device.Snapshot()` para cópias isoladas e livres de mutex (seguras para JSON e leitura concorrente).
  - Enums tipados `HealthStatus` (`UNKNOWN`, `HEALTHY`, `UNHEALTHY`) e `NodeLayer` (`edge`, `fog`, `cloud`).
  - DTO `ManagerDevice` espelhando `GET /api/devices` da branch `faaswitch` do `faas-manager`.
- **Sincronização com o `faas-manager` ([`manager.go`](manager.go)):**
  - Consulta periódica em `GET /api/devices` (`syncLoop`, intervalo padrão `30s`, *fixed delay*).
  - Reconciliação incremental por `ID`: preserva `CPUUse`, `RAMUse`, `Health` e `MetricsUpdatedAt` ao renomear dispositivos ou ajustar políticas; reseta `Health` para `UNKNOWN` se a topologia de monitoramento mudar (ou `HEALTHY` para nós `cloud`); remove dispositivos desativados/excluídos.
  - Resiliência a falhas: erros HTTP no `faas-manager` apenas geram log e preservam a última topologia conhecida em memória.
- **Coleta agrupada via Prometheus ([`Prometheus.go`](Prometheus.go)):**
  - Agrupa dispositivos monitoráveis por URL normalizada do Prometheus (`buildPrometheusMap`), executando **apenas 2 queries por servidor Prometheus** (`CPU` e `RAM`, sem filtro de `instance`), ignorando nós `cloud` e hosts Prometheus dedicados sem `node_exporter`/`IP`.
  - Prioriza `PrometheusHostID` sobre a própria `PrometheusURL` — permitindo que um nó que roda Prometheus tenha seu próprio `node_exporter` monitorado por outro servidor Prometheus.
  - Parser vetorial genérico (`parsePrometheusVector`) agnóstico à métrica e ao número de instâncias, descartando amostras inválidas, `NaN` e `±Inf`.
  - Casamento inteligente de `instance` (`instanceCandidatesForPrometheus`): prioriza `NodeExporterURL`, faz fallback para `IP:9100`, espelha loopback (`127.0.0.1` <-> `localhost`) para nós locais e aplica fallback de loopback **apenas** em nós auto-monitorados (nunca contaminando nós remotos).
  - Atualização thread-safe sob `dev.mu.Lock()`, marcando o grupo como `UNHEALTHY` em erro do Prometheus ou individualmente quando faltam métricas do nó (com log detalhando `candidatos`, `instanciasCPU` e `instanciasRAM`).
- **Bootstrap e encerramento gracioso ([`main.go`](main.go)):**
  - Configurável via `FAAS_MANAGER_URL` (padrão `http://localhost:8080`).
  - Executa sync inicial no boot, inicia `syncLoop` em goroutine e roda `monitorLoop` com shutdown limpo via `SIGINT`/`SIGTERM`.

---

## Estrutura dos Arquivos

```text
faaSwitch/
├── go.mod              # Módulo Go (go 1.27.4, sem dependências externas)
├── main.go             # Inicialização, FAAS_MANAGER_URL, signal.NotifyContext e loops
├── models.go           # Constantes, Duration, enums, FaaSwitch, Device, DeviceSnapshot e DTOs
├── models_test.go      # Testes de Duration e isolamento de DeviceSnapshot
├── manager.go          # Sync e reconciliação de dispositivos com GET /api/devices do faas-manager
├── manager_test.go     # Testes de sync, defaults, rename, preservação de métricas e resiliência
├── Prometheus.go       # Agrupamento por Prometheus, parser genérico e coleta de CPU/RAM
├── prometheus_test.go  # Testes de agrupamento, Caso 1, parser, candidatos e loopback fallback
└── README.md           # Documentação do projeto
```

---

## Como Executar

### Pré-requisitos
- **Go `1.27+`**
- **`faas-manager`** rodando na **branch `faaswitch`** (padrão em `http://localhost:8080`)
- **Prometheus** + **`node_exporter`** acessíveis para os nós `edge`/`fog` cadastrados

### Executar localmente

```bash
cd faaSwitch

# Usando o faas-manager padrão (http://localhost:8080)
go run .

# Ou apontando para outra URL do faas-manager
FAAS_MANAGER_URL=http://192.168.100.10:8080 go run .
```

### Executar verificação e testes

```bash
cd faaSwitch
go vet ./...
go test -race -v ./...
```

---

## Roadmap

- [x] Models base, `Duration` em string legível e `DeviceSnapshot` thread-safe
- [x] Sync e reconciliação periódica de dispositivos com o `faas-manager` (branch `faaswitch`)
- [x] Coleta agrupada de CPU/RAM via Prometheus com parser genérico e isolamento de falhas
- [ ] Sync de funções implantadas (`GET /api/function-instances/find-all` no `faas-manager`)
- [ ] Coleta de estado em tempo real nos agentes (`GET /functions` no `faas-agent`) e latência de rede
- [ ] Motor de decisão adaptativo (`edge`/`fog` por prioridade/recursos/intervalo com fallback para `cloud`)
- [ ] Endpoints híbridos: `POST /invoke/{functionName}` (proxy reverso com controle real de concorrência) e `GET /route/{functionName}` (descoberta/debug)
