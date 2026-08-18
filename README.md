# dagster-os

Code location Dagster (`workflow`) com os pipelines de dados. Python 3.12, gerenciado com [uv](https://docs.astral.sh/uv/).

## Pré-requisitos

- Python 3.12
- `git` no PATH (dependência `data-contracts` é instalada via git)
- `.env` na raiz com as variáveis necessárias

## Rodando com uv

```bash
uv sync --extra dev     # instala deps de produção + pytest/dagster-webserver
```

O `dagster.yaml` da raiz aponta o storage pro Postgres do Docker Compose (host `postgres`, só resolvível dentro da rede do compose). Rodando local, defina um `DAGSTER_HOME` próprio antes de subir o `dagster dev`, senão ele tenta usar esse `dagster.yaml` e falha tentando conectar em `postgres`:

```powershell
# PowerShell (vale só pra sessão atual do terminal)
mkdir .dagster_home -Force
$env:DAGSTER_HOME = "C:\Users\Jujubs\Desktop\Repositórios\dagster-os\.dagster_home"
uv run dagster dev -m workflow.definitions   # UI em http://localhost:3000
```

```bash
# bash
mkdir -p .dagster_home
export DAGSTER_HOME="$(pwd)/.dagster_home"
uv run dagster dev -m workflow.definitions
```

O diretório precisa existir de antemão — o Dagster não cria sozinho e falha com `DagsterInvariantViolationError` se `$DAGSTER_HOME` apontar pra um caminho inexistente.

Clients (S3/Redshift/Azure) são lazy — sem `.env` preenchido o `dagster dev` sobe normalmente, só falha ao rodar uma op que use o serviço faltante.

## Rodando com Docker

```bash
docker compose up --build -d
```

Sobe 4 serviços:

| Serviço | Papel |
|---|---|
| `postgres` | storage do Dagster (run/schedule/event-log) |
| `workflow` | code location, servido via gRPC (porta 4000 interna) |
| `webserver` | Dagster UI — `http://localhost:3001` |
| `daemon` | roda sensors/schedules em background |
