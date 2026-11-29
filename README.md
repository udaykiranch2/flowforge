# FlowForge

FlowForge executes versioned DAG workflows with Spring Boot, PostgreSQL and Kafka. The included order demo runs payment and inventory tasks independently and releases shipping when both succeed. Workers run registered Java handlers with bounded concurrency. The demo handlers use synthetic data.

## Demo

[![FlowForge order workflow preview showing parallel tasks and a payment retry](docs/media/flowforge-demo.gif)](docs/media/flowforge-demo.webm)

[Watch the 34-second demo (WebM)](docs/media/flowforge-demo.webm). The dashboard follows a synthetic order through parallel payment and inventory tasks. Payment fails once and retries automatically. Shipping starts after both tasks succeed, and the completed run can be loaded again by its Run ID.

## Run locally

Use Docker with the Compose plugin. Run these commands from the repository root.

**Linux (Bash)**

```bash
bash infrastructure/start-local.sh
```

**Windows (PowerShell)**

- Use Windows PowerShell 5.1 or PowerShell 7 from a writable FlowForge checkout.
- Install and start Docker Desktop with **Linux containers**. For the WSL 2 backend, enable hardware virtualization and make sure WSL meets Docker Desktop's version requirements. Docker Desktop includes the Compose plugin. [Docker Desktop setup for Windows](https://docs.docker.com/desktop/setup/install/windows-install/)
- Allow access to Docker Hub and Maven Central on the first run so Docker can pull images and build the API and worker.
- Keep TCP ports `8080` (API), `55432` (PostgreSQL) and `29092` (Kafka) available on localhost. With `-Observability`, also keep `9090` (Prometheus) and `3000` (Grafana) available.

Confirm that Compose is available and that the Docker engine reports `linux`, then start FlowForge.

```powershell
docker compose version
docker info --format '{{.OSType}}'
./infrastructure/start-local.ps1
```

If PowerShell reports that script execution is disabled, a trusted local checkout can run under `Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned` when your machine's Group Policy allows it. The setting applies to the current PowerShell session. [PowerShell execution policies](https://learn.microsoft.com/en-us/powershell/module/microsoft.powershell.core/about/about_execution_policies)

Docker provides Java 21, Maven, PostgreSQL and Kafka for this startup path.

The script generates local credentials in `.local/compose.env` and starts PostgreSQL, Kafka, the API and two workers. Open [the run dashboard](http://localhost:8080) and enter the key after `demo=` on the `FLOWFORGE_TENANT_KEYS` line. Choose **Start order demo** to submit a run and watch its tasks. The dashboard can also inspect or cancel a run by ID.

For the command-line demo on Linux, install `curl` and Python 3.

```bash
bash infrastructure/demo.sh
bash infrastructure/demo.sh --crash-worker
```

On Windows, run the same demos in PowerShell.

```powershell
./infrastructure/demo.ps1
./infrastructure/demo.ps1 -CrashWorker
```

The crash demo temporarily scales the local Compose stack to one worker, kills it after a durable claim, and restores two workers. Its output shows the recovered task's attempt and fencing token.

Use `--observability` in Bash or `-Observability` in PowerShell to also run [Prometheus](http://localhost:9090) and [Grafana](http://localhost:3000/d/flowforge-overview). Set `FLOWFORGE_TRACE_LOGGING=true` in the environment before startup to log OpenTelemetry spans for HTTP requests, outbox publication and worker attempts.

Use this command to stop the services while retaining data.

```powershell
docker compose --env-file .local/compose.env down
```

## Build and verify

To build on the host, install Maven and a JDK. Use Java 21 or the workspace's verified Liberica JDK 25. The Maven reactor targets Java 21.

```powershell
mvn clean verify
```

To run the PostgreSQL and Kafka integration suites from the host, start the dependencies and export the test settings.

**Linux (Bash)**

```bash
bash infrastructure/start-local.sh --dependencies-only
export FLOWFORGE_DB_PASSWORD="$(sed -n 's/^FLOWFORGE_DB_PASSWORD=//p' .local/compose.env | tr -d '\r')"
export FLOWFORGE_IT_JDBC_URL=jdbc:postgresql://localhost:55432/flowforge
export FLOWFORGE_IT_KAFKA=localhost:29092
mvn verify
```

**Windows (PowerShell)**

```powershell
./infrastructure/start-local.ps1 -DependenciesOnly
$env:FLOWFORGE_DB_PASSWORD = (Get-Content .local/compose.env | Where-Object { $_ -like 'FLOWFORGE_DB_PASSWORD=*' }).Split('=', 2)[1]
$env:FLOWFORGE_IT_JDBC_URL = 'jdbc:postgresql://localhost:55432/flowforge'
$env:FLOWFORGE_IT_KAFKA = 'localhost:29092'
mvn verify
```

GitHub Actions uses the same integration entry point. Tests cover DAG joins, concurrent claims, API restart, tenant isolation, repeated completion, retries, timeouts, duplicate dispatch and worker death. Run individual Java unit tests without containers. See the [API reference](docs/api.md), [design and failure behavior](docs/design.md) and [benchmark instructions](benchmarks/README.md).
