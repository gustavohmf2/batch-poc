# batch-poc (Kotlin + Spring Boot + Spring Batch)

## Requisitos
- Java 21
- Gradle (wrapper via ./gradlew)

## Rodar
./gradlew bootRun

## Disparar Jobs
Import CSV:
curl -X POST http://localhost:8080/jobs/import

Enrichment (paralelo + retry/backoff):
curl -X POST http://localhost:8080/jobs/enrich

Listar execuções:
curl http://localhost:8080/jobs/executions/importCustomersJob
curl http://localhost:8080/jobs/executions/enrichCustomersJob

## Scheduler
O enrichment roda automaticamente a cada 60s (fixedDelay 60000).
