# 🛡️ SentinelAI — Event-Driven Incident & Root-Cause Triage Platform
 
[![Java 21](https://img.shields.io/badge/Java-21%2B-orange.svg)](https://openjdk.org/)
[![Spring Boot 3.4](https://img.shields.io/badge/Spring%20Boot-3.4%2B-brightgreen.svg)](https://spring.io/projects/spring-boot)
[![Spring AI](https://img.shields.io/badge/Spring%20AI-RAG%20%26%20Tools-blue.svg)](https://docs.spring.io/spring-ai/reference/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Event%20Driven-black.svg)](https://kafka.apache.org/)
[![AWS ECS](https://img.shields.io/badge/AWS-ECS%20%7C%20RDS%20%7C%20S3-232F3E.svg)](https://aws.amazon.com/)
 
> **An AI-powered distributed observability and incident triage platform that deduplicates noisy production alerts, retrieves matching runbooks via RAG, inspects recent deployments using LLM Tool Calling, and delivers automated Root-Cause Analysis (RCA).**
 
---
 
## 📋 Table of Contents
1. [Business Problem & Real-World Requirements](#-business-problem--real-world-requirements)
2. [Current Manual Workflow vs. SentinelAI](#-current-manual-workflow-vs-sentinelai)
3. [High-Level System Design (HLD)](#-high-level-system-design-hld)
4. [Microservices Breakdown](#-microservices-breakdown)
5. [Low-Level Design (LLD) & Clean Code Patterns](#-low-level-design-lld--clean-code-patterns)
6. [Data Strategy & Simulation (No Live Prod Needed)](#-data-strategy--simulation-no-live-prod-needed)
7. [Sample Input, Runbook & AI Output](#-sample-input-runbook--ai-output)
8. [Tech Stack](#-tech-stack)
9. [CI/CD & AWS Production Architecture](#-cicd--aws-production-architecture)
10. [Local Setup & Running Guide](#-local-setup--running-guide)
11. [Roadmap](#-roadmap)
 
---
 
## 🎯 Business Problem & Real-World Requirements
 
In modern microservice architectures, a single infrastructure failure (such as a database connection pool exhaustion or a bad release) triggers cascading errors across dependent services:
 
1. **Alert Fatigue:** Hundreds of duplicate error alerts flood Slack/PagerDuty within minutes, burying the real issue.
2. **Slow Mean Time to Resolution (MTTR):** At 2:00 AM, on-call engineers must manually copy stack traces from logs, search Confluence runbooks, check past Jira incidents, and verify recent Git deployments before taking action.
3. **Inconsistent Triage:** Junior engineers struggle to classify severity (`P1` vs `P3`) or identify upstream root causes under pressure.
 
### Core Functional & Non-Functional Requirements
 
* **High-Throughput Ingestion:** Accept bursty webhook alerts and error logs asynchronously without dropping events.
* **Alert Deduplication:** Group identical errors (`serviceName + exceptionType + errorSignature`) within a configurable sliding time window (e.g., 5 minutes).
* **AI Root-Cause Analysis (RAG + Agentic Tools):** Match incoming stack traces against historical runbooks (`pgvector`) and query recent deployment history via LLM tool calling to pinpoint likely causes.
* **Reliable Incident State Machine:** Manage strict incident lifecycles (`OPEN` → `TRIAGED` → `ACKNOWLEDGED` → `RESOLVED`) with guaranteed webhook delivery via the **Transactional Outbox Pattern**.
* **Resilience & Observability:** Fault-tolerant external LLM calls (Circuit Breakers & Fallbacks), distributed tracing, and Prometheus metrics.
 
---
 
## 🔄 Current Manual Workflow vs. SentinelAI
 
| Stage | Traditional Manual Workflow | SentinelAI Automated Solution |
| :--- | :--- | :--- |
| **1. Alert Ingestion** | Every retry sends a separate Slack alert (100+ messages in 5 mins). | **Ingestion Service** hashes the error signature in **Redis** (`SETNX` + TTL) to group duplicates into **1 unified incident**. |
| **2. Context Gathering** | Engineer manually searches Confluence docs & old tickets for similar stack traces. | **AI Triage Service** embeds the stack trace and queries **pgvector** (RAG) for top matching runbooks & past resolutions. |
| **3. Change Correlation** | Engineer manually checks CI/CD or Git logs to see if a recent deployment broke prod. | **Spring AI Tool Calling** automatically invokes `getRecentDeployments(serviceName)` to check deployments in the last 2 hours. |
| **4. Notification & Ticket** | Engineer manually creates a ticket, assigns priority, and pings the team. | **Workflow Service** persists the incident, assigns `P1–P3` severity, and dispatches **one actionable Slack/Discord RCA card**. |
 
---
 
## 🏗️ High-Level System Design (HLD)
 
```text
                       ┌──────────────────────┐
                       │  Chaos / Log Traffic │
                       │      Simulator       │
                       └──────────┬───────────┘
                                  │ POST /api/v1/alerts (JWT)
                                  ▼
                       ┌──────────────────────┐
                       │   gateway-service    │◄──► Redis (Rate Limiter)
                       │ (Spring Cloud GW)    │
                       └──────────┬───────────┘
                                  │
                                  ▼
┌───────────────────┐  ┌──────────────────────┐     ┌──────────────────┐
│      AWS S3       │◄─┤  ingestion-service   │────►│      Redis       │
│ (Raw Log Archive) │  │                      │     │ (Deduplication)  │
└───────────────────┘  └──────────┬───────────┘     └──────────────────┘
                                  │ Publishes: IncidentDetectedEvent
                                  ▼
                       ┌──────────────────────┐
                       │     Apache Kafka     │
                       └──────────┬───────────┘
                                  │ Consumes (Java 21 Virtual Threads)
                                  ▼
┌───────────────────┐  ┌──────────────────────┐     ┌──────────────────┐
│  Deployment API   │◄─┤  triage-ai-service   │────►│    pgvector      │
│  (@Tool Calling)  │  │     (Spring AI)      │     │ (Runbook RAG DB) │
└───────────────────┘  └──────────┬───────────┘     └──────────────────┘
                                  │ Publishes: IncidentTriagedEvent
                                  ▼
                       ┌──────────────────────┐     ┌──────────────────┐
                       │   workflow-service   │────►│   PostgreSQL     │
                       │  (Outbox Publisher)  │     │ (State + Outbox) │
                       └──────────┬───────────┘     └──────────────────┘
                                  │
                                  ▼
                       ┌──────────────────────┐
                       │ Slack / Discord /    │
                       │   Webhook Alerts     │
                       └──────────────────────┘
```
 
---
 
## 🧩 Microservices Breakdown
 
### 1. `gateway-service` (Spring Cloud Gateway)
 
* Single entry point enforcing stateless **JWT / API-Key authentication**.
* Distributed token-bucket **Rate Limiting** backed by Redis (`429 Too Many Requests` on traffic spikes).
 
### 2. `ingestion-service` (Spring Boot + Redis + S3 + Kafka)
 
* Validates incoming alert payloads and computes a deterministic SHA-256 fingerprint (`service + exceptionClass + topStackFrame`).
* Uses Redis atomic operations to deduplicate recurring alerts within a 5-minute window, incrementing `occurrenceCount` instead of spawning duplicate tickets.
* Archives raw JSON logs to **AWS S3** (or LocalStack locally) for compliance/auditing and publishes `IncidentDetectedEvent` to **Kafka**.
 
### 3. `triage-ai-service` (Spring Boot + Java 21 Virtual Threads + Spring AI + pgvector)
 
* Consumes Kafka events concurrently using **Java 21 Virtual Threads** (`spring.threads.virtual.enabled=true`).
* **RAG Pipeline:** Queries `pgvector` using cosine similarity to fetch top-3 matching Markdown runbooks.
* **Agentic Tool Calling:** Exposes Java `@Tool` functions (`getRecentDeployments`, `getServiceHealth`) allowing the LLM to verify whether a recent deployment correlates with the error spike.
* **Resilience:** Wrapped in **Resilience4j** Circuit Breaker + Retry with a deterministic rule-based fallback if the LLM provider times out.
 
### 4. `workflow-service` (Spring Boot + PostgreSQL + Transactional Outbox)
 
* Persists triaged incidents, severity (`P1`–`P3`), and AI-generated RCA reports.
* Implements the **Transactional Outbox Pattern** (polling/CDC outbox table) so incident creation and Slack/Discord webhook dispatch are atomically consistent.
 
---
 
## 🧱 Low-Level Design (LLD) & Clean Code Patterns
 
Each microservice follows **Hexagonal Architecture (Ports & Adapters)**, verified automatically via **ArchUnit** tests:
 
```text
com.sentinelai.triage
├── domain/                  # Pure Java domain models, Sealed State Machine, Domain Events
│   ├── model/               # Incident, RootCauseAnalysis, Severity (Java Records)
│   ├── state/               # Sealed Interface: OpenState, TriagedState, ResolvedState
│   └── port/                # Input/Output Ports (RunbookSearchPort, LlmTriagePort)
├── application/             # Use-case orchestrators (TriageIncidentUseCase)
└── infrastructure/          # Framework adapters (KafkaConsumer, PgVectorAdapter, SpringAiAdapter)
```
 
* **Compile-Time State Machine (Java 21 Sealed Interfaces):** Models incident lifecycle transitions (`sealed interface IncidentState permits Open, Triaged, Acknowledged, Resolved`) with exhaustive `switch` pattern matching to prevent invalid state transitions.
* **Strategy Pattern:** Pluggable `LogParserStrategy` implementations for JVM stack traces, JSON structured logs, and AWS CloudWatch alarms.
* **Idempotency & Concurrency:** Kafka consumers track `eventId` in PostgreSQL to guarantee idempotent processing; JPA entities use `@Version` optimistic locking.
 
---
 
## 📊 Data Strategy & Simulation (No Live Prod Needed)
 
SentinelAI is self-contained and ships with three seeded data sources so you can demonstrate full end-to-end flows locally or on AWS:
 
1. **Knowledge Base Runbooks (`src/main/resources/runbooks/*.md`):**
   * 8–10 realistic Markdown runbooks (`hikari-pool-exhausted.md`, `kafka-consumer-lag.md`, `redis-connection-timeout.md`, `jwt-signature-mismatch.md`, etc.) automatically chunked and embedded into `pgvector` on startup.
 
2. **Mock Deployment Registry:**
   * Pre-seeded deployment history table (e.g., `payment-service v2.4.1 deployed 14 mins ago by rahul.sharma`) queried dynamically by the AI agent during triage.
 
3. **Chaos & Traffic Simulator (`simulator-cli`):**
   * A lightweight scheduled generator that fires realistic error bursts (e.g., 25 duplicate `HikariPool-1 - Connection is not available` exceptions in 10 seconds) to showcase Redis deduplication, Kafka backpressure handling, and live RCA generation.
 
---
 
## 🧪 Sample Input, Runbook & AI Output
 
### 1. Incoming Alert Payload (`POST /api/v1/alerts`)
 
```json
{
  "alertId": "alt-98234-xyz",
  "serviceName": "payment-service",
  "environment": "production",
  "timestamp": "2026-12-11T09:15:30Z",
  "exceptionType": "java.sql.SQLTransientConnectionException",
  "message": "HikariPool-1 - Connection is not available, request timed out after 30000ms.",
  "stackTrace": "at com.zaxxer.hikari.pool.HikariPool.createTimeoutException(HikariPool.java:696)\n\tat com.reinventing.payment.repository.TransactionRepo.save(TransactionRepo.java:48)"
}
```
 
### 2. Sample Runbook (`runbooks/hikari-pool-exhausted.md`)
 
```markdown
# Runbook: HikariCP Connection Pool Exhaustion
## Symptoms
- `SQLTransientConnectionException: HikariPool-1 - Connection is not available`
- Spike in API latency (> 30s) followed by HTTP 504 errors.
## Common Root Causes
1. Unclosed database transactions or missing `@Transactional(readOnly = true)` on heavy queries.
2. Recent deployment introducing N+1 queries or long-running locks.
## Resolution Steps
1. Check active DB connections: `SELECT count(*) FROM pg_stat_activity;`
2. Roll back recent deployment if latency spiked immediately post-release.
3. Temporarily increase `maximum-pool-size` if DB CPU < 60%.
```
 
### 3. Generated AI Triage Output (Sent to Slack/Discord)
 
```json
{
  "incidentId": "INC-2026-0042",
  "serviceName": "payment-service",
  "deduplicatedCount": 24,
  "severity": "P1",
  "rootCauseSummary": "HikariCP connection pool exhausted on payment-service. Correlates with deployment v2.4.1 released 14 minutes ago (commit: 'Add batch settlement query').",
  "matchedRunbook": "hikari-pool-exhausted.md (Similarity: 0.91)",
  "recommendedActions": [
    "Inspect slow queries introduced in payment-service v2.4.1.",
    "Run 'SELECT count(*) FROM pg_stat_activity' on prod-payment-rds.",
    "Consider rolling back payment-service to v2.4.0 if error rate persists."
  ]
}
```
 
---
 
## 🛠️ Tech Stack
 
| Category | Technologies |
| --- | --- |
| **Language & Core** | Java 21 (Virtual Threads, Records, Sealed Interfaces, Pattern Matching), Spring Boot 3.4+ |
| **Microservices & Resilience** | Spring Cloud Gateway, Apache Kafka, Resilience4j (Circuit Breaker, Retry) |
| **AI & Vector Search** | Spring AI, PostgreSQL + `pgvector` (RAG), LLM Tool/Function Calling (OpenAI / Gemini / Ollama) |
| **Databases & Caching** | PostgreSQL 16, Redis 7 (Deduplication & Rate Limiting) |
| **Testing & Code Quality** | JUnit 5, Mockito, **Testcontainers** (Kafka, Postgres, Redis), **ArchUnit**, Checkstyle |
| **DevOps & Cloud (AWS)** | Docker, GitHub Actions CI/CD, AWS ECS Fargate, Amazon ECR, RDS, ElastiCache, S3, Secrets Manager |
| **Observability** | Micrometer, OpenTelemetry, Prometheus, Grafana |
 
---
 
## ☁️ CI/CD & AWS Production Architecture
 
### Continuous Integration (GitHub Actions)
 
1. Compiles Java 21 code and enforces **ArchUnit** hexagonal architecture rules.
2. Spins up ephemeral **Testcontainers** (PostgreSQL + `pgvector`, Kafka, Redis) to run full integration tests.
3. Builds multi-stage Distroless/Alpine Docker images and pushes tagged images to **Amazon ECR**.
 
### AWS Deployment Topology
 
* **Compute:** AWS **ECS Fargate** running stateless containers behind an Application Load Balancer (ALB).
* **Data Layer:** **Amazon RDS for PostgreSQL** (with `pgvector` extension enabled), **Amazon ElastiCache (Redis)**, and **Amazon S3** for raw log storage.
* **Security:** Least-privilege **IAM Task Roles** and **AWS Secrets Manager** for database and LLM API credentials.
 
---
 
## 🚀 Local Setup & Running Guide
 
### Prerequisites
 
* Java 21+ & Maven 3.9+
* Docker & Docker Compose
* OpenAI / Gemini API Key (or local [Ollama](https://ollama.com/) instance)
 
### 1. Clone & Start Infrastructure
 
```bash
git clone https://github.com/kanchansketch/sentinel-ai.git
cd sentinel-ai
 
# Start Kafka, PostgreSQL (with pgvector), Redis, and LocalStack (S3)
docker-compose -f docker/docker-compose.infra.yml up -d
```
 
### 2. Configure Environment Variables
 
```bash
export SPRING_AI_API_KEY=<your-llm-api-key>
export SLACK_WEBHOOK_URL=<optional-discord-or-slack-webhook>
```
 
### 3. Run Microservices & Chaos Simulator
 
```bash
./mvnw clean verify
docker-compose -f docker/docker-compose.services.yml up --build
 
# Trigger a simulated burst of 20 duplicate HikariPool errors
curl -X POST "http://localhost:8080/api/v1/simulator/burst?scenario=db-pool-exhaustion&count=20"
```
 
---
 
## 🗺️ Roadmap
 
- [ ] **Milestone 1:** `docker-compose` (Postgres + `pgvector`, Kafka, Redis) + `ingestion-service` with Redis deduplication.
- [ ] **Milestone 2:** `triage-ai-service` with Spring AI + `pgvector` RAG + `@Tool` deployment lookup.
- [ ] **Milestone 3:** `workflow-service` with Sealed Interface state machine + Outbox webhook + Testcontainers/ArchUnit tests.
- [ ] **Milestone 4:** GitHub Actions CI/CD + AWS ECS Fargate deployment.
 
---
 
## 📄 License
 
This project is licensed under the MIT License.
 
