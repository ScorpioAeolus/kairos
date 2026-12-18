# Kairos Centralized Implementation Plan

> **For agentic workers:** Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Deliver a runnable MySQL-backed scheduling server and business executor starter without creating any user database.

**Architecture:** Common wire records, central core with JDBC repository and Netty wheel, HTTP client/executor, Spring starter and server. Database schema is delivered as SQL only; H2 in-memory tests exercise repository invariants without external database access.

**Tech Stack:** Java 17 (installed JDK), Spring Boot 3.3.13 (cached), Maven, Netty, JDBC, Jackson, JUnit 5.

**Spec:** docs/design/2026-10-22-centralized-design.md

## Global Constraints

- No Redis, embedded scheduling mode, automatic database creation, remote SQL execution, or full web console.
- User applies SQL manually. spring.sql.init.mode=never; no Flyway/Liquibase.
- Each namespace/application authenticated independently. Executor instance identity changes at process startup.
- Preserve historical docs; current directory is a new project without Git metadata, so reuse it without creating a worktree or making commits.

## Review Focus

- Same idempotency key with changed input must fail; relative-delay retransmission must preserve original deadline.
- Running lease expiry must become UNKNOWN and never silently re-execute external side effects.
- Dispatch race, cancellation, old tokens and completed-result retransmission must obey ownership.
- Busy executors, callback failures and file replay must not leak capacity or lose recovery paths.
- Query authorization, callback versions and payload limits must survive malformed HTTP input.

## Task 1: Contracts and repository state machine

Files: kairos-common/src/main/java/io/github/scorpioaeolus/kairos/common/*; kairos-core/src/main/java/io/github/scorpioaeolus/kairos/core/JdbcTaskRepository.java; kairos-core/src/test/java/io/github/scorpioaeolus/kairos/core/RepositoryTest.java; scripts/mysql/schema.sql.

Interfaces: TaskRequest, TaskView, Execution, TaskResult, ExecutorRegistration; TaskRepository.submit/find/list/cancel/load/claim/start/heartbeat/complete/recover.

- [x] Write tests: duplicate submissions preserve scheduledAt; conflicting input fails; exactly one concurrent claim; early claim denied; cancel race; stale token denied; repeated start/result idempotent; expired running UNKNOWN; expired dispatch requeued.
- [x] Run Maven tests, observe absent implementation failure; implement contracts, MySQL SQL and JDBC transitions; rerun tests.

## Task 2: Central engine

Files: core/TaskScheduler.java, core/ExecutorRegistry.java; core/SchedulerTest.java.

Interfaces: AutoCloseable scheduler.load/dispatch; DispatchTransport.send(registration,execution).

- [x] Test future tasks do not execute early, failed dispatch remains recoverable, no executor preserves waiting, 10000 scheduled notifications drain without loss.
- [x] Implement bounded wheel loading, due CAS, registry routing, isolated dispatch pool and periodic recovery; run suite.

## Task 3: Client and executor

Files: kairos-client/.../KairosClient.java, ExecutorRuntime.java, ResultOutbox.java; ExecutorRuntimeTest.java.

Interfaces: DelayTaskHandler.name/version/execute; CenterGateway.start/heartbeat/complete; ExecutorRuntime.accept.

- [x] Test duplicate delivery, start denial, busy capacity, thrown callback UNKNOWN, result replay after restart and retry result.
- [x] Implement HTTP gateway with timeouts, bounded workers, start permission, heartbeat, durable result outbox and retries; run suite.

## Task 4: Server and Spring integration

Files: kairos-server/...; kairos-spring-boot-starter/...; kairos-samples/...; server ApiTest and starter configuration tests.

- [x] Test missing/wrong token forbidden, cross-application access denied, namespace query isolation, malformed registration rejected.
- [x] Implement scoped auth, controllers, scheduled lifecycle, explicit config validation and client auto-configuration; run suite.

## Task 5: Packaging and acceptance

Files: README.md, docs/operations.md, scripts/mysql/schema.sql, Dockerfile, sample application.yml.

- [x] Package runnable jars; validate sample startup without database and HTTP protocol roundtrip with in-memory repository test fixture.
- [x] Review full implementation against spec, fix correctness issues with regression tests, report actual tests and unverified MySQL/performance limits.

## Execution record

Implemented inline under the user request to implement; no external database created. Final build/test evidence and remaining environment-dependent checks are recorded in docs/acceptance.md.
