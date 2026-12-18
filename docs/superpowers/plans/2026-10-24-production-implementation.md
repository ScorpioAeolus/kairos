# Kairos Production Implementation Plan

> **For agentic workers:** Use superpowers:subagent-driven-development for independent domains; root integrates and verifies.

**Goal:** Implement the approved central reliability, lifecycle and administration design without creating an external database.
**Architecture:** Shared records; independent core, client and admin domains; root owns shared protocol, server wiring and static UI.
**Tech Stack:** Java17, Boot3.3.13, JDBC/MySQL, Netty, H2 tests, native browser ES modules.
**Spec:** docs/superpowers/specs/2026-10-24-production-design.md

## Global Constraints

No Redis, automatic DDL, external DB access, Git initialization, publishing or deployment. Preserve legacy constructors and existing protocol endpoints where compatible. Java17 Maven; test-first for meaningful behavior. Only edit assigned files across agents. SQL delivered for manual application.

## Review Focus

1. Result transmission must not lock task admission; corrupt files must isolate.
2. Delayed permit and result responses must not duplicate effects or lose evidence.
3. Schedule/idem/task transitions and multi-center capacity are atomic.
4. Admin role+group checks, CSRF, session revocation and machine/admin separation.
5. Cleanup must preserve active tasks, UNKNOWN and independent idempotency.

## Tasks

- [x] Contracts (root): common/TaskPolicy, GroupPolicy, AttemptView, CompletionReceipt and compatible record extensions. Run failing policy validation tests then implement.
- [x] Core (agent): repository/scheduler/registry + SQL core fragments. Tests for separate index/idem, deadlines/late evidence/recovery, BUSY and quotas, 5second loading and bounded archive cleanup. No admin/client edits.
- [x] Client (agent): gateway/runtime/outbox/starter. Tests for nonblocking accept, corrupt isolation, status reconciliation, recovery callback, physical capacity after timeout, result backoff. No common/core/admin edits.
- [x] Admin (agent): new kairos-admin module, schema fragment, auth/RBAC/groups/credentials/audit/CLI and tests. No core/client/server/root POM edits.
- [x] Integration (root): root/server POM, scoped machine auth backed by admin, new protocol controllers, admin task API, metrics/lifecycle/cleanup, SQL aggregation and migrations.
- [x] UI (root): admin-ui native static pages, all real APIs, keyboard/error/empty states; package resources into server. Apply impeccable skill and bounded browser QA.
- [x] Review and acceptance: independent task and final review, whole Maven verify and 10000 burst; document exact evidence and unverified live-MySQL checks. No commits in non-Git workspace.

## Completion Evidence

2026-10-24: `mvn -o clean verify` passed all89 tests and packaged center/sample JARs. H2 burst10000=16560ms; Chrome real API desktop/mobile passed; independent client/admin/core and scoped UI reviews completed with fixes. See docs/acceptance.md for scope and unverified live-MySQL deployment checks. No external database or deployment action.
