# plurnkbot (`plurnk/plurnkbot`)

Open-source (MIT) self-hosted Telegram bot and embeddable Telegram-to-Plurnk ACP bridge (`@plurnk/plurnkbot`).

## Scope and Boundaries

- Consume only public open-source Plurnk contracts (`@plurnk/*` and standard ACP/MCP protocols). Never couple this repository to proprietary commercial platforms, host-specific topology, or multi-tenant SaaS control planes.
- Keep all non-secret configuration defaults in `.env.defaults`, read exclusively through `@plurnk/plurnk-meta` `Knob` with no reader-local fallbacks.
- Keep all SQL statements inside `migrations/` and `sql/` (enforced by `scripts/check-sql-boundary.ts` and `@possumtech/sqlrite`).
- Keep `SPEC.md`, `ARCHITECTURE.md`, and code `{§...}` witnesses aligned (enforced by `plurnk-spec-check`).
- Never commit, post, or log credentials, bot tokens, or bearer secrets.

## Verification

```bash
npm test
```

Runs `npm run build` (`sql:types` + `tsc -p tsconfig.build.json`), `npm run test:lint` (`plurnk-spec-check`, SQL boundary check, `deps:check`, `tsc --noEmit`, `eslint`), `npm run test:unit` with coverage, and `npm run test:e2e` (real `plurnk-service` contract E2E against a deterministic loopback OpenAI SSE server and loopback Fake Telegram Bot API). Run `npm run test:e2e:live` to verify real model inference end-to-end against a live local LLM (`PLURNKBOT_LIVE_LLM_BASE_URL`, default `http://127.0.0.1:11435`).
