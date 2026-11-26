# Document 7 (Optional Phase 2): Commercial SaaS Frontend in Next.js 16 & TypeScript

> **Repository:** `geosurge-demand-ad-engine` (**GeoSurge**)
> **Status:** Optional Post-MVP Upgrade — **DO NOT START until Stage 4 (`Step 4.4`) is complete and verified.**
> **Target Folder:** `dashboard_nextjs/` (Zero changes required in `engine/`, `lakehouse/`, or `forecasting/`).

---

## 7.1 Why This Upgrade Requires Zero Backend Changes

Because `engine/` exposes a strict, typed OpenAPI 3.1 contract (`http://localhost:8000/openapi.json`) and CORS middleware configured via `ALLOWED_ORIGINS`—including UI-safe `POST /api/v1/rules/evaluate`, `GET/POST /api/v1/approvals*`, and `GET /api/v1/webhooks/sandbox-campaigns` routes so clients never hold `X-Internal-Token`—`dashboard_nextjs/` drops straight in alongside or in place of Streamlit `dashboard/` with **end-to-end compile-time type safety**.

> **Security Rule (BFF Proxy for Mutating Writes):** Because all mutating `/api/v1/*` routes (`POST/PATCH/DELETE /api/v1/rules*`, `POST /api/v1/approvals/{id}/decision`, `POST /api/v1/webhooks/replay`) require `X-API-Key`, browser-side `openapi-fetch` MUST NEVER embed `API_WRITE_KEY` in `NEXT_PUBLIC_*` variables. Read-only `GET` queries may call FastAPI directly (or through the BFF), while **all mutating requests MUST flow through Next.js 16 Server Actions or Route Handlers (`src/app/api/geosurge/[...path]/route.ts`)** that attach server-only `process.env.API_WRITE_KEY` after validating the user's session.

---

## 7.2 Recommended Tech Stack

* **Framework:** Next.js 16 (App Router + Turbopack) + React 19 + TypeScript 5.x
* **Styling:** Tailwind CSS v4 + `shadcn/ui` (dark operations command-center theme)
* **API Client & Types:** `openapi-typescript` + `openapi-fetch` (auto-generates `src/lib/api-types.d.ts` directly from FastAPI's `/openapi.json`)
* **State & Polling:** TanStack Query v5 (`refetchInterval: 15_000` for live spikes and health probes)
* **Geospatial Map:** MapLibre GL JS (`react-map-gl/maplibre`) + Deck.gl `ScatterplotLayer` / `HexagonLayer` with free OpenFreeMap / CARTO Dark Matter basemaps (zero Mapbox token billing)
* **Charts:** Apache ECharts (`echarts-for-react`) or Recharts for SHAP waterfalls and Treatment vs. Control iROAS curves

---

## 7.3 Directory Layout (`dashboard_nextjs/`)

```text
dashboard_nextjs/
├── package.json
├── next.config.ts
├── tsconfig.json
├── Dockerfile
└── src/
    ├── app/
    │   ├── layout.tsx              # Persistent sidebar + live System Health status bar
    │   ├── api/geosurge/[...path]/route.ts # Server-side BFF proxy injecting server-only X-API-Key on writes
    │   ├── page.tsx                # View 1: Live Indian Metro Geo-Heatmap + SHAP & Supply Capacity drawer
    │   ├── rules/page.tsx          # View 2: Hysteresis Rule Builder, SKU Themes & Pending Approvals Queue
    │   ├── webhooks/page.tsx       # View 3: HMAC Audit Log + Ad Sandbox Campaign Monitor
    │   └── analytics/page.tsx      # View 4: Geo-Holdout iROAS & Welch's t-test Scorecard
    ├── lib/
    │   ├── api-types.d.ts          # Auto-generated via `npx openapi-typescript`
    │   └── api-client.ts           # Typed openapi-fetch client (reads -> FastAPI; writes -> /api/geosurge BFF)
    └── components/
        ├── MetroHeatmap.tsx        # MapLibre + Deck.gl 30-pin interactive map
        ├── ShapDriverChart.tsx     # Horizontal positive/negative SHAP attribution bars
        ├── HysteresisBandSvg.tsx   # Interactive deadband threshold visual
        └── HealthStatusPill.tsx    # Polls /api/v1/system/health every 15s
```

---

## 7.4 Type-Generation & Integration Workflow

1. **Generate Strict TypeScript Contracts from FastAPI:**
   ```bash
   cd dashboard_nextjs
   npx openapi-typescript http://localhost:8000/openapi.json -o src/lib/api-types.d.ts
   ```
2. **Add Optional Docker Profile (`ui-nextjs`):**
   Add service `dashboard-nextjs` on host port `3000` (`mem_limit: 512m`) under profile `ui-nextjs` in `docker-compose.yml` with `NEXT_PUBLIC_API_BASE_URL=http://localhost:8000`, server-only `ENGINE_INTERNAL_URL=http://engine:8000`, and server-only `API_WRITE_KEY=${API_WRITE_KEY}` (never prefixed with `NEXT_PUBLIC_`).
3. **Zero-Cost Cloud Hosting (Vercel):**
   Connect `dashboard_nextjs/` as Root Directory on Vercel Hobby tier, set `NEXT_PUBLIC_API_BASE_URL` and server-only `API_WRITE_KEY` in Vercel Environment Variables pointing to your Cloud Path A (Caddy HTTPS) or Path B (Render FastAPI) URL, and add the Vercel domain to `ALLOWED_ORIGINS` in `engine/.env`.
