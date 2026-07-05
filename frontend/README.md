# ArrowLog Web Console

A minimal **React + Vite + TypeScript** console for the ArrowLog columnar
telemetry store.

## Features
- Live store statistics (rows / entities / timelines / partitions, auto-refresh every 4s)
- Form to ingest scalar records (entity path, timeline, time point, component, value)
- Ad-hoc **SQL** query box backed by DataFusion, with a results table

## Develop

```bash
cd frontend
npm install
npm run dev     # http://localhost:5173  (proxies /graphql -> :8080)
```

Start the backend first: `cargo run -p arrowlog-node -- serve`.

## Build

```bash
npm run build   # type-checks and emits dist/
```

The client talks to the GraphQL API in [`src/api.ts`](src/api.ts) with no external
GraphQL dependency — plain `fetch`.
