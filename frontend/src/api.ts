// Tiny GraphQL client (no external deps) for the ArrowLog API.

export async function gql<T>(query: string, variables?: Record<string, unknown>): Promise<T> {
  const res = await fetch("/graphql", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ query, variables }),
  });
  const json = await res.json();
  if (json.errors) {
    throw new Error(json.errors.map((e: { message: string }) => e.message).join("; "));
  }
  return json.data as T;
}

export interface StoreStats {
  rows: number;
  entities: number;
  timelines: number;
  partitions: number;
}

export interface ResultRow {
  entityPath: string;
  timeline: string;
  timePoint: number;
  component: string;
  valueKind: string;
  scalar: number | null;
  text: string | null;
  blobLen: number | null;
}

export const storeStats = () =>
  gql<{ storeStats: StoreStats }>(
    `{ storeStats { rows entities timelines partitions } }`,
  ).then((d) => d.storeStats);

export const ingestScalar = (
  entityPath: string,
  timeline: string,
  timePoint: number,
  component: string,
  scalar: number,
) =>
  gql<{ ingest: { appended: number; newEntities: number } }>(
    `mutation($r:[LogRecordInput!]!){ ingest(records:$r){ appended newEntities } }`,
    { r: [{ entityPath, timeline, timePoint, component, scalar }] },
  ).then((d) => d.ingest);

export const runSql = (statement: string) =>
  gql<{ sql: ResultRow[] }>(
    `query($s:String!){ sql(statement:$s){ entityPath timeline timePoint component valueKind scalar text blobLen } }`,
    { s: statement },
  ).then((d) => d.sql);

export const rangeQuery = (
  entityPath: string,
  timeline: string,
  start: number,
  end: number,
) =>
  gql<{ rangeQuery: ResultRow[] }>(
    `query($i:RangeQueryInput!){ rangeQuery(input:$i){ entityPath timeline timePoint component valueKind scalar text blobLen } }`,
    { i: { entityPath, timeline, start, end, limit: 100 } },
  ).then((d) => d.rangeQuery);
