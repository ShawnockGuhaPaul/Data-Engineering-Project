import { spawn } from 'child_process';

/**
 * What BigQuery itself reports about the pipeline: the jobs it ran (loads and queries), read from its
 * INFORMATION_SCHEMA.JOBS_BY_PROJECT view with the `bq` tool. Each job is assigned to a pipeline step by what it wrote:
 * a load job -> Bronze, a table in the bronze / silver / gold dataset -> that layer, a gold.q* view -> Analytics & Insights.
 * Settings (environment or .env): BQ_BIN (default "bq", the Ubuntu snap path is tried too), BQ_PROJECT, BQ_LOCATION (US).
 */

const BQ_BIN = () => process.env.BQ_BIN || 'bq';
const LOCATION = () => (process.env.BQ_LOCATION || 'US').toLowerCase();
const PROJECT_FLAG = () => (process.env.BQ_PROJECT ? [`--project_id=${process.env.BQ_PROJECT}`] : []);

export const BIGQUERY_STEPS = [
  { id: 'bronze_ingest', label: 'Bronze' },
  { id: 'silver', label: 'Silver' },
  { id: 'gold', label: 'Gold' },
  { id: 'analytics_insights', label: 'Analytics & Insights' },
];

export interface BigQueryJob {
  jobId: string;
  step: string | null;
  kind: string; // LOAD | QUERY
  statement: string | null;
  destination: string | null;
  state: 'running' | 'success' | 'failed';
  error: string | null;
  createdAt: string;
  durationSeconds: number | null;
  gigabytesProcessed: number | null;
}

export interface BigQueryStatus {
  since: string;
  steps: Array<{ id: string; label: string; state: string; jobs: number; durationSeconds: number | null; gigabytes: number | null }>;
  jobs: BigQueryJob[];
}

function runBq(sql: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const bins = [BQ_BIN(), '/snap/bin/bq'];
    const attempt = (i: number) => {
      const child = spawn(bins[i], ['query', '--nouse_legacy_sql', '--quiet', '--format=json', ...PROJECT_FLAG()], {
        stdio: ['pipe', 'pipe', 'pipe'],
        env: { ...process.env, PATH: `${process.env.PATH ?? ''}:/snap/bin` }, // bq needs gcloud, which the Ubuntu snap puts in /snap/bin
      });
      let out = '';
      let err = '';
      const timer = setTimeout(() => child.kill(), 60000);
      child.stdout.on('data', (d) => (out += d));
      child.stderr.on('data', (d) => (err += d));
      child.on('error', (e: NodeJS.ErrnoException) => {
        clearTimeout(timer);
        if (e.code === 'ENOENT' && i + 1 < bins.length) attempt(i + 1);
        else reject(new Error(`The bq tool was not found. Set BQ_BIN=/path/to/bq in .env (try: which bq in Ubuntu).`));
      });
      child.on('close', (code) => {
        clearTimeout(timer);
        if (code === 0) return resolve(out);
        const detail = (out + err)
          .split('\n')
          .filter((l) => l.trim() && !/warn/i.test(l))
          .join(' ')
          .slice(-400);
        reject(
          new Error(
            /reauth|login|credential|authenticat/i.test(detail)
              ? 'BigQuery login is not valid. In the Ubuntu terminal run: gcloud auth login'
              : `bq failed: ${detail}`,
          ),
        );
      });
      child.stdin.end(sql);
    };
    attempt(0);
  });
}

function stepOf(j: any): string | null {
  const ds = j.ds as string | null;
  const tbl = (j.tbl as string | null) ?? '';
  if (j.job_type === 'LOAD') return 'bronze_ingest';
  if (ds === 'bronze') return 'bronze_ingest';
  if (ds === 'silver') return 'silver';
  if (ds === 'gold') return /^q\d/i.test(tbl) ? 'analytics_insights' : 'gold';
  if (j.statement_type === 'CREATE_VIEW' && /gold\.q\d/i.test(j.q ?? '')) return 'analytics_insights';
  return null;
}

let cache: { key: string; at: number; value: BigQueryStatus } | null = null;

/** Jobs BigQuery ran since `sinceIso` (default: the last 6 hours), summarised per pipeline step. */
export async function getBigQueryStatus(sinceIso?: string | null): Promise<BigQueryStatus> {
  const since = sinceIso && !Number.isNaN(Date.parse(sinceIso)) ? new Date(sinceIso) : new Date(Date.now() - 6 * 3600 * 1000);
  const key = since.toISOString();
  if (cache && cache.key === key && Date.now() - cache.at < 8000) return cache.value;

  const sql = `
    SELECT job_id, job_type, statement_type, creation_time, start_time, end_time,
           total_bytes_processed, error_result.message AS error,
           destination_table.dataset_id AS ds, destination_table.table_id AS tbl, SUBSTR(query, 1, 300) AS q
    FROM \`region-${LOCATION()}\`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
    WHERE creation_time >= TIMESTAMP('${key}')
      AND (statement_type IS NULL OR statement_type != 'SCRIPT')
      AND (query IS NULL OR NOT CONTAINS_SUBSTR(query, 'INFORMATION_SCHEMA'))
    ORDER BY creation_time DESC
    LIMIT 200`;
  const raw = await runBq(sql);
  const start = raw.indexOf('[');
  const rows: any[] = start >= 0 ? JSON.parse(raw.slice(start)) : [];

  const jobs: BigQueryJob[] = rows.map((r) => {
    const created = Date.parse(r.creation_time.includes('T') ? r.creation_time : `${r.creation_time.replace(' ', 'T')}Z`);
    const ended = r.end_time ? Date.parse(r.end_time.includes('T') ? r.end_time : `${r.end_time.replace(' ', 'T')}Z`) : null;
    const j = {
      jobId: r.job_id,
      step: stepOf(r),
      kind: r.job_type,
      statement: r.statement_type ?? null,
      destination: r.ds && r.tbl && !String(r.ds).startsWith('_') ? `${r.ds}.${r.tbl}` : null,
      state: (r.error ? 'failed' : r.end_time ? 'success' : 'running') as BigQueryJob['state'],
      error: r.error ?? null,
      createdAt: new Date(created).toISOString(),
      durationSeconds: Math.round(((ended ?? Date.now()) - created) / 1000),
      gigabytesProcessed: r.total_bytes_processed != null ? Number(r.total_bytes_processed) / 1e9 : null,
    };
    return j;
  });

  const steps = BIGQUERY_STEPS.map((s) => {
    const mine = jobs.filter((j) => j.step === s.id);
    const state = !mine.length ? 'pending' : mine.some((j) => j.state === 'failed') ? 'failed' : mine.some((j) => j.state === 'running') ? 'running' : 'success';
    const first = mine.length ? Math.min(...mine.map((j) => Date.parse(j.createdAt))) : null;
    const last = mine.length ? Math.max(...mine.map((j) => Date.parse(j.createdAt) + (j.durationSeconds ?? 0) * 1000)) : null;
    const bytes = mine.reduce((a, j) => a + (j.gigabytesProcessed ?? 0), 0);
    return {
      ...s,
      state,
      jobs: mine.length,
      durationSeconds: first && last ? Math.round((last - first) / 1000) : null,
      gigabytes: mine.length ? bytes : null,
    };
  });

  const value = { since: key, steps, jobs };
  cache = { key, at: Date.now(), value };
  return value;
}
