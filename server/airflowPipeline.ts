import fs from 'fs';
import path from 'path';
import { pipeline } from 'stream/promises';
import type { Request } from 'express';
import { forwardToDatabricks } from './databricksPipeline.ts';

/**
 * Upload a raw file and drive the local Airflow DAG (lakehouse_raw_to_gold) through Airflow's REST API.
 * Settings (environment or .env): AIRFLOW_URL (default http://localhost:8080), AIRFLOW_USER, AIRFLOW_PASSWORD.
 */

const RAW_DIR = path.resolve(process.cwd(), 'data', 'raw');
// uploads wait here on their way to Databricks (not in data/raw, which the local Airflow DAG watches)
const STAGING_DIR = path.resolve(process.cwd(), 'data', '_databricks_upload');
const AIRFLOW_URL = (process.env.AIRFLOW_URL || 'http://localhost:8080').replace(/\/+$/, '');
const DAG_ID = 'lakehouse_raw_to_gold';
const MAX_UPLOAD_BYTES = Number(process.env.MAX_UPLOAD_BYTES) || 3 * 1024 ** 3; // 3 GB

// Same file-name rules as airflow/dags/raw_watch.py (keep the two in step).
const SUPPORTED = /yellow_tripdata|nyc_yellow|green_tripdata|high_volume|fhvhv|taxi_zone_lookup|^train\.csv$/;
const SUFFIXES = new Set(['.parquet', '.csv']);

export const STEP_ORDER = [
  { id: 'detect_new_files', label: 'Detect new file' },
  { id: 'bronze_ingest', label: 'Bronze' },
  { id: 'silver', label: 'Silver' },
  { id: 'gold', label: 'Gold' },
  { id: 'questions', label: 'Questions Q1–Q6' },
  { id: 'mark_processed', label: 'Mark processed' },
];

export function airflowUrl(): string {
  return AIRFLOW_URL;
}

function authHeader(): Record<string, string> {
  const user = process.env.AIRFLOW_USER;
  const pass = process.env.AIRFLOW_PASSWORD;
  if (!user || !pass) {
    throw new Error('Set AIRFLOW_USER and AIRFLOW_PASSWORD (in .env) so the server can talk to Airflow.');
  }
  return { Authorization: 'Basic ' + Buffer.from(`${user}:${pass}`).toString('base64') };
}

async function airflow(method: string, apiPath: string, body?: unknown): Promise<any> {
  let res: Response;
  try {
    res = await fetch(`${AIRFLOW_URL}/api/v1${apiPath}`, {
      method,
      headers: { ...authHeader(), 'Content-Type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(15000),
    });
  } catch (err) {
    if (err instanceof Error && /AIRFLOW_USER/.test(err.message)) throw err;
    throw new Error(`Airflow is not reachable at ${AIRFLOW_URL}. Start it with: bash airflow/run_airflow.sh`);
  }
  const text = await res.text();
  if (res.status === 401 || res.status === 403) {
    throw new Error('Airflow rejected the login. Check AIRFLOW_USER / AIRFLOW_PASSWORD (and restart Airflow with run_airflow.sh, which enables the API login).');
  }
  if (!res.ok) throw new Error(`Airflow API ${res.status}: ${text.slice(0, 300)}`);
  return text ? JSON.parse(text) : {};
}

function validateName(raw: string): string {
  const name = path.basename(String(raw || '').replace(/\\/g, '/')).trim();
  const ext = path.extname(name).toLowerCase();
  if (!name || !SUFFIXES.has(ext) || !SUPPORTED.test(name.toLowerCase())) {
    throw new Error(
      `"${name || raw}" is not a supported file. Use yellow_tripdata_*, green_tripdata_*, High Volume FHV (fhvhv) ` +
        'parquet files, taxi_zone_lookup.csv or train.csv.',
    );
  }
  return name;
}

/**
 * Databricks-only upload: stream the request body into a private staging folder, send it to the Databricks raw Volume
 * (the job's file-arrival trigger starts the pipeline there), then delete the staged copy. Airflow is not involved:
 * nothing is started in it, and the file never lands in data/raw, which the local DAG watches.
 */
export async function uploadAndStart(req: Request): Promise<{ fileName: string; sizeBytes: number; runId: string | null; databricks: boolean; warning?: string }> {
  const fileName = validateName(String(req.query.name ?? ''));
  const declared = Number(req.headers['content-length'] || 0);
  if (declared > MAX_UPLOAD_BYTES) throw new Error(`File is larger than the ${MAX_UPLOAD_BYTES / 1024 ** 3} GB limit.`);

  fs.mkdirSync(STAGING_DIR, { recursive: true });
  const target = path.join(STAGING_DIR, `${Date.now()}-${fileName}`);
  try {
    await pipeline(req, fs.createWriteStream(target));
  } catch (err) {
    fs.rmSync(target, { force: true });
    throw err;
  }
  const sizeBytes = fs.statSync(target).size;

  // send it to the Databricks raw Volume (in the background); the staged copy is deleted when that finishes
  const databricks = forwardToDatabricks(target, fileName, () => fs.rmSync(target, { force: true }));
  if (!databricks) fs.rmSync(target, { force: true }); // Databricks is not set up: nothing to send

  return { fileName, sizeBytes, runId: null, databricks };
}

export interface StepStatus {
  id: string;
  label: string;
  state: string; // queued | running | success | failed | skipped | pending | retry
  durationSeconds: number | null;
}

export interface RunStatus {
  airflowUrl: string;
  runId: string | null;
  runState: string | null;
  startedAt: string | null;
  currentStep: string | null;
  steps: StepStatus[];
  gridUrl: string;
}

function mapState(s: string | null | undefined): string {
  switch (s) {
    case 'success': return 'success';
    case 'running': return 'running';
    case 'failed': return 'failed';
    // steps after a failed one never start: show them as skipped, not as failures of their own
    case 'upstream_failed':
    case 'skipped': return 'skipped';
    case 'up_for_retry':
    case 'up_for_reschedule': return 'retry';
    case 'queued':
    case 'scheduled': return 'queued';
    default: return 'pending';
  }
}

/** Status of the run to show: the one in progress, else the latest manual (upload) run, else the latest run. */
export async function getRunStatus(wantedRunId?: string): Promise<RunStatus> {
  const base = `${AIRFLOW_URL}/dags/${DAG_ID}`;
  const empty = (): RunStatus => ({
    airflowUrl: AIRFLOW_URL,
    runId: null,
    runState: null,
    startedAt: null,
    currentStep: null,
    steps: STEP_ORDER.map((s) => ({ ...s, state: 'pending', durationSeconds: null })),
    gridUrl: `${base}/grid`,
  });

  const list = await airflow('GET', `/dags/${DAG_ID}/dagRuns?order_by=-start_date&limit=20`);
  const runs: any[] = list.dag_runs ?? [];
  const run =
    (wantedRunId && runs.find((r) => r.dag_run_id === wantedRunId)) ||
    runs.find((r) => r.state === 'running' || r.state === 'queued') ||
    runs.find((r) => r.run_type === 'manual') ||
    runs[0];
  if (!run) return empty();

  const tis = await airflow('GET', `/dags/${DAG_ID}/dagRuns/${encodeURIComponent(run.dag_run_id)}/taskInstances`);
  const byId = new Map<string, any>((tis.task_instances ?? []).map((t: any) => [t.task_id, t]));
  const steps: StepStatus[] = STEP_ORDER.map((s) => {
    const t = byId.get(s.id);
    return {
      ...s,
      state: t ? mapState(t.state) : 'pending',
      durationSeconds: t?.duration != null ? Math.round(t.duration) : null,
    };
  });
  const current = steps.find((s) => s.state === 'running' || s.state === 'retry') ?? steps.find((s) => s.state === 'queued');
  return {
    airflowUrl: AIRFLOW_URL,
    runId: run.dag_run_id,
    runState: run.state ?? null,
    startedAt: run.start_date ?? null,
    currentStep: current?.id ?? null,
    steps,
    gridUrl: `${base}/grid?dag_run_id=${encodeURIComponent(run.dag_run_id)}`,
  };
}

// ---------------------------------------------------------------- which files are already built
const DATA_DIR = path.resolve(process.cwd(), 'data');

function readJson(file: string): Record<string, any> {
  try {
    const data = JSON.parse(fs.readFileSync(file, 'utf-8'));
    return data && typeof data === 'object' ? data : {};
  } catch {
    return {};
  }
}

function deltaTables(dir: string): string[] {
  try {
    return fs
      .readdirSync(dir, { withFileTypes: true })
      .filter((e) => e.isDirectory() && fs.existsSync(path.join(dir, e.name, '_delta_log')))
      .map((e) => e.name)
      .sort();
  } catch {
    return [];
  }
}

function listRaw(dir: string, base = dir): string[] {
  let out: string[] = [];
  let entries: fs.Dirent[] = [];
  try {
    entries = fs.readdirSync(dir, { withFileTypes: true });
  } catch {
    return out;
  }
  for (const e of entries) {
    const full = path.join(dir, e.name);
    if (e.isDirectory()) out = out.concat(listRaw(full, base));
    else if (SUFFIXES.has(path.extname(e.name).toLowerCase()) && SUPPORTED.test(e.name.toLowerCase())) {
      out.push(path.relative(base, full).replace(/\\/g, '/'));
    }
  }
  return out;
}

export interface BuiltFile {
  fileName: string;
  sizeBytes: number;
  modifiedAt: string;
  /** complete = Bronze, Silver, Gold and the questions all ran for this file; bronze = only in Bronze; new = not loaded */
  status: 'complete' | 'bronze' | 'new';
  bronzeBatch: string | null;
  bronzeRows: number | null;
  bronzeAt: string | null;
}

/** Reads the project's own records (no hashing, no Spark): fast even for the 2 GB file. */
export function getBuiltFiles(): { files: BuiltFile[]; silverTables: string[]; goldTables: string[] } {
  const manifest = readJson(path.join(DATA_DIR, 'bronze_delta', '_ingested_files.json'));
  const processed = readJson(path.join(DATA_DIR, '_airflow', 'processed_files.json'));
  const files = listRaw(RAW_DIR).map((rel): BuiltFile => {
    const st = fs.statSync(path.join(RAW_DIR, rel));
    const m = manifest[rel] ?? manifest[path.basename(rel)];
    const p = processed[rel];
    const complete = Boolean(p && p.size === st.size && p.mtime === Math.floor(st.mtimeMs / 1000));
    return {
      fileName: rel,
      sizeBytes: st.size,
      modifiedAt: st.mtime.toISOString(),
      status: complete ? 'complete' : m ? 'bronze' : 'new',
      bronzeBatch: m?.batch_id ?? null,
      bronzeRows: typeof m?.rows_written === 'number' ? m.rows_written : null,
      bronzeAt: m?.ingested_at ?? null,
    };
  });
  files.sort((a, b) => a.fileName.localeCompare(b.fileName));
  return {
    files,
    silverTables: deltaTables(path.join(DATA_DIR, 'silver_delta')),
    goldTables: deltaTables(path.join(DATA_DIR, 'gold_delta')),
  };
}
