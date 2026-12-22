import fs from 'fs';
import { Readable } from 'stream';

/**
 * The Databricks side of the local UI: copy an uploaded file to the raw Volume (the job's file-arrival trigger then
 * starts the pipeline) and report the job run step by step.
 * Settings (environment or .env): DATABRICKS_HOST, DATABRICKS_TOKEN. Optional: LAKEHOUSE_CATALOG, LAKEHOUSE_SCHEMA.
 * Set up the workspace with: node databricks/deploy.mjs
 */

const JOB_NAME = 'lakehouse_raw_to_gold';

const host = () => (process.env.DATABRICKS_HOST || '').trim().replace(/\/+$/, '');
const token = () => (process.env.DATABRICKS_TOKEN || '').trim();
const rawVolume = () =>
  `/Volumes/${process.env.LAKEHOUSE_CATALOG || 'workspace'}/${process.env.LAKEHOUSE_SCHEMA || 'lakehouse'}/raw`;

export const databricksConfigured = () => Boolean(host() && token());

export const DATABRICKS_STEPS = [
  { id: 'bronze_ingest', label: 'Bronze' },
  { id: 'silver', label: 'Silver' },
  { id: 'gold', label: 'Gold' },
  { id: 'publish_gold', label: 'Publish Gold tables' },
  { id: 'questions', label: 'Analytics & Insights' },
];

async function api(path: string): Promise<any> {
  let res: Response;
  try {
    res = await fetch(`${host()}${path}`, {
      headers: { Authorization: `Bearer ${token()}` },
      signal: AbortSignal.timeout(20000),
    });
  } catch {
    throw new Error(`Databricks is not reachable at ${host()}.`);
  }
  const text = await res.text();
  if (res.status === 401 || res.status === 403) {
    throw new Error('Databricks rejected the token. Create a new one and put it in DATABRICKS_TOKEN (.env).');
  }
  if (!res.ok) throw new Error(`Databricks API ${res.status}: ${text.slice(0, 300)}`);
  return text ? JSON.parse(text) : {};
}

// ---------------------------------------------------------------- upload to the raw Volume
export interface DatabricksUpload {
  fileName: string;
  sizeBytes: number;
  state: 'uploading' | 'done' | 'failed';
  startedAt: number;
  finishedAt: number | null;
  error: string | null;
}

let lastUpload: DatabricksUpload | null = null;

/** Starts copying a file to the raw Volume in the background (large files take a while). False when Databricks is not set up. */
export function forwardToDatabricks(localPath: string, fileName: string, onDone?: () => void): boolean {
  if (!databricksConfigured()) return false;
  const sizeBytes = fs.statSync(localPath).size;
  const upload: DatabricksUpload = { fileName, sizeBytes, state: 'uploading', startedAt: Date.now(), finishedAt: null, error: null };
  lastUpload = upload;
  (async () => {
    try {
      const res = await fetch(`${host()}/api/2.0/fs/files${rawVolume()}/${encodeURIComponent(fileName)}?overwrite=true`, {
        method: 'PUT',
        headers: {
          Authorization: `Bearer ${token()}`,
          'Content-Type': 'application/octet-stream',
          'Content-Length': String(sizeBytes),
        },
        body: Readable.toWeb(fs.createReadStream(localPath)) as any,
        duplex: 'half',
      } as any);
      if (!res.ok) throw new Error(`Databricks answered ${res.status}: ${(await res.text()).slice(0, 200)}`);
      upload.state = 'done';
    } catch (err) {
      upload.state = 'failed';
      upload.error = err instanceof Error ? err.message : String(err);
    } finally {
      upload.finishedAt = Date.now();
      onDone?.();
    }
  })();
  return true;
}

// ---------------------------------------------------------------- job run status
const ACTIVE = new Set(['PENDING', 'QUEUED', 'RUNNING', 'TERMINATING', 'BLOCKED', 'WAITING_FOR_RETRY']);

function taskState(t: any): string {
  const life = t?.state?.life_cycle_state as string | undefined;
  const result = t?.state?.result_state as string | undefined;
  if (!life) return 'pending';
  if (life === 'RUNNING' || life === 'TERMINATING') return 'running';
  if (['PENDING', 'QUEUED', 'BLOCKED', 'WAITING_FOR_RETRY'].includes(life)) return 'queued';
  if (life === 'TERMINATED') return result === 'SUCCESS' ? 'success' : result === 'UPSTREAM_FAILED' ? 'skipped' : 'failed';
  if (life === 'SKIPPED') return 'skipped';
  if (life === 'INTERNAL_ERROR') return 'failed';
  return 'pending';
}

export interface DatabricksStatus {
  configured: boolean;
  upload: DatabricksUpload | null;
  /** upload finished, but no job run has started since: the file-arrival trigger is still waiting */
  waitingForTrigger: boolean;
  workspaceUrl: string;
  runId: string | null;
  runUrl: string | null;
  runState: string | null; // running | success | failed
  startedAt: string | null;
  startedBy: string | null; // FILE_ARRIVAL | ONE_TIME | ...
  currentStep: string | null;
  steps: Array<{ id: string; label: string; state: string; durationSeconds: number | null }>;
}

let jobId: number | null = null;

export async function getDatabricksStatus(): Promise<DatabricksStatus> {
  const empty = (): DatabricksStatus => ({
    configured: databricksConfigured(),
    upload: lastUpload,
    waitingForTrigger: false,
    workspaceUrl: host(),
    runId: null,
    runUrl: null,
    runState: null,
    startedAt: null,
    startedBy: null,
    currentStep: null,
    steps: DATABRICKS_STEPS.map((s) => ({ ...s, state: 'pending', durationSeconds: null })),
  });
  if (!databricksConfigured()) return empty();

  if (jobId === null) {
    const list = await api(`/api/2.2/jobs/list?name=${encodeURIComponent(JOB_NAME)}&limit=5`);
    const job = (list.jobs ?? []).find((j: any) => j.settings?.name === JOB_NAME);
    if (!job) throw new Error(`The Databricks job "${JOB_NAME}" does not exist yet. Run: node databricks/deploy.mjs`);
    jobId = job.job_id;
  }
  const runs: any[] = (await api(`/api/2.2/jobs/runs/list?job_id=${jobId}&limit=5&expand_tasks=true`)).runs ?? [];
  const run = runs.find((r) => ACTIVE.has(r.state?.life_cycle_state)) ?? runs[0];
  const out = empty();
  out.waitingForTrigger = Boolean(lastUpload && lastUpload.state === 'done' && (!run || run.start_time < lastUpload.startedAt));
  if (!run) return out;

  const byKey = new Map<string, any>((run.tasks ?? []).map((t: any) => [t.task_key, t]));
  out.steps = DATABRICKS_STEPS.map((s) => {
    const t = byKey.get(s.id);
    const started = t?.start_time || 0;
    const ended = t?.end_time || (started ? Date.now() : 0);
    return { ...s, state: taskState(t), durationSeconds: started ? Math.round((ended - started) / 1000) : null };
  });
  const cur = out.steps.find((s) => s.state === 'running') ?? out.steps.find((s) => s.state === 'queued');
  const life = run.state?.life_cycle_state as string;
  out.runId = String(run.run_id);
  out.runUrl = run.run_page_url ?? null;
  out.startedAt = run.start_time ? new Date(run.start_time).toISOString() : null;
  out.startedBy = run.trigger ?? null;
  out.currentStep = cur?.id ?? null;
  out.runState = ACTIVE.has(life) ? 'running' : run.state?.result_state === 'SUCCESS' ? 'success' : 'failed';
  return out;
}
