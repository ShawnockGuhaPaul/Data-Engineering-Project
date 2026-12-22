#!/usr/bin/env node
/**
 * Sets up the lakehouse in Databricks (Free Edition / serverless) and drives it. Nothing runs locally except this script:
 * the pipeline itself runs as a Databricks job.
 *
 *   node databricks/deploy.mjs                 create the schema and Volumes, upload the code, create/update the job
 *   node databricks/deploy.mjs upload <file>…  copy raw files into the raw Volume
 *   node databricks/deploy.mjs run [file]      start the job (all new raw files, or just <file>) and wait for it
 *   node databricks/deploy.mjs run --only <task>…   re-run just those tasks (e.g. publish_gold)
 *   node databricks/deploy.mjs status          show the latest run, step by step
 *
 * Settings (environment or .env): DATABRICKS_HOST, DATABRICKS_TOKEN.
 * Optional: LAKEHOUSE_CATALOG (default workspace), LAKEHOUSE_SCHEMA (default lakehouse).
 */
import fs from 'node:fs';
import path from 'node:path';
import { Readable } from 'node:stream';
import { fileURLToPath } from 'node:url';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

// ---- settings (.env is read here so no extra package is needed)
function loadEnv() {
  try {
    for (const line of fs.readFileSync(path.join(ROOT, '.env'), 'utf-8').split(/\r?\n/)) {
      const m = line.match(/^\s*([A-Z0-9_]+)\s*=\s*(.*?)\s*$/);
      if (m && process.env[m[1]] === undefined) process.env[m[1]] = m[2].replace(/^["']|["']$/g, '');
    }
  } catch { /* no .env: rely on the environment */ }
}
loadEnv();
const HOST = (process.env.DATABRICKS_HOST || '').replace(/\/+$/, '');
const TOKEN = process.env.DATABRICKS_TOKEN || '';
if (!HOST || !TOKEN) {
  console.error('Set DATABRICKS_HOST and DATABRICKS_TOKEN (in .env).');
  process.exit(1);
}
const CATALOG = process.env.LAKEHOUSE_CATALOG || 'workspace';
const SCHEMA = process.env.LAKEHOUSE_SCHEMA || 'lakehouse';
const RAW_VOLUME = `/Volumes/${CATALOG}/${SCHEMA}/raw`;
const JOB_NAME = 'lakehouse_raw_to_gold';

// The Databricks pipeline (databricks/pipelines/), uploaded next to each other so `from lakehouse import ...` works
const CODE_FILES = [
  'lakehouse.py', 'run_bronze.py', 'm1_raw_to_bronze.py', 'm2_bronze_to_silver.py',
  'm2_silver_to_gold.py', 'm3_publish_gold.py', 'm2_answer_questions.py', 'm2_dashboard.py', 'dashboard_queries.py',
];

async function api(method, p, body, { allow404 = false } = {}) {
  const res = await fetch(`${HOST}${p}`, {
    method,
    headers: { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await res.text();
  if (allow404 && res.status === 404) return null;
  if (!res.ok) throw new Error(`${method} ${p} -> ${res.status}: ${text.slice(0, 400)}`);
  return text ? JSON.parse(text) : {};
}

async function whoAmI() {
  return (await api('GET', '/api/2.0/preview/scim/v2/Me')).userName;
}

// ---- 1. schema + Volumes
async function ensureSchemaAndVolumes() {
  const cs = `${CATALOG}.${SCHEMA}`;
  if (!(await api('GET', `/api/2.1/unity-catalog/schemas/${cs}`, undefined, { allow404: true }))) {
    await api('POST', '/api/2.1/unity-catalog/schemas', { name: SCHEMA, catalog_name: CATALOG, comment: 'Ride-sharing lakehouse' });
    console.log(`created schema ${cs}`);
  }
  for (const name of ['raw', 'lake']) {
    if (!(await api('GET', `/api/2.1/unity-catalog/volumes/${cs}.${name}`, undefined, { allow404: true }))) {
      await api('POST', '/api/2.1/unity-catalog/volumes', { name, catalog_name: CATALOG, schema_name: SCHEMA, volume_type: 'MANAGED' });
      console.log(`created volume ${cs}.${name}`);
    }
  }
}

// ---- 2. code -> workspace
async function uploadCode(wsDir) {
  await api('POST', '/api/2.0/workspace/mkdirs', { path: `${wsDir}/pipelines` });
  for (const name of CODE_FILES) {
    const file = path.join(ROOT, 'databricks', 'pipelines', name);
    if (!fs.existsSync(file)) continue;
    await api('POST', '/api/2.0/workspace/import', {
      path: `${wsDir}/pipelines/${name}`,
      format: 'AUTO',
      overwrite: true,
      content: fs.readFileSync(file).toString('base64'),
    });
  }
  console.log(`uploaded ${CODE_FILES.length} files to /Workspace${wsDir}/pipelines`);
}

// ---- 3. the job: Bronze -> Silver -> Gold -> Questions
function jobSpec(wsDir, withTrigger) {
  const py = (key, file, dependsOn, parameters = []) => ({
    task_key: key,
    ...(dependsOn ? { depends_on: [{ task_key: dependsOn }] } : {}),
    spark_python_task: { python_file: `/Workspace${wsDir}/pipelines/${file}`, source: 'WORKSPACE', parameters },
    environment_key: 'default',
  });
  return {
    name: JOB_NAME,
    max_concurrent_runs: 1, // the Delta tables are written in place: one run at a time
    queue: { enabled: true },
    parameters: [{ name: 'file', default: '' }], // empty = every raw file not in Bronze yet
    environments: [{ environment_key: 'default', spec: { environment_version: '3' } }],
    tasks: [
      py('bronze_ingest', 'run_bronze.py', null, ['{{job.parameters.file}}']),
      py('silver', 'm2_bronze_to_silver.py', 'bronze_ingest'),
      py('gold', 'm2_silver_to_gold.py', 'silver'),
      py('publish_gold', 'm3_publish_gold.py', 'gold'),
      py('questions', 'm2_answer_questions.py', 'publish_gold'),
    ],
    // starts the job when a file lands in the raw Volume. It waits 60 s after the last new file, so uploading several
    // files in a row gives one run. Set LAKEHOUSE_TRIGGER=paused (in .env) to switch it off.
    ...(withTrigger
      ? {
          trigger: {
            pause_status: process.env.LAKEHOUSE_TRIGGER === 'paused' ? 'PAUSED' : 'UNPAUSED',
            file_arrival: { url: `${RAW_VOLUME}/`, min_time_between_triggers_seconds: 60, wait_after_last_change_seconds: 60 },
          },
        }
      : {}),
    tags: { project: 'ride-sharing-lakehouse' },
  };
}

async function findJob() {
  const r = await api('GET', `/api/2.2/jobs/list?name=${encodeURIComponent(JOB_NAME)}&limit=5`);
  return (r.jobs || []).find((j) => j.settings?.name === JOB_NAME) || null;
}

async function ensureJob(wsDir) {
  let withTrigger = true;
  for (;;) {
    const spec = jobSpec(wsDir, withTrigger);
    try {
      const existing = await findJob();
      if (existing) {
        await api('POST', '/api/2.2/jobs/reset', { job_id: existing.job_id, new_settings: spec });
        console.log(`updated job ${JOB_NAME} (id ${existing.job_id})`);
        return existing.job_id;
      }
      const created = await api('POST', '/api/2.2/jobs/create', spec);
      console.log(`created job ${JOB_NAME} (id ${created.job_id})`);
      return created.job_id;
    } catch (err) {
      if (withTrigger && /trigger|file_arrival/i.test(String(err.message))) {
        console.log('file-arrival trigger not accepted here; creating the job without it');
        withTrigger = false;
        continue;
      }
      throw err;
    }
  }
}

// ---- upload raw files to the Volume
async function uploadRaw(files) {
  if (!files.length) throw new Error('Usage: node databricks/deploy.mjs upload <file>...');
  for (const f of files) {
    const size = fs.statSync(f).size;
    const name = path.basename(f);
    const started = Date.now();
    const res = await fetch(`${HOST}/api/2.0/fs/files${RAW_VOLUME}/${encodeURIComponent(name)}?overwrite=true`, {
      method: 'PUT',
      headers: { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/octet-stream', 'Content-Length': String(size) },
      body: Readable.toWeb(fs.createReadStream(f)),
      duplex: 'half',
    });
    if (!res.ok) throw new Error(`upload of ${name} failed: ${res.status} ${(await res.text()).slice(0, 300)}`);
    console.log(`uploaded ${name} (${(size / 1048576).toFixed(1)} MB, ${Math.round((Date.now() - started) / 1000)} s) -> ${RAW_VOLUME}/${name}`);
  }
}

// ---- run + status
async function runStatus(runId) {
  const run = await api('GET', `/api/2.2/jobs/runs/get?run_id=${runId}`);
  const steps = (run.tasks || []).map((t) => `${t.task_key}: ${t.state?.result_state || t.state?.life_cycle_state}`);
  return { run, line: `${run.state?.life_cycle_state} ${run.state?.result_state || ''} | ${steps.join('  ')}` };
}

async function taskLogs(run) {
  for (const t of run.tasks || []) {
    if (t.state?.result_state === 'SUCCESS') continue;
    try {
      const out = await api('GET', `/api/2.2/jobs/runs/get-output?run_id=${t.run_id}`);
      const msg = out.error || '';
      const trace = out.error_trace || '';
      console.log(`\n--- ${t.task_key}: ${t.state?.result_state || t.state?.life_cycle_state}\n${msg}\n${trace.slice(-3000)}`);
    } catch (err) {
      console.log(`--- ${t.task_key}: no output (${err.message.slice(0, 120)})`);
    }
  }
}

async function runJob(file, only) {
  const job = await findJob();
  if (!job) throw new Error('Job not found: run `node databricks/deploy.mjs` first.');
  const { run_id } = await api('POST', '/api/2.2/jobs/run-now', { job_id: job.job_id, job_parameters: { file: file || '' }, ...(only ? { only } : {}) });
  console.log(`started run ${run_id}${file ? ` for ${file}` : ' (all new raw files)'}`);
  let last = '';
  for (;;) {
    await new Promise((r) => setTimeout(r, 15000));
    const { run, line } = await runStatus(run_id);
    if (line !== last) console.log(line);
    last = line;
    if (['TERMINATED', 'SKIPPED', 'INTERNAL_ERROR'].includes(run.state?.life_cycle_state)) {
      console.log(`run page: ${run.run_page_url}`);
      if (run.state?.result_state !== 'SUCCESS') await taskLogs(run);
      process.exit(run.state?.result_state === 'SUCCESS' ? 0 : 1);
    }
  }
}

async function status() {
  const job = await findJob();
  if (!job) return console.log('Job not created yet.');
  const r = await api('GET', `/api/2.2/jobs/runs/list?job_id=${job.job_id}&limit=1`);
  const run = r.runs?.[0];
  if (!run) return console.log('No runs yet.');
  const { line, run: full } = await runStatus(run.run_id);
  console.log(line, '\n' + full.run_page_url);
}

// ---- main
const [cmd = 'deploy', ...rest] = process.argv.slice(2);
try {
  if (cmd === 'deploy') {
    const me = await whoAmI();
    const wsDir = `/Users/${me}/lakehouse`;
    await ensureSchemaAndVolumes();
    await uploadCode(wsDir);
    await ensureJob(wsDir);
    console.log(`\nDone. Next: node databricks/deploy.mjs upload <raw file>   then   node databricks/deploy.mjs run`);
  } else if (cmd === 'upload') await uploadRaw(rest);
  else if (cmd === 'run') await runJob(rest[0] === '--only' ? '' : rest[0], rest.includes('--only') ? rest.slice(rest.indexOf('--only') + 1) : undefined);
  else if (cmd === 'status') await status();
  else throw new Error(`Unknown command "${cmd}". Use deploy, upload, run or status.`);
} catch (err) {
  console.error(err.message);
  process.exit(1);
}
