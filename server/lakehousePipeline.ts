import { spawn } from 'child_process';
import fs from 'fs';
import path from 'path';
import { resolvePythonExecutable } from './bronzePipeline.ts';

const DATA_ROOT = path.resolve(process.cwd(), 'data');
const PIPELINES_DIR = path.resolve(process.cwd(), 'pipelines');

const LAYER_DIRS = {
  silver: path.join(DATA_ROOT, 'silver_delta'),
  gold: path.join(DATA_ROOT, 'gold_delta'),
} as const;

const STEPS: Record<'silver' | 'gold' | 'questions', { script: string; label: string; args: string[] }> = {
  silver: { script: 'm2_bronze_to_silver.py', label: 'Bronze → Silver', args: [] },
  gold: { script: 'm2_silver_to_gold.py', label: 'Silver → Gold', args: [] },
  // --json: one JSON line per question (columns + rows) so the UI can show a tab for each
  questions: { script: 'm2_answer_questions.py', label: 'Business question queries (Q1–Q6)', args: ['--json'] },
};

export type Layer = keyof typeof LAYER_DIRS;
export type Step = keyof typeof STEPS;

export function isLayer(value: unknown): value is Layer {
  return typeof value === 'string' && value in LAYER_DIRS;
}

export function isStep(value: unknown): value is Step {
  return typeof value === 'string' && value in STEPS;
}

export interface LakehouseState {
  silverTables: string[];
  goldTables: string[];
  busy: boolean;
}

export interface StepResult {
  step: Step;
  label: string;
  command: string;
  durationSeconds: number;
  /** JSON summary lines the script printed (e.g. per-table row counts). */
  summary: Array<Record<string, unknown>>;
  logs: string;
}

export interface LakehouseTablePayload {
  layer: Layer;
  table_name: string;
  table_path: string;
  total_table_rows: number;
  updated_at: string;
  columns: string[];
  rows: Array<Record<string, unknown>>;
}

// Spark jobs write Delta tables in place, so only one may run at a time.
let busy = false;

function listTables(layer: Layer): string[] {
  const dir = LAYER_DIRS[layer];
  if (!fs.existsSync(dir)) return [];
  return fs
    .readdirSync(dir, { withFileTypes: true })
    .filter((e) => e.isDirectory() && fs.existsSync(path.join(dir, e.name, '_delta_log')))
    .map((e) => e.name)
    .sort();
}

export function getLakehouseState(): LakehouseState {
  return { silverTables: listTables('silver'), goldTables: listTables('gold'), busy };
}

function runPython(script: string, args: string[] = []): Promise<{ stdout: string; stderr: string; code: number | null }> {
  const pythonBin = resolvePythonExecutable();
  return new Promise((resolve, reject) => {
    const child = spawn(pythonBin, [path.join(PIPELINES_DIR, script), ...args], {
      cwd: process.cwd(),
      env: process.env,
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (chunk) => (stdout += chunk.toString()));
    child.stderr.on('data', (chunk) => (stderr += chunk.toString()));
    child.on('error', (err) =>
      reject(
        new Error(
          `Failed to start Python (${pythonBin}): ${err.message}. Make sure Python 3.10+ and Java 11/17 are installed and run: pip install -r pipelines/requirements.txt`
        )
      )
    );
    child.on('close', (code) => resolve({ stdout, stderr, code }));
  });
}

function parseJsonLines(stdout: string): Array<Record<string, unknown>> {
  const out: Array<Record<string, unknown>> = [];
  for (const line of stdout.split(/\r?\n/)) {
    const t = line.trim();
    if (!t.startsWith('{')) continue;
    try {
      out.push(JSON.parse(t));
    } catch {
      // not a JSON summary line
    }
  }
  return out;
}

function tail(text: string, max = 3000): string {
  return text.length > max ? `${text.slice(0, max / 2)}\n...\n${text.slice(-max / 2)}` : text;
}

/** Where the Q1–Q6 answers come from: the local Delta Gold layer (PySpark), BigQuery views or Databricks tables. */
export type AnswerSource = 'local' | 'bigquery' | 'databricks';

export function isAnswerSource(value: unknown): value is AnswerSource {
  return value === 'local' || value === 'bigquery' || value === 'databricks';
}

// Same JSON output as the local script, read from the gold.q1..q6 views with the `bq` tool.
const BIGQUERY_QUESTIONS = {
  script: 'bq_answer_questions.py',
  label: 'Business question queries (Q1–Q6) from BigQuery',
  args: ['--json'],
};

// Same JSON output again, from the Gold tables on the Databricks SQL warehouse (needs DATABRICKS_HOST / DATABRICKS_TOKEN).
const DATABRICKS_QUESTIONS = {
  script: 'dbx_answer_questions.py',
  label: 'Business question queries (Q1–Q6) from Databricks',
  args: ['--json'],
};

export async function runLakehouseStep(step: Step, source: AnswerSource = 'local'): Promise<StepResult> {
  const { script, label, args } =
    step === 'questions' && source === 'bigquery'
      ? BIGQUERY_QUESTIONS
      : step === 'questions' && source === 'databricks'
        ? DATABRICKS_QUESTIONS
        : STEPS[step];
  const started = Date.now();
  const { stdout, stderr, code } = await runPython(script, args);

  if (code !== 0) {
    const combined = [stdout.trim(), stderr.trim()].filter(Boolean).join('\n');
    const missingBronze = /No Silver trip tables found|DELTA_PATH_DOES_NOT_EXIST|is not a Delta table/i.test(combined);
    const hint = missingBronze
      ? 'A required upstream table is missing. Ingest the raw files to Bronze first, then run Bronze → Silver before Silver → Gold.'
      : `${label} failed. Inspect the execution log below.`;
    throw new Error(`${hint}\n\n${tail(combined)}`);
  }

  return {
    step,
    label,
    command: `${resolvePythonExecutable()} pipelines/${[script, ...args].join(' ')}`,
    durationSeconds: Math.round((Date.now() - started) / 100) / 10,
    summary: parseJsonLines(stdout),
    // the questions step returns its rows in `summary`; its stdout is that same JSON
    logs: step === 'questions' ? '' : stdout.trim(),
  };
}

/**
 * Chart data for the dashboard (same charts as the Looker Studio report), one JSON line per chart.
 * Local reads the Delta Gold tables with Spark (one job at a time); BigQuery reads the gold dataset.
 */
export async function runDashboard(source: AnswerSource): Promise<Array<Record<string, unknown>>> {
  const script = source === 'bigquery' ? 'bq_dashboard.py' : source === 'databricks' ? 'dbx_dashboard.py' : 'm2_dashboard.py';
  if (source === 'local') {
    if (busy) throw new Error('Another lakehouse job is already running. Wait for it to finish and try again.');
    busy = true;
  }
  try {
    const { stdout, stderr, code } = await runPython(script, ['--json']);
    if (code !== 0) {
      const combined = [stdout.trim(), stderr.trim()].filter(Boolean).join('\n');
      throw new Error(`Dashboard query failed. Inspect the log below.\n\n${tail(combined)}`);
    }
    const charts = parseJsonLines(stdout);
    if (charts.length === 0) throw new Error('The dashboard job returned no charts.');
    return charts;
  } finally {
    if (source === 'local') busy = false;
  }
}

/** Run steps in order; stops at the first failure. Rejects if another job is running. */
export async function runLakehouseSteps(steps: Step[]): Promise<StepResult[]> {
  if (busy) {
    throw new Error('Another lakehouse job is already running. Wait for it to finish and try again.');
  }
  busy = true;
  try {
    const results: StepResult[] = [];
    for (const step of steps) {
      results.push(await runLakehouseStep(step));
    }
    return results;
  } finally {
    busy = false;
  }
}

export async function readLakehouseTable(
  layer: Layer,
  tableName: string,
  limit = 50
): Promise<{ preview: LakehouseTablePayload; command: string }> {
  const cleanTable = path.basename(tableName.trim());
  if (!cleanTable) throw new Error('Please select a table.');
  if (!fs.existsSync(path.join(LAYER_DIRS[layer], cleanTable, '_delta_log'))) {
    throw new Error(`Delta table not found: data/${layer}_delta/${cleanTable}`);
  }
  const safeLimit = Math.max(1, Math.min(200, Number(limit) || 50));
  const { stdout, stderr, code } = await runPython('read_table.py', [layer, cleanTable, String(safeLimit)]);

  if (code !== 0) {
    const combined = [stdout.trim(), stderr.trim()].filter(Boolean).join('\n');
    throw new Error(`Failed to read ${layer} table ${cleanTable}.\n\n${combined.slice(-1500)}`);
  }
  const lines = stdout.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
  for (let i = lines.length - 1; i >= 0; i--) {
    if (lines[i].startsWith('{')) {
      try {
        return {
          preview: JSON.parse(lines[i]) as LakehouseTablePayload,
          command: `${resolvePythonExecutable()} pipelines/read_table.py ${layer} ${cleanTable} ${safeLimit}`,
        };
      } catch {
        // keep scanning
      }
    }
  }
  throw new Error('Table reader exited without returning rows.');
}
