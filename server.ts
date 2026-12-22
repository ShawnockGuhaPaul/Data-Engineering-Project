import 'dotenv/config';
import express from 'express';
import path from 'path';
import { fileURLToPath } from 'url';
import {
  getBronzeState,
  readBronzeDeltaTable,
  runPySparkBronzeIngestion,
} from './server/bronzePipeline.ts';
import {
  getLakehouseState,
  isAnswerSource,
  isLayer,
  isStep,
  readLakehouseTable,
  runDashboard,
  runLakehouseStep,
  runLakehouseSteps,
} from './server/lakehousePipeline.ts';

import { airflowUrl, getBuiltFiles, getRunStatus, uploadAndStart } from './server/airflowPipeline.ts';
import { getDatabricksStatus } from './server/databricksPipeline.ts';
import { getReportMeta, runReport } from './server/customReport.ts';
import { askGenie } from './server/genie.ts';

const __filename =fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
app.use(express.json({ limit: '5mb' }));

// Upload a raw file (request body = the file, ?name=<file name>) and start the Airflow pipeline
app.post('/api/pipeline/upload', async (req, res) => {
  try {
    res.json(await uploadAndStart(req));
  } catch (err) {
    res.status(400).json({ error: err instanceof Error ? err.message : 'Upload failed.' });
  }
});

// Step-by-step status of the Airflow run (the one in progress, else the latest)
app.get('/api/pipeline/status', async (req, res) => {
  try {
    const run = typeof req.query.run === 'string' ? req.query.run : undefined;
    res.json(await getRunStatus(run));
  } catch (err) {
    res.status(502).json({ error: err instanceof Error ? err.message : 'Airflow status failed.', airflowUrl: airflowUrl() });
  }
});

// Databricks side of an upload: the copy to the raw Volume and the job run, step by step
app.get('/api/pipeline/databricks', async (_req, res) => {
  try {
    res.json(await getDatabricksStatus());
  } catch (err) {
    res.status(502).json({ error: err instanceof Error ? err.message : 'Databricks status failed.' });
  }
});

// Ask a question in plain language: Databricks Genie writes and runs the SQL on the Gold tables and answers
app.post('/api/ask', async (req, res) => {
  try {
    res.json(await askGenie(req.body?.question, req.body?.conversationId));
  } catch (err) {
    res.status(502).json({ error: err instanceof Error ? err.message : 'Genie could not answer.' });
  }
});

// Custom report: the Gold tables and columns, and a report built in the UI (columns + conditions) run on Databricks
app.get('/api/report/meta', async (_req, res) => {
  try {
    res.json(await getReportMeta());
  } catch (err) {
    res.status(502).json({ error: err instanceof Error ? err.message : 'Could not read the Gold tables.' });
  }
});

app.post('/api/report/run', async (req, res) => {
  try {
    res.json(await runReport(req.body ?? {}));
  } catch (err) {
    res.status(400).json({ error: err instanceof Error ? err.message : 'The report failed.' });
  }
});

// Which raw files are already in Bronze / fully built, and which Silver and Gold tables exist
app.get('/api/pipeline/files', (_req, res) => {
  try {
    res.json(getBuiltFiles());
  } catch (err) {
    res.status(500).json({ error: err instanceof Error ? err.message : 'Failed to list files.' });
  }
});

// Get raw files in data/raw and Delta Lake .parquet + _delta_log state in data/bronze_delta
app.get('/api/bronze/state', (_req, res) => {
  try {
    res.json(getBronzeState());
  } catch (err) {
    res.status(500).json({
      error: err instanceof Error ? err.message : 'Failed to load Bronze state.',
    });
  }
});

// Run pipelines/m1_raw_to_bronze.py for data/raw/<fileName>
app.post('/api/bronze/ingest', async (req, res) => {
  try {
    const fileName = String(req.body?.fileName ?? '').trim();
    if (!fileName) {
      res.status(400).json({ error: 'fileName is required.' });
      return;
    }
    const result = await runPySparkBronzeIngestion(fileName);
    res.json({ ...result, state: getBronzeState() });
  } catch (err) {
    res.status(500).json({
      error: err instanceof Error ? err.message : 'PySpark ingestion failed.',
    });
  }
});

// Pull / retrieve rows from any saved Bronze Delta table
app.post('/api/bronze/read', async (req, res) => {
  try {
    const tableName = String(req.body?.tableName ?? '').trim();
    const limit = Number(req.body?.limit ?? 50);
    if (!tableName) {
      res.status(400).json({ error: 'tableName is required.' });
      return;
    }
    const result = await readBronzeDeltaTable(tableName, limit);
    res.json({ ...result, state: getBronzeState() });
  } catch (err) {
    res.status(500).json({
      error: err instanceof Error ? err.message : 'Failed to read Bronze Delta table.',
    });
  }
});

// Silver / Gold tables that exist on disk, and whether a Spark job is currently running
app.get('/api/lakehouse/state', (_req, res) => {
  res.json(getLakehouseState());
});

// Run M2 steps in order: ["silver"], ["gold"], ["silver","gold"], or ["questions"]
app.post('/api/lakehouse/run', async (req, res) => {
  const steps: unknown = req.body?.steps;
  if (!Array.isArray(steps) || steps.length === 0 || !steps.every(isStep)) {
    res.status(400).json({ error: 'steps must be a non-empty list of: silver, gold, questions.' });
    return;
  }
  try {
    // BigQuery and Databricks answers read from the cloud and do not touch the local Delta tables, so they need no job lock
    const source: unknown = req.body?.source ?? 'local';
    if (!isAnswerSource(source)) {
      res.status(400).json({ error: 'source must be "local", "bigquery" or "databricks".' });
      return;
    }
    if (source !== 'local') {
      if (steps.length !== 1 || steps[0] !== 'questions') {
        res.status(400).json({ error: `The ${source} source only answers the questions step.` });
        return;
      }
      const result = await runLakehouseStep('questions', source);
      res.json({ results: [result], state: getLakehouseState() });
      return;
    }
    const results = await runLakehouseSteps(steps);
    res.json({ results, state: getLakehouseState() });
  } catch (err) {
    const message = err instanceof Error ? err.message : 'Lakehouse job failed.';
    res.status(/already running/i.test(message) ? 409 : 500).json({ error: message });
  }
});

// Chart data for the dashboard, from the local Gold layer or from BigQuery
app.post('/api/lakehouse/dashboard', async (req, res) => {
  const source: unknown = req.body?.source ?? 'local';
  if (!isAnswerSource(source)) {
    res.status(400).json({ error: 'source must be "local", "bigquery" or "databricks".' });
    return;
  }
  try {
    const started = Date.now();
    const charts = await runDashboard(source);
    res.json({ charts, durationSeconds: Math.round((Date.now() - started) / 100) / 10 });
  } catch (err) {
    const message = err instanceof Error ? err.message : 'Dashboard job failed.';
    res.status(/already running/i.test(message) ? 409 : 500).json({ error: message });
  }
});

// Pull rows from a Silver or Gold Delta table
app.post('/api/lakehouse/read', async (req, res) => {
  try {
    const layer: unknown = req.body?.layer;
    const tableName = String(req.body?.tableName ?? '').trim();
    const limit = Number(req.body?.limit ?? 50);
    if (!isLayer(layer)) {
      res.status(400).json({ error: 'layer must be "silver" or "gold".' });
      return;
    }
    if (!tableName) {
      res.status(400).json({ error: 'tableName is required.' });
      return;
    }
    res.json(await readLakehouseTable(layer, tableName, limit));
  } catch (err) {
    res.status(500).json({
      error: err instanceof Error ? err.message : 'Failed to read Delta table.',
    });
  }
});

async function startServer() {
  if (process.env.NODE_ENV !== 'production') {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.resolve(__dirname, 'dist');
    app.use(express.static(distPath));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  const port = Number(process.env.PORT) || 3000;
  app.listen(port, '0.0.0.0', () => {
    console.log(`Bronze Delta Lake Server running on http://0.0.0.0:${port}`);
  });
}

startServer();
