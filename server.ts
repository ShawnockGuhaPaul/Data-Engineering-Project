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
  isLayer,
  isStep,
  readLakehouseTable,
  runLakehouseSteps,
} from './server/lakehousePipeline.ts';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
app.use(express.json({ limit: '5mb' }));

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
    const results = await runLakehouseSteps(steps);
    res.json({ results, state: getLakehouseState() });
  } catch (err) {
    const message = err instanceof Error ? err.message : 'Lakehouse job failed.';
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
