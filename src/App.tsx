import React, { useEffect, useState } from 'react';
import { Database, Play } from 'lucide-react';
import LakehousePanel from './LakehousePanel';
import DashboardPanel from './DashboardPanel';
import PipelinePanel from './PipelinePanel';
import ColumnFlowPanel from './ColumnFlowPanel';
import CustomReportPanel from './CustomReportPanel';
import AskPanel from './AskPanel';

interface RawFileInfo {
  fileName: string;
  sizeBytes: number;
  fileHash: string;
  rowCount: number;
  checkpointed: boolean;
  lastBatchId: string | null;
}

interface DeltaTableFileInfo {
  tableName: string;
  relativePath: string;
  fileType: 'parquet' | 'delta_log';
  sizeBytes: number;
}

interface BronzePreviewPayload {
  table_name: string;
  table_path: string;
  total_table_rows: number;
  updated_at: string;
  columns?: string[];
  rows: Array<Record<string, unknown>>;
}

interface BronzeState {
  rawFiles: RawFileInfo[];
  bronzeTables: string[];
  deltaFiles: DeltaTableFileInfo[];
  preview: BronzePreviewPayload | null;
  pythonCommand: string;
}

export default function App() {
  const [tab, setTab] = useState<'pipeline' | 'questions' | 'dashboard' | 'report' | 'ask' | 'flow' | 'data'>('pipeline');
  const [state, setState] = useState<BronzeState | null>(null);
  const [selectedFile, setSelectedFile] = useState<string>('');
  const [selectedTable, setSelectedTable] = useState<string>('');
  const [loading, setLoading] = useState<boolean>(true);
  const [running, setRunning] = useState<boolean>(false);
  const [readingTable, setReadingTable] = useState<boolean>(false);
  const [feedback, setFeedback] = useState<{
    type: 'ok' | 'info' | 'err';
    text: string;
    command?: string;
    logs?: string;
  } | null>(null);
  const [readError, setReadError] = useState<string | null>(null);

  const loadState = async () => {
    setLoading(true);
    try {
      const res = await fetch('/api/bronze/state');
      const json: BronzeState & { error?: string } = await res.json();
      if (!res.ok) throw new Error(json.error || 'Failed to load Bronze state');
      setState(json);
      if (!selectedFile && json.rawFiles.length > 0) {
        setSelectedFile(json.rawFiles[0].fileName);
      }
      if (!selectedTable && json.bronzeTables.length > 0) {
        setSelectedTable(json.preview?.table_name || json.bronzeTables[0]);
      }
    } catch (err) {
      setFeedback({
        type: 'err',
        text: err instanceof Error ? err.message : 'Unable to reach backend.',
      });
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    loadState();
  }, []);

  const handleRunIngestion = async () => {
    if (!selectedFile.trim()) return;
    setRunning(true);
    setFeedback(null);
    try {
      const res = await fetch('/api/bronze/ingest', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ fileName: selectedFile.trim() }),
      });
      const json = await res.json();
      if (!res.ok) throw new Error(json.error || 'PySpark ingestion failed');
      if (json.state) {
        setState(json.state);
        if (json.state.preview?.table_name) {
          setSelectedTable(json.state.preview.table_name);
        }
      }
      setFeedback({
        type: json.status === 'Ingested' ? 'ok' : 'info',
        text: json.message,
        command: json.command,
        logs: json.logs,
      });
    } catch (err) {
      setFeedback({
        type: 'err',
        text: err instanceof Error ? err.message : 'Ingestion failed',
      });
    } finally {
      setRunning(false);
    }
  };

  const handlePullBronzeTable = async (tableOverride?: string) => {
    const target = (tableOverride ?? selectedTable).trim();
    if (!target) return;
    setReadingTable(true);
    setReadError(null);
    try {
      const res = await fetch('/api/bronze/read', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ tableName: target, limit: 50 }),
      });
      const json = await res.json();
      if (!res.ok) throw new Error(json.error || 'Failed to read Delta table');
      if (json.state) setState(json.state);
      setSelectedTable(target);
    } catch (err) {
      setReadError(err instanceof Error ? err.message : 'Failed to pull Bronze data');
    } finally {
      setReadingTable(false);
    }
  };

  const previewColumns =
    state?.preview && state.preview.rows.length > 0
      ? state.preview.columns ?? Object.keys(state.preview.rows[0])
      : [];

  return (
    <div className="min-h-screen bg-slate-50 text-slate-900">
      <header className="border-b border-slate-200 bg-white px-6 py-4">
        <div className="mx-auto flex max-w-6xl items-center justify-between gap-4">
          <span className="font-display text-base font-bold tracking-tight text-slate-900 whitespace-nowrap">
            Ride-Sharing Lakehouse
          </span>
          <nav className="flex flex-wrap gap-1">
            {(
              [
                ['pipeline', 'Upload & Pipeline'],
                ['questions', 'Analytics'],
                ['dashboard', 'Charts & Report'],
                ['report', 'Custom Report'],
                ['ask', 'Ask AI'],
                ['flow', 'Data Flow'],
              ] as const
            ).map(([id, label]) => (
              <button
                key={id}
                type="button"
                onClick={() => setTab(id)}
                className={`px-3 py-1.5 text-xs font-semibold ${
                  tab === id ? 'bg-blue-700 text-white' : 'text-slate-600 hover:bg-slate-100'
                }`}
              >
                {label}
              </button>
            ))}
          </nav>
        </div>
      </header>

      <main className={`mx-auto px-6 py-8 ${tab === 'flow' ? 'max-w-none' : 'max-w-6xl'}`}>
        <div className={tab === 'pipeline' ? '' : 'hidden'}>
          <PipelinePanel />
        </div>
        <div className={tab === 'questions' ? '' : 'hidden'}>
          <LakehousePanel view="questions" />
        </div>
        <div className={tab === 'dashboard' ? '' : 'hidden'}>
          <DashboardPanel />
        </div>
        {tab === 'report' && <CustomReportPanel />}
        {/* kept mounted (just hidden) so the conversation survives switching tabs */}
        <div className={tab === 'ask' ? '' : 'hidden'}>
          <AskPanel />
        </div>
        {/* mounted only while open: the diagram measures its layout when it loads */}
        {tab === 'flow' && <ColumnFlowPanel />}
        <div className={`space-y-6 ${tab === 'data' ? '' : 'hidden'}`}>
        {/* Source Selection & Run Button */}
        <section className="border border-slate-200 bg-white p-6">
          <h1 className="font-display text-lg font-semibold text-slate-900">
            Ingest Raw File to Bronze Delta Lake (.parquet + _delta_log)
          </h1>
          <p className="mt-1 text-sm text-slate-600">
            Runs <span className="font-mono text-slate-800">pipelines/m1_raw_to_bronze.py</span> via PySpark on{' '}
            <span className="font-mono text-slate-800">data/raw/&lt;file_name&gt;</span> and writes Delta Parquet files into{' '}
            <span className="font-mono text-slate-800">data/bronze_delta/</span>.
          </p>

          <div className="mt-5 flex flex-col gap-3 sm:flex-row sm:items-end">
            <div className="flex-1">
              <label
                htmlFor="raw-file-select"
                className="mb-1.5 block text-xs font-medium text-slate-700"
              >
                Source Path (<span className="font-mono">data/raw/&lt;file_name&gt;</span>)
              </label>
              <div className="flex items-center border border-slate-300 bg-white focus-within:border-blue-600">
                <span className="border-r border-slate-200 bg-slate-50 px-3 py-2 font-mono text-xs text-slate-500 select-none">
                  data/raw/
                </span>
                <input
                  id="raw-file-select"
                  list="raw-files-list"
                  type="text"
                  value={selectedFile}
                  onChange={(e) => setSelectedFile(e.target.value)}
                  placeholder="e.g. New folder/NYC/yellow_tripdata_2026-01.parquet"
                  className="w-full px-3 py-2 font-mono text-xs text-slate-900 focus:outline-none"
                />
                <datalist id="raw-files-list">
                  {state?.rawFiles.map((f) => (
                    <option key={f.fileName} value={f.fileName} />
                  ))}
                </datalist>
              </div>
            </div>

            <button
              type="button"
              disabled={running || loading || !selectedFile.trim()}
              onClick={handleRunIngestion}
              className="inline-flex items-center justify-center gap-2 whitespace-nowrap shrink-0 rounded-md bg-blue-700 px-5 py-2.5 text-xs font-semibold text-white hover:bg-blue-800 disabled:opacity-50"
            >
              <Play className="h-3.5 w-3.5" />
              {running ? 'Running PySpark...' : 'Run Ingestion to Bronze'}
            </button>
          </div>

          {state && state.rawFiles.length > 0 && (
            <div className="mt-4 flex flex-wrap items-center gap-2 text-xs">
              <span className="text-slate-500">Files in data/raw/:</span>
              {state.rawFiles.map((f) => {
                const active = selectedFile === f.fileName;
                return (
                  <button
                    key={f.fileName}
                    type="button"
                    onClick={() => setSelectedFile(f.fileName)}
                    className={`rounded border px-2.5 py-1 font-mono text-[11px] transition-colors ${
                      active
                        ? 'border-blue-700 bg-blue-50 text-blue-800'
                        : 'border-slate-200 bg-slate-50 text-slate-700 hover:bg-slate-100'
                    }`}
                  >
                    {f.fileName} · {f.checkpointed ? `Ingested (${f.lastBatchId})` : 'Pending'}
                  </button>
                );
              })}
            </div>
          )}

          {feedback && (
            <div
              className={`mt-4 border px-4 py-3 text-xs ${
                feedback.type === 'err'
                  ? 'border-red-300 bg-red-50 text-red-900'
                  : feedback.type === 'ok'
                    ? 'border-emerald-300 bg-emerald-50 text-emerald-900'
                    : 'border-blue-200 bg-blue-50 text-blue-900'
              }`}
            >
              <div className="font-medium whitespace-pre-wrap">{feedback.text}</div>
              {feedback.command && (
                <div className="mt-2 font-mono text-[11px] opacity-85">
                  Executed: {feedback.command}
                </div>
              )}
              {feedback.logs && (
                <pre className="mt-2 max-h-40 overflow-auto border border-slate-300/60 bg-slate-950 p-2.5 font-mono text-[11px] text-slate-200">
                  {feedback.logs}
                </pre>
              )}
            </div>
          )}
        </section>

        {/* Pull & Show Saved Bronze Delta Table */}
        <section className="border border-slate-200 bg-white p-6">
          <div className="flex flex-col justify-between gap-4 border-b border-slate-200 pb-4 sm:flex-row sm:items-end">
            <div>
              <h2 className="font-display text-base font-semibold text-slate-900">
                Pull &amp; Show Bronze Delta Table
              </h2>
              <p className="mt-0.5 text-xs text-slate-500">
                Reads saved <span className="font-mono">.parquet</span> + <span className="font-mono">_delta_log</span> directly via{' '}
                <span className="font-mono">pipelines/read_bronze.py</span>
              </p>
            </div>

            <div className="flex flex-wrap items-center gap-2.5">
              <select
                aria-label="Select Bronze Delta Table"
                value={selectedTable}
                onChange={(e) => setSelectedTable(e.target.value)}
                disabled={!state || state.bronzeTables.length === 0}
                className="rounded-md border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-slate-900 focus:border-blue-600 focus:outline-none disabled:bg-slate-100"
              >
                {!state || state.bronzeTables.length === 0 ? (
                  <option value="">No Bronze tables yet</option>
                ) : (
                  state.bronzeTables.map((tbl) => (
                    <option key={tbl} value={tbl}>
                      data/bronze_delta/{tbl}
                    </option>
                  ))
                )}
              </select>

              <button
                type="button"
                disabled={readingTable || !selectedTable}
                onClick={() => handlePullBronzeTable()}
                className="inline-flex items-center gap-1.5 whitespace-nowrap shrink-0 rounded-md border border-slate-300 bg-white px-4 py-2 text-xs font-semibold text-slate-800 hover:bg-slate-50 disabled:opacity-50"
              >
                <Database className="h-3.5 w-3.5 text-blue-700" />
                {readingTable ? 'Reading Parquet...' : 'Pull Bronze Data'}
              </button>
            </div>
          </div>

          {readError && (
            <div className="mt-4 border border-red-300 bg-red-50 px-4 py-2.5 text-xs text-red-900">
              {readError}
            </div>
          )}

          {state?.preview && (
            <div className="mt-4 flex flex-wrap items-center justify-between gap-2 text-xs text-slate-600">
              <span className="font-mono">
                Showing: <strong className="text-slate-900">{state.preview.table_path}</strong>
              </span>
              <span className="font-mono font-semibold text-slate-800 tabular-nums">
                Total table rows: {state.preview.total_table_rows.toLocaleString()}
              </span>
            </div>
          )}

          {!state?.preview || state.preview.rows.length === 0 ? (
            <div className="mt-4 border border-dashed border-slate-200 bg-slate-50 p-6 text-center text-xs text-slate-500">
              No Bronze Parquet rows loaded yet. Ingest a file above or select an existing table and click <strong>Pull Bronze Data</strong>.
            </div>
          ) : (
            <div className="mt-4 overflow-x-auto">
              <table className="w-full border-collapse text-left text-xs">
                <thead>
                  <tr className="border-b border-slate-200 text-slate-500">
                    {previewColumns.map((col) => (
                      <th key={col} className="py-2 pr-3 font-mono text-[11px] font-medium whitespace-nowrap">
                        {col}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {state.preview.rows.map((row, idx) => (
                    <tr key={idx} className="hover:bg-slate-50">
                      {previewColumns.map((col) => (
                        <td
                          key={col}
                          className="py-2 pr-3 font-mono text-[11px] text-slate-800 whitespace-nowrap tabular-nums"
                        >
                          {String(row[col] ?? '')}
                        </td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>

        {/* Milestone 2: run Silver / Gold pipelines and browse their tables */}
        <LakehousePanel view="build" />
        <LakehousePanel view="tables" />

        {/* Delta Lake Files Created on Disk (.parquet + _delta_log) */}
        <section className="border border-slate-200 bg-white p-6">
          <div className="mb-4 flex flex-wrap items-center justify-between gap-2">
            <div>
              <h2 className="font-display text-base font-semibold text-slate-900">
                Delta Lake Files on Disk (data/bronze_delta/)
              </h2>
              <p className="mt-0.5 text-xs text-slate-500">
                Real Snappy <span className="font-mono">.parquet</span> data files and <span className="font-mono">_delta_log/*.json</span> transaction commits
              </p>
            </div>
            <span className="font-mono text-xs font-semibold text-slate-700 tabular-nums">
              {state?.deltaFiles.length ?? 0} Delta files
            </span>
          </div>

          {loading ? (
            <div className="h-24 animate-pulse bg-slate-100" />
          ) : !state || state.deltaFiles.length === 0 ? (
            <div className="border border-dashed border-slate-200 bg-slate-50 p-6 text-center text-xs text-slate-500">
              No Delta Lake files written yet. Run ingestion on a file above to generate <span className="font-mono">.parquet</span> and <span className="font-mono">_delta_log/</span> files.
            </div>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full border-collapse text-left text-xs">
                <thead>
                  <tr className="border-b border-slate-200 text-slate-500">
                    <th className="py-2 pr-3 font-medium">Table</th>
                    <th className="py-2 pr-3 font-medium">Type</th>
                    <th className="py-2 pr-3 font-medium">File Path</th>
                    <th className="py-2 font-medium text-right">Size</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {state.deltaFiles.map((df) => (
                    <tr key={df.relativePath} className="hover:bg-slate-50">
                      <td className="py-2 pr-3 font-mono font-medium text-slate-900">
                        {df.tableName}
                      </td>
                      <td className="py-2 pr-3 font-mono text-[11px]">
                        <span
                          className={
                            df.fileType === 'parquet'
                              ? 'font-semibold text-blue-700'
                              : 'text-emerald-700'
                          }
                        >
                          {df.fileType === 'parquet' ? 'Parquet Data' : 'Delta Log'}
                        </span>
                      </td>
                      <td className="py-2 pr-3 font-mono text-[11px] text-slate-700">
                        {df.relativePath}
                      </td>
                      <td className="py-2 text-right font-mono text-slate-700 tabular-nums">
                        {df.sizeBytes.toLocaleString()} B
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
        </div>
      </main>
    </div>
  );
}
