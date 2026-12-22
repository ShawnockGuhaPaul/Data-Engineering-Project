import React, { useEffect, useState } from 'react';
import { Database, Play } from 'lucide-react';

type Layer = 'silver' | 'gold';
type Step = 'silver' | 'gold' | 'questions';

interface LakehouseState {
  silverTables: string[];
  goldTables: string[];
  busy: boolean;
}

interface StepResult {
  step: Step;
  label: string;
  command: string;
  durationSeconds: number;
  summary: Array<Record<string, unknown>>;
  logs: string;
}

interface TablePayload {
  layer: Layer;
  table_name: string;
  table_path: string;
  total_table_rows: number;
  columns: string[];
  rows: Array<Record<string, unknown>>;
}

interface QuestionAnswer {
  id: string;
  tab: string;
  title: string;
  note: string;
  columns: string[];
  rows: Array<Record<string, unknown>>;
}

function formatCell(value: unknown): string {
  if (value === null || value === undefined) return '';
  if (typeof value === 'number') return value.toLocaleString(undefined, { maximumFractionDigits: 4 });
  return typeof value === 'object' ? JSON.stringify(value) : String(value);
}

export default function LakehousePanel() {
  const [state, setState] = useState<LakehouseState | null>(null);
  const [runningLabel, setRunningLabel] = useState<string | null>(null);
  const [results, setResults] = useState<StepResult[]>([]);
  const [runError, setRunError] = useState<string | null>(null);

  const [answers, setAnswers] = useState<QuestionAnswer[]>([]);
  const [activeQuestion, setActiveQuestion] = useState<string>('Q1');
  const [answersRunning, setAnswersRunning] = useState<boolean>(false);
  const [answersError, setAnswersError] = useState<string | null>(null);
  const [answersSeconds, setAnswersSeconds] = useState<number | null>(null);

  const [layer, setLayer] = useState<Layer>('gold');
  const [selectedTable, setSelectedTable] = useState<string>('');
  const [reading, setReading] = useState<boolean>(false);
  const [readError, setReadError] = useState<string | null>(null);
  const [preview, setPreview] = useState<TablePayload | null>(null);

  const tables = state ? (layer === 'silver' ? state.silverTables : state.goldTables) : [];

  const loadState = async () => {
    try {
      const res = await fetch('/api/lakehouse/state');
      const json: LakehouseState = await res.json();
      setState(json);
    } catch {
      // backend unreachable; the Bronze section already reports this
    }
  };

  useEffect(() => {
    loadState();
  }, []);

  useEffect(() => {
    // keep the table dropdown valid when the layer or the table list changes
    if (!tables.includes(selectedTable)) setSelectedTable(tables[0] ?? '');
  }, [layer, state]);

  const handleRun = async (steps: Step[], label: string) => {
    setRunningLabel(label);
    setRunError(null);
    setResults([]);
    try {
      const res = await fetch('/api/lakehouse/run', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ steps }),
      });
      const json = await res.json();
      if (!res.ok) throw new Error(json.error || 'Lakehouse job failed');
      setResults(json.results);
      if (json.state) setState(json.state);
    } catch (err) {
      setRunError(err instanceof Error ? err.message : 'Lakehouse job failed');
      loadState();
    } finally {
      setRunningLabel(null);
    }
  };

  const handleShowAnswers = async () => {
    setAnswersRunning(true);
    setAnswersError(null);
    try {
      const res = await fetch('/api/lakehouse/run', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ steps: ['questions'] }),
      });
      const json = await res.json();
      if (!res.ok) throw new Error(json.error || 'Failed to run the Q1–Q6 queries');
      const result: StepResult | undefined = json.results?.[0];
      const list = (result?.summary ?? []) as unknown as QuestionAnswer[];
      if (list.length === 0) throw new Error('The query job returned no answers.');
      setAnswers(list);
      setAnswersSeconds(result?.durationSeconds ?? null);
      setActiveQuestion((cur) => (list.some((a) => a.id === cur) ? cur : list[0].id));
      if (json.state) setState(json.state);
    } catch (err) {
      setAnswersError(err instanceof Error ? err.message : 'Failed to run the Q1–Q6 queries');
      loadState();
    } finally {
      setAnswersRunning(false);
    }
  };

  const handlePull = async () => {
    if (!selectedTable) return;
    setReading(true);
    setReadError(null);
    try {
      const res = await fetch('/api/lakehouse/read', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ layer, tableName: selectedTable, limit: 50 }),
      });
      const json = await res.json();
      if (!res.ok) throw new Error(json.error || 'Failed to read Delta table');
      setPreview(json.preview);
    } catch (err) {
      setReadError(err instanceof Error ? err.message : 'Failed to read table');
    } finally {
      setReading(false);
    }
  };

  const busy = runningLabel !== null || answersRunning || Boolean(state?.busy);
  const activeAnswer = answers.find((a) => a.id === activeQuestion);

  const runButton = (steps: Step[], label: string, idle: string, primary = false) => (
    <button
      type="button"
      disabled={busy}
      onClick={() => handleRun(steps, label)}
      className={
        primary
          ? 'inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md bg-blue-700 px-5 py-2.5 text-xs font-semibold text-white hover:bg-blue-800 disabled:opacity-50'
          : 'inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md border border-slate-300 bg-white px-4 py-2.5 text-xs font-semibold text-slate-800 hover:bg-slate-50 disabled:opacity-50'
      }
    >
      <Play className="h-3.5 w-3.5" />
      {runningLabel === label ? 'Running PySpark...' : idle}
    </button>
  );

  return (
    <>
      {/* Run Silver / Gold pipelines */}
      <section className="border border-slate-200 bg-white p-6">
        <h2 className="font-display text-lg font-semibold text-slate-900">
          Build Silver &amp; Gold (Milestone 2)
        </h2>
        <p className="mt-1 text-sm text-slate-600">
          Runs <span className="font-mono text-slate-800">pipelines/m2_bronze_to_silver.py</span> and{' '}
          <span className="font-mono text-slate-800">pipelines/m2_silver_to_gold.py</span> on the Bronze tables above.
          Reruns are idempotent. Rejected rows land in <span className="font-mono text-slate-800">silver.slv_quarantine</span>.
        </p>

        <div className="mt-5 flex flex-wrap items-center gap-3">
          {runButton(['silver'], 'silver', 'Run Bronze → Silver')}
          {runButton(['gold'], 'gold', 'Run Silver → Gold')}
          {runButton(['silver', 'gold'], 'both', 'Run Silver + Gold', true)}
        </div>
        {busy && (
          <p className="mt-3 text-xs text-slate-500">
            A Spark job is running. This can take a minute or more; the buttons re-enable when it finishes.
          </p>
        )}

        {runError && (
          <div className="mt-4 border border-red-300 bg-red-50 px-4 py-3 text-xs text-red-900">
            <pre className="whitespace-pre-wrap font-mono text-[11px]">{runError}</pre>
          </div>
        )}

        {results.map((r) => (
          <div key={r.step} className="mt-4 border border-emerald-300 bg-emerald-50 px-4 py-3 text-xs text-emerald-900">
            <div className="font-medium">
              {r.label} completed in {r.durationSeconds}s
            </div>
            <div className="mt-1 font-mono text-[11px] opacity-85">Executed: {r.command}</div>
            {r.step !== 'questions' && r.summary.length > 0 && (
              <ul className="mt-2 space-y-0.5 font-mono text-[11px]">
                {r.summary.map((s, i) => (
                  <li key={i}>
                    {Object.entries(s)
                      .map(([k, v]) => `${k}: ${String(v)}`)
                      .join('  ·  ')}
                  </li>
                ))}
              </ul>
            )}
            {r.logs && (
              <pre className="mt-2 max-h-72 overflow-auto border border-slate-300/60 bg-slate-950 p-2.5 font-mono text-[11px] text-slate-200">
                {r.logs}
              </pre>
            )}
          </div>
        ))}
      </section>

      {/* Business question answers: one tab per question */}
      <section className="border border-slate-200 bg-white p-6">
        <div className="flex flex-col justify-between gap-4 border-b border-slate-200 pb-4 sm:flex-row sm:items-end">
          <div>
            <h2 className="font-display text-lg font-semibold text-slate-900">Business Question Answers (Q1–Q6)</h2>
            <p className="mt-0.5 text-xs text-slate-500">
              Queries the Gold tables via <span className="font-mono">pipelines/m2_answer_questions.py</span>. Build
              Gold first.
            </p>
          </div>
          <button
            type="button"
            disabled={busy}
            onClick={handleShowAnswers}
            className="inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md bg-blue-700 px-5 py-2.5 text-xs font-semibold text-white hover:bg-blue-800 disabled:opacity-50"
          >
            <Play className="h-3.5 w-3.5" />
            {answersRunning ? 'Running PySpark...' : answers.length > 0 ? 'Refresh Answers' : 'Show Q1–Q6 Answers'}
          </button>
        </div>

        {answersError && (
          <div className="mt-4 border border-red-300 bg-red-50 px-4 py-3 text-xs text-red-900">
            <pre className="whitespace-pre-wrap font-mono text-[11px]">{answersError}</pre>
          </div>
        )}

        {answers.length === 0 ? (
          <div className="mt-4 border border-dashed border-slate-200 bg-slate-50 p-6 text-center text-xs text-slate-500">
            {answersRunning
              ? 'Running the six queries. This can take a minute...'
              : 'Click Show Q1–Q6 Answers to run the six queries against Gold.'}
          </div>
        ) : (
          <>
            <div role="tablist" aria-label="Business questions" className="mt-4 flex flex-wrap gap-1 border-b border-slate-200">
              {answers.map((a) => (
                <button
                  key={a.id}
                  type="button"
                  role="tab"
                  aria-selected={a.id === activeQuestion}
                  onClick={() => setActiveQuestion(a.id)}
                  className={
                    a.id === activeQuestion
                      ? '-mb-px border border-b-white border-slate-200 bg-white px-4 py-2 text-xs font-semibold text-blue-700'
                      : 'px-4 py-2 text-xs font-medium text-slate-600 hover:text-slate-900'
                  }
                >
                  {a.tab}
                </button>
              ))}
            </div>

            {activeAnswer && (
              <div role="tabpanel" className="mt-4">
                <h3 className="font-display text-sm font-semibold text-slate-900">
                  {activeAnswer.id}. {activeAnswer.title}
                </h3>
                <p className="mt-1 text-xs text-slate-600">{activeAnswer.note}</p>
                <p className="mt-1 font-mono text-[11px] text-slate-500">
                  {activeAnswer.rows.length.toLocaleString()} rows shown
                  {answersSeconds !== null ? ` · queries ran in ${answersSeconds}s` : ''}
                </p>

                {activeAnswer.rows.length === 0 ? (
                  <div className="mt-3 border border-dashed border-slate-200 bg-slate-50 p-6 text-center text-xs text-slate-500">
                    No rows. The Gold tables this question reads are empty. Build Gold from data that covers it.
                  </div>
                ) : (
                  <div className="mt-3 overflow-x-auto">
                    <table className="w-full border-collapse text-left text-xs">
                      <thead>
                        <tr className="border-b border-slate-200 text-slate-500">
                          {activeAnswer.columns.map((col) => (
                            <th key={col} className="py-2 pr-4 font-mono text-[11px] font-medium whitespace-nowrap">
                              {col}
                            </th>
                          ))}
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-slate-100">
                        {activeAnswer.rows.map((row, idx) => (
                          <tr key={idx} className="hover:bg-slate-50">
                            {activeAnswer.columns.map((col) => (
                              <td
                                key={col}
                                className="py-2 pr-4 font-mono text-[11px] text-slate-800 whitespace-nowrap tabular-nums"
                              >
                                {formatCell(row[col])}
                              </td>
                            ))}
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>
            )}
          </>
        )}
      </section>

      {/* Browse Silver / Gold tables */}
      <section className="border border-slate-200 bg-white p-6">
        <div className="flex flex-col justify-between gap-4 border-b border-slate-200 pb-4 sm:flex-row sm:items-end">
          <div>
            <h2 className="font-display text-base font-semibold text-slate-900">Pull &amp; Show Silver / Gold Table</h2>
            <p className="mt-0.5 text-xs text-slate-500">
              Reads the Delta table directly via <span className="font-mono">pipelines/read_table.py</span>
            </p>
          </div>

          <div className="flex flex-wrap items-center gap-2.5">
            <select
              aria-label="Select layer"
              value={layer}
              onChange={(e) => setLayer(e.target.value as Layer)}
              className="rounded-md border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-slate-900 focus:border-blue-600 focus:outline-none"
            >
              <option value="silver">silver</option>
              <option value="gold">gold</option>
            </select>
            <select
              aria-label="Select table"
              value={selectedTable}
              onChange={(e) => setSelectedTable(e.target.value)}
              disabled={tables.length === 0}
              className="rounded-md border border-slate-300 bg-white px-3 py-2 font-mono text-xs text-slate-900 focus:border-blue-600 focus:outline-none disabled:bg-slate-100"
            >
              {tables.length === 0 ? (
                <option value="">No {layer} tables yet</option>
              ) : (
                tables.map((t) => (
                  <option key={t} value={t}>
                    data/{layer}_delta/{t}
                  </option>
                ))
              )}
            </select>
            <button
              type="button"
              disabled={reading || !selectedTable}
              onClick={handlePull}
              className="inline-flex items-center gap-1.5 whitespace-nowrap rounded-md border border-slate-300 bg-white px-4 py-2 text-xs font-semibold text-slate-800 hover:bg-slate-50 disabled:opacity-50"
            >
              <Database className="h-3.5 w-3.5 text-blue-700" />
              {reading ? 'Reading Delta...' : 'Pull Table'}
            </button>
          </div>
        </div>

        {readError && (
          <div className="mt-4 border border-red-300 bg-red-50 px-4 py-2.5 text-xs text-red-900">
            <pre className="whitespace-pre-wrap font-mono text-[11px]">{readError}</pre>
          </div>
        )}

        {preview && (
          <div className="mt-4 flex flex-wrap items-center justify-between gap-2 text-xs text-slate-600">
            <span className="font-mono">
              Showing: <strong className="text-slate-900">{preview.table_path}</strong>
            </span>
            <span className="font-mono font-semibold text-slate-800 tabular-nums">
              Total table rows: {preview.total_table_rows.toLocaleString()}
            </span>
          </div>
        )}

        {!preview || preview.rows.length === 0 ? (
          <div className="mt-4 border border-dashed border-slate-200 bg-slate-50 p-6 text-center text-xs text-slate-500">
            {preview
              ? 'This table has no rows.'
              : 'Build Silver and Gold above, then pick a table and click Pull Table.'}
          </div>
        ) : (
          <div className="mt-4 overflow-x-auto">
            <table className="w-full border-collapse text-left text-xs">
              <thead>
                <tr className="border-b border-slate-200 text-slate-500">
                  {preview.columns.map((col) => (
                    <th key={col} className="py-2 pr-3 font-mono text-[11px] font-medium whitespace-nowrap">
                      {col}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {preview.rows.map((row, idx) => (
                  <tr key={idx} className="hover:bg-slate-50">
                    {preview.columns.map((col) => (
                      <td
                        key={col}
                        className="py-2 pr-3 font-mono text-[11px] text-slate-800 whitespace-nowrap tabular-nums"
                      >
                        {formatCell(row[col])}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </>
  );
}
