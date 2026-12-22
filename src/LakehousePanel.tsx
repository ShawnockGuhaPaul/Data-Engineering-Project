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

type ColumnKind = 'lookup' | 'gold' | 'calc';

interface ColumnDoc {
  column: string;
  kind: ColumnKind;
  how: string;
}

interface QuestionAnswer {
  id: string;
  tab: string;
  title: string;
  note: string;
  /** when set, the rows are shown as separate tables, one per distinct value of this column */
  group_by?: string | null;
  group_labels?: Record<string, string>;
  /** the script returns at most this many rows per table */
  row_limit?: number;
  /** real number of rows in Gold per table (keyed by group value, or "all") */
  totals?: Record<string, number>;
  columns: string[];
  docs?: ColumnDoc[];
  rows: Array<Record<string, unknown>>;
}

const KIND_LABEL: Record<ColumnKind, string> = {
  lookup: 'dimension lookup',
  gold: 'Gold column',
  calc: 'calculated',
};
const KIND_STYLE: Record<ColumnKind, string> = {
  lookup: 'bg-violet-100 text-violet-800',
  gold: 'bg-slate-100 text-slate-700',
  calc: 'bg-amber-100 text-amber-800',
};

function answerGroups(a: QuestionAnswer): Array<{ key: string; label: string | null; rows: QuestionAnswer['rows'] }> {
  if (!a.group_by) return [{ key: 'all', label: null, rows: a.rows }];
  const groups = new Map<string, QuestionAnswer['rows']>();
  for (const row of a.rows) {
    const key = String(row[a.group_by] ?? '');
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key)!.push(row);
  }
  // show the groups in the order the labels are listed (e.g. NYC before Porto)
  const order = Object.keys(a.group_labels ?? {});
  const rank = (k: string) => (order.includes(k) ? order.indexOf(k) : order.length);
  return [...groups.entries()]
    .sort((x, y) => rank(x[0]) - rank(y[0]))
    .map(([key, rows]) => ({ key, label: a.group_labels?.[key] ?? key, rows }));
}

// The PDF keeps the first rows of each table (the screen shows up to 500) so the report stays readable.
const PDF_ROWS = 40;

const escapeHtml = (s: string) =>
  s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');

export type { QuestionAnswer };
export function buildReportHtml(answers: QuestionAnswer[], generatedAt: string, source: 'local' | 'bigquery' | 'databricks' = 'local'): string {
  const section = (a: QuestionAnswer) => {
    const kinds = new Map((a.docs ?? []).map((d) => [d.column, d.kind]));
    const tables = answerGroups(a)
      .map((g) => {
        const total = a.totals?.[g.key] ?? g.rows.length;
        const shown = g.rows.slice(0, PDF_ROWS);
        const head = a.columns
          .map((c) => {
            const k = kinds.get(c);
            return `<th>${escapeHtml(c)}${k ? `<small>${KIND_LABEL[k]}</small>` : ''}</th>`;
          })
          .join('');
        const body = shown
          .map((r) => `<tr>${a.columns.map((c) => `<td>${escapeHtml(formatCell(r[c]))}</td>`).join('')}</tr>`)
          .join('');
        return `${g.label ? `<h3>${escapeHtml(g.label)}</h3>` : ''}
          <p class="meta">Showing ${shown.length.toLocaleString()} of ${total.toLocaleString()} rows in Gold</p>
          <table><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table>`;
      })
      .join('');
    const docs = (a.docs ?? [])
      .map(
        (d) =>
          `<tr><td class="col">${escapeHtml(d.column)}</td><td class="kind">${escapeHtml(KIND_LABEL[d.kind])}</td><td>${escapeHtml(d.how)}</td></tr>`
      )
      .join('');
    return `<section><h2>${escapeHtml(a.title)}</h2><p>${escapeHtml(a.note)}</p>${tables}
      <h3>How each column is obtained or calculated</h3><table class="docs"><tbody>${docs}</tbody></table></section>`;
  };

  return `<!doctype html><html><head><meta charset="utf-8"><title>Ride-sharing analytics: business analytics</title>
<style>
@page { size: A4 landscape; margin: 12mm; }
body { font: 10px/1.4 Arial, Helvetica, sans-serif; color: #1d1d1b; }
h1 { font-size: 20px; margin: 0 0 4px; } h2 { font-size: 15px; margin: 0 0 4px; } h3 { font-size: 11px; margin: 14px 0 3px; }
p { margin: 3px 0; } .meta { color: #666; font-size: 9px; }
section { page-break-before: always; } section.cover { page-break-before: auto; }
table { border-collapse: collapse; width: 100%; margin-top: 4px; }
thead { display: table-header-group; } tr { page-break-inside: avoid; }
th, td { border-bottom: 1px solid #ddd; padding: 3px 6px 3px 0; text-align: left; vertical-align: top; }
th { font-family: Consolas, monospace; font-size: 9px; border-bottom: 1px solid #888; }
th small { display: block; font: 8px Arial; color: #8a5a00; font-weight: normal; }
td { font-family: Consolas, monospace; font-size: 9px; white-space: nowrap; }
table.docs td { font-family: Arial, sans-serif; white-space: normal; font-size: 9px; }
table.docs td.col { font-family: Consolas, monospace; font-weight: bold; width: 17%; word-break: break-all; }
table.docs td.kind { width: 11%; color: #555; }
</style></head><body>
<section class="cover">
<h1>Ride-sharing analytics lakehouse</h1>
<p><strong>Business analytics</strong></p>
<p class="meta">Generated ${escapeHtml(generatedAt)} from ${source === 'bigquery' ? 'the BigQuery gold views (gold.q1 to gold.q6)' : source === 'databricks' ? 'the Databricks Gold tables (workspace.lakehouse)' : 'the local Gold layer (data/gold_delta)'}.</p>
<h3>How to read this report</h3>
<p>Each question has its result tables followed by a note explaining every column.</p>
<p><strong>Gold column</strong>: read as stored in the Gold table named in the note. <strong>Dimension lookup</strong>: a readable name taken from a dimension table.
<strong>Calculated</strong>: worked out by the query from the Gold columns.</p>
<p>Each table shows its first ${PDF_ROWS} rows (most important first) out of the number of rows held in Gold, which is stated above the table.
The application screen shows up to ${answers[0]?.row_limit ?? 500} rows per table.</p>
<p>Limits of the data: NYC files have no driver or vehicle IDs, so utilisation is per vehicle only for Porto taxis; Porto has no fare or driver pay data;
the unmatched request rate is a proxy; Porto (2013-14) and New York (2026) do not overlap in time.</p>
</section>
${answers.map(section).join('')}
</body></html>`;
}

function formatCell(value: unknown): string {
  if (value === null || value === undefined) return '';
  if (typeof value === 'number') return value.toLocaleString(undefined, { maximumFractionDigits: 4 });
  return typeof value === 'object' ? JSON.stringify(value) : String(value);
}

export type PanelView = 'build' | 'questions' | 'tables';

type AnswerSet = { answers: QuestionAnswer[]; at: string; seconds: number | null };
const NO_ANSWERS: AnswerSet = { answers: [], at: '', seconds: null };

export default function LakehousePanel({ view }: { view: PanelView }) {
  const [state, setState] = useState<LakehouseState | null>(null);
  const [runningLabel, setRunningLabel] = useState<string | null>(null);
  const [results, setResults] = useState<StepResult[]>([]);
  const [runError, setRunError] = useState<string | null>(null);

  // each source (local / BigQuery) keeps its own answers, so switching tabs never shows the other one's data
  const [answerSets, setAnswerSets] = useState<Record<'local' | 'bigquery' | 'databricks', AnswerSet>>({
    local: NO_ANSWERS,
    bigquery: NO_ANSWERS,
    databricks: NO_ANSWERS,
  });
  const [activeQuestion, setActiveQuestion] = useState<string>('Q1');
  const [answersRunning, setAnswersRunning] = useState<boolean>(false);
  const [answersError, setAnswersError] = useState<string | null>(null);
  // where the answers are read from: the local Delta Gold layer (PySpark) or the BigQuery gold.q1..q6 views
  const [answerSource, setAnswerSource] = useState<'local' | 'bigquery' | 'databricks'>('databricks');
  const { answers, at: answersAt, seconds: answersSeconds } = answerSets[answerSource];
  const answersFrom = answerSource;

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
    const src = answerSource;
    setAnswersRunning(true);
    setAnswersError(null);
    try {
      const res = await fetch('/api/lakehouse/run', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ steps: ['questions'], source: src }),
      });
      const json = await res.json();
      if (!res.ok) throw new Error(json.error || 'Failed to run the analytics queries');
      const result: StepResult | undefined = json.results?.[0];
      const list = (result?.summary ?? []) as unknown as QuestionAnswer[];
      if (list.length === 0) throw new Error('The query job returned no answers.');
      setAnswerSets((prev) => ({
        ...prev,
        [src]: { answers: list, at: new Date().toLocaleString(), seconds: result?.durationSeconds ?? null },
      }));
      setActiveQuestion((cur) => (list.some((a) => a.id === cur) ? cur : list[0].id));
      if (json.state) setState(json.state);
    } catch (err) {
      setAnswersError(err instanceof Error ? err.message : 'Failed to run the analytics queries');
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
      {view === 'build' && <section className="border border-slate-200 bg-white p-6">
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
      </section>}

      {/* Business question answers: one tab per question */}
      {view === 'questions' && <section className="border border-slate-200 bg-white p-6">
        <div className="flex flex-col justify-between gap-4 border-b border-slate-200 pb-4 sm:flex-row sm:items-end">
          <div>
            <h2 className="font-display text-lg font-semibold text-slate-900">Business Analytics</h2>
            {/* <p className="mt-0.5 text-xs text-slate-500">
              Runs the six queries on the Gold tables in Databricks (<span className="font-mono">workspace.lakehouse</span>) via{' '}
              <span className="font-mono">pipelines/dbx_answer_questions.py</span> (needs{' '}
              <span className="font-mono">DATABRICKS_HOST</span> and <span className="font-mono">DATABRICKS_TOKEN</span> in{' '}
              <span className="font-mono">.env</span>, and a finished Databricks run).
            </p> */}
          </div>
          <div className="flex flex-wrap items-center gap-2.5">
            <button
              type="button"
              disabled={busy}
              onClick={handleShowAnswers}
              className="inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md bg-blue-700 px-5 py-2.5 text-xs font-semibold text-white hover:bg-blue-800 disabled:opacity-50"
            >
              <Play className="h-3.5 w-3.5" />
              {answersRunning
                ? answerSource === 'bigquery'
                  ? 'Querying BigQuery...'
                  : answerSource === 'databricks'
                    ? 'Querying Databricks...'
                    : 'Running PySpark...'
                : answers.length > 0
                  ? 'Refresh'
                  : 'Analyze'}
            </button>
          </div>
        </div>

        <div role="tablist" aria-label="Where the answers come from" className="mt-4 flex gap-1 border-b border-slate-200">
          {(
            [
              ['databricks', 'Databricks'],
            ] as const
          ).map(([value, label]) => (
            <button
              key={value}
              type="button"
              role="tab"
              aria-selected={answerSource === value}
              disabled={busy}
              onClick={() => setAnswerSource(value)}
              className={`-mb-px px-5 py-2.5 text-sm font-semibold disabled:opacity-50 ${
                answerSource === value ? 'border-b-2 border-blue-700 text-blue-700' : 'text-slate-600 hover:text-slate-900'
              }`}
            >
              {label}
            </button>
          ))}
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
              : `Click Analyze to run the six queries against ${
                  answerSource === 'bigquery' ? 'BigQuery' : answerSource === 'databricks' ? 'Databricks' : 'the local Gold layer'
                }.`}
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
                  {a.tab.replace(/^Q\d\s+/, '')}
                </button>
              ))}
            </div>

            {activeAnswer && (
              <div role="tabpanel" className="mt-4">
                <h3 className="font-display text-sm font-semibold text-slate-900">
                  {activeAnswer.title}
                </h3>
                <p className="mt-1 text-xs text-slate-600">{activeAnswer.note}</p>
                <p className="mt-1 font-mono text-[11px] text-slate-500">
                  Scroll inside a table to see all fetched rows
                  {` · source: ${answersFrom === 'bigquery' ? 'BigQuery (gold views)' : answersFrom === 'databricks' ? 'Databricks (Gold tables)' : 'local Delta Gold'}`}
                  {answersSeconds !== null ? ` · queries ran in ${answersSeconds}s` : ''}
                </p>

                {activeAnswer.rows.length === 0 ? (
                  <div className="mt-3 border border-dashed border-slate-200 bg-slate-50 p-6 text-center text-xs text-slate-500">
                    No rows. The Gold tables this question reads are empty. Build Gold from data that covers it.
                  </div>
                ) : (
                  answerGroups(activeAnswer).map((group) => (
                    <div key={group.key} className="mt-4">
                      {group.label && <h4 className="text-xs font-semibold text-slate-800">{group.label}</h4>}
                      <p className="font-mono text-[11px] text-slate-500">
                        Showing {group.rows.length.toLocaleString()} of{' '}
                        {(activeAnswer.totals?.[group.key] ?? group.rows.length).toLocaleString()} rows in Gold
                      </p>
                      <div className="mt-2 max-h-[26rem] overflow-auto border border-slate-200">
                        <table className="w-full border-collapse text-left text-xs">
                          <thead>
                            <tr className="align-bottom text-slate-500">
                              {activeAnswer.columns.map((col) => {
                                const kind = activeAnswer.docs?.find((d) => d.column === col)?.kind;
                                return (
                                  <th
                                    key={col}
                                    className="sticky top-0 border-b border-slate-200 bg-white px-2 py-2 font-mono text-[11px] font-medium whitespace-nowrap"
                                  >
                                    {col}
                                    {kind && (
                                      <span
                                        className={`mt-0.5 block w-fit rounded px-1 font-sans text-[9px] font-medium ${KIND_STYLE[kind]}`}
                                      >
                                        {KIND_LABEL[kind]}
                                      </span>
                                    )}
                                  </th>
                                );
                              })}
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-slate-100">
                            {group.rows.map((row, idx) => (
                              <tr key={idx} className="hover:bg-slate-50">
                                {activeAnswer.columns.map((col) => (
                                  <td
                                    key={col}
                                    className="border-b border-slate-100 px-2 py-2 font-mono text-[11px] text-slate-800 whitespace-nowrap tabular-nums"
                                  >
                                    {formatCell(row[col])}
                                  </td>
                                ))}
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    </div>
                  ))
                )}

                {activeAnswer.docs && activeAnswer.docs.length > 0 && (
                  <div className="mt-6 border border-slate-200 bg-slate-50 p-4">
                    <h4 className="text-xs font-semibold text-slate-800">How each column is obtained or calculated</h4>
                    <p className="mt-1 text-[11px] text-slate-500">
                      <span className={`rounded px-1 ${KIND_STYLE.gold}`}>{KIND_LABEL.gold}</span> is read as stored in
                      the Gold table named in the note; <span className={`rounded px-1 ${KIND_STYLE.lookup}`}>{KIND_LABEL.lookup}</span>{' '}
                      is a name from a dimension table; <span className={`rounded px-1 ${KIND_STYLE.calc}`}>{KIND_LABEL.calc}</span>{' '}
                      is worked out by this query from the Gold columns.
                    </p>
                    <table className="mt-3 w-full border-collapse text-left text-xs">
                      <tbody className="divide-y divide-slate-200">
                        {activeAnswer.docs.map((d) => (
                          <tr key={d.column} className="align-top">
                            <td className="w-48 py-2 pr-3 font-mono text-[11px] font-semibold text-slate-900">{d.column}</td>
                            <td className="w-32 py-2 pr-3">
                              <span className={`rounded px-1.5 py-0.5 text-[10px] font-medium ${KIND_STYLE[d.kind]}`}>
                                {KIND_LABEL[d.kind]}
                              </span>
                            </td>
                            <td className="py-2 text-slate-700">{d.how}</td>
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
      </section>}

      {/* Browse Silver / Gold tables */}
      {view === 'tables' && <section className="border border-slate-200 bg-white p-6">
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
      </section>}
    </>
  );
}
