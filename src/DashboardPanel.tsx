import React, { useMemo, useState } from 'react';
import { BarChart3, FileText, Play } from 'lucide-react';
import { buildReportHtml, type QuestionAnswer } from './LakehousePanel';

// The same pages and charts as the Looker Studio report, drawn here from either the local Gold layer
// (PySpark) or BigQuery. The chart definitions live in pipelines/dashboard_queries.py.

type Source = 'local' | 'bigquery' | 'databricks';
type Row = Record<string, string | number | null>;

interface Chart {
  id: string;
  page: string;
  page_title: string;
  title: string;
  kind: 'scorecard' | 'bar' | 'line' | 'heatmap' | 'pie' | 'table';
  x?: string | null;
  series?: string | null;
  y: string[];
  pct: string[];
  columns?: string[] | null;
  rows: Row[];
  source: Source;
}

const PALETTE = ['#2563eb', '#d97706', '#059669', '#9333ea', '#dc2626', '#0891b2', '#65a30d', '#db2777'];

const num = (v: unknown): number | null => (v === null || v === undefined || v === '' ? null : Number(v));

function fmt(v: unknown, pct = false): string {
  const n = num(v);
  if (n === null || Number.isNaN(n)) return '–';
  if (pct) return `${(n * 100).toFixed(1)}%`;
  const a = Math.abs(n);
  if (a >= 1e9) return `${(n / 1e9).toFixed(2)}B`;
  if (a >= 1e6) return `${(n / 1e6).toFixed(2)}M`;
  if (a >= 1e4) return `${(n / 1e3).toFixed(1)}K`;
  return n.toLocaleString(undefined, { maximumFractionDigits: 2 });
}

const NoData = () => <div className="py-10 text-center text-xs text-slate-500">No data for this chart.</div>;

function Scorecards({ chart }: { chart: Chart }) {
  const row = chart.rows[0];
  if (!row) return <NoData />;
  const label: Record<string, string> = { trips: 'Trips', revenue: 'Revenue ($)', avg_fare: 'Average fare ($)' };
  return (
    <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
      {chart.y.map((k) => (
        <div key={k} className="border border-slate-200 bg-slate-50 px-4 py-3">
          <div className="text-[11px] font-medium text-slate-500">{label[k] ?? k}</div>
          <div className="font-display mt-1 text-2xl font-semibold text-slate-900">{fmt(row[k])}</div>
        </div>
      ))}
    </div>
  );
}

function Legend({ names }: { names: string[] }) {
  return (
    <div className="mt-2 flex flex-wrap gap-x-4 gap-y-1 text-[11px] text-slate-600">
      {names.map((n, i) => (
        <span key={n} className="inline-flex items-center gap-1.5">
          <span className="inline-block h-2.5 w-2.5 rounded-sm" style={{ background: PALETTE[i % PALETTE.length] }} />
          {n}
        </span>
      ))}
    </div>
  );
}

function BarChart({ chart }: { chart: Chart }) {
  const x = chart.x!;
  const rows = chart.rows;
  if (rows.length === 0) return <NoData />;
  const W = 640, H = 260, L = 52, R = 8, T = 10, B = rows.length > 8 ? 70 : 34;
  const pct = chart.y.some((y) => chart.pct.includes(y));
  const max = Math.max(...rows.flatMap((r) => chart.y.map((y) => num(r[y]) ?? 0)), 0) || 1;
  const gw = (W - L - R) / rows.length;
  const bw = Math.min(46, (gw * 0.8) / chart.y.length);
  const ticks = [0, 0.25, 0.5, 0.75, 1];
  return (
    <>
      <svg viewBox={`0 0 ${W} ${H}`} className="w-full" role="img" aria-label={chart.title}>
        {ticks.map((t) => {
          const y = T + (H - T - B) * (1 - t);
          return (
            <g key={t}>
              <line x1={L} x2={W - R} y1={y} y2={y} stroke="#e2e8f0" />
              <text x={L - 6} y={y + 3} textAnchor="end" fontSize="10" fill="#64748b">
                {fmt(max * t, pct)}
              </text>
            </g>
          );
        })}
        {rows.map((r, i) => {
          const cx = L + gw * i + gw / 2;
          return (
            <g key={i}>
              {chart.y.map((yk, j) => {
                const v = num(r[yk]) ?? 0;
                const h = (H - T - B) * (v / max);
                const bx = cx - (bw * chart.y.length) / 2 + bw * j;
                return (
                  <rect key={yk} x={bx} y={H - B - h} width={bw - 2} height={h} fill={PALETTE[j % PALETTE.length]}>
                    <title>{`${r[x]} · ${yk}: ${fmt(r[yk], chart.pct.includes(yk))}`}</title>
                  </rect>
                );
              })}
              <text
                x={cx}
                y={H - B + 12}
                fontSize="10"
                fill="#475569"
                textAnchor={rows.length > 8 ? 'end' : 'middle'}
                transform={rows.length > 8 ? `rotate(-50 ${cx} ${H - B + 12})` : undefined}
              >
                {String(r[x]).length > 16 ? `${String(r[x]).slice(0, 15)}…` : String(r[x])}
              </text>
            </g>
          );
        })}
      </svg>
      {chart.y.length > 1 && <Legend names={chart.y} />}
    </>
  );
}

function LineChart({ chart }: { chart: Chart }) {
  const x = chart.x!, sk = chart.series!, yk = chart.y[0];
  if (chart.rows.length === 0) return <NoData />;
  const days = Array.from(new Set(chart.rows.map((r) => String(r[x])))).sort();
  const names = Array.from(new Set(chart.rows.map((r) => String(r[sk]))));
  const W = 640, H = 260, L = 52, R = 10, T = 10, B = 34;
  const max = Math.max(...chart.rows.map((r) => num(r[yk]) ?? 0), 0) || 1;
  const px = (d: string) => L + ((W - L - R) * days.indexOf(d)) / Math.max(1, days.length - 1);
  const py = (v: number) => T + (H - T - B) * (1 - v / max);
  const labelAt = [0, Math.floor((days.length - 1) / 2), days.length - 1].filter((v, i, a) => a.indexOf(v) === i);
  return (
    <>
      <svg viewBox={`0 0 ${W} ${H}`} className="w-full" role="img" aria-label={chart.title}>
        {[0, 0.25, 0.5, 0.75, 1].map((t) => (
          <g key={t}>
            <line x1={L} x2={W - R} y1={py(max * t)} y2={py(max * t)} stroke="#e2e8f0" />
            <text x={L - 6} y={py(max * t) + 3} textAnchor="end" fontSize="10" fill="#64748b">
              {fmt(max * t)}
            </text>
          </g>
        ))}
        {names.map((n, i) => {
          const pts = chart.rows
            .filter((r) => String(r[sk]) === n)
            .map((r) => [px(String(r[x])), py(num(r[yk]) ?? 0)] as const)
            .sort((a, b) => a[0] - b[0]);
          return (
            <polyline
              key={n}
              points={pts.map((p) => p.join(',')).join(' ')}
              fill="none"
              stroke={PALETTE[i % PALETTE.length]}
              strokeWidth="1.8"
            />
          );
        })}
        {labelAt.map((i) => (
          <text key={i} x={px(days[i])} y={H - B + 14} fontSize="10" fill="#475569" textAnchor={i === 0 ? 'start' : i === days.length - 1 ? 'end' : 'middle'}>
            {days[i]}
          </text>
        ))}
      </svg>
      <Legend names={names} />
    </>
  );
}

function Heatmap({ chart }: { chart: Chart }) {
  const x = chart.x!, sk = chart.series!, yk = chart.y[0];
  if (chart.rows.length === 0) return <NoData />;
  const names = Array.from(new Set(chart.rows.map((r) => String(r[sk]))));
  const hours = Array.from({ length: 24 }, (_, i) => i);
  const value = (n: string, h: number) => num(chart.rows.find((r) => String(r[sk]) === n && Number(r[x]) === h)?.[yk]) ?? 0;
  return (
    <div className="overflow-x-auto">
      <table className="border-collapse text-[10px]">
        <thead>
          <tr>
            <th className="px-2 py-1 text-left font-medium text-slate-500">service</th>
            {hours.map((h) => (
              <th key={h} className="px-1 py-1 font-mono font-medium text-slate-500">
                {h}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {names.map((n) => {
            const max = Math.max(...hours.map((h) => value(n, h)), 1);
            return (
              <tr key={n}>
                <td className="pr-3 font-medium whitespace-nowrap text-slate-700">{n}</td>
                {hours.map((h) => {
                  const v = value(n, h);
                  return (
                    <td
                      key={h}
                      title={`${n} · ${h}:00 · ${fmt(v)} trips`}
                      className="h-7 w-9 min-w-9 text-center"
                      style={{ background: `rgba(37,99,235,${0.08 + 0.92 * (v / max)})`, color: v / max > 0.55 ? '#fff' : '#1e293b' }}
                    >
                      {fmt(v)}
                    </td>
                  );
                })}
              </tr>
            );
          })}
        </tbody>
      </table>
      <p className="mt-1 text-[11px] text-slate-500">Hour of day (local pickup time); each row is shaded against its own busiest hour.</p>
    </div>
  );
}

function PieChart({ chart }: { chart: Chart }) {
  const x = chart.x!, yk = chart.y[0];
  const items = chart.rows.map((r) => ({ name: String(r[x]), v: num(r[yk]) ?? 0 })).filter((d) => d.v > 0);
  const total = items.reduce((s, d) => s + d.v, 0);
  if (total === 0) return <NoData />;
  let angle = -Math.PI / 2;
  const R = 70, C = 80;
  return (
    <div className="flex flex-wrap items-center gap-4">
      <svg viewBox="0 0 160 160" className="h-40 w-40 shrink-0" role="img" aria-label={chart.title}>
        {items.map((d, i) => {
          const a0 = angle;
          const a1 = angle + (d.v / total) * Math.PI * 2;
          angle = a1;
          const large = a1 - a0 > Math.PI ? 1 : 0;
          const p = (a: number) => `${C + R * Math.cos(a)} ${C + R * Math.sin(a)}`;
          const path =
            items.length === 1
              ? `M ${C - R} ${C} a ${R} ${R} 0 1 0 ${2 * R} 0 a ${R} ${R} 0 1 0 ${-2 * R} 0`
              : `M ${C} ${C} L ${p(a0)} A ${R} ${R} 0 ${large} 1 ${p(a1)} Z`;
          return (
            <path key={d.name} d={path} fill={PALETTE[i % PALETTE.length]} stroke="#fff" strokeWidth="1">
              <title>{`${d.name}: ${fmt(d.v)} (${((d.v / total) * 100).toFixed(1)}%)`}</title>
            </path>
          );
        })}
      </svg>
      <ul className="space-y-1 text-[11px] text-slate-700">
        {items.map((d, i) => (
          <li key={d.name} className="flex items-center gap-2">
            <span className="inline-block h-2.5 w-2.5 rounded-sm" style={{ background: PALETTE[i % PALETTE.length] }} />
            <span className="w-32">{d.name}</span>
            <span className="font-mono">{fmt(d.v)}</span>
            <span className="font-mono text-slate-500">{((d.v / total) * 100).toFixed(1)}%</span>
          </li>
        ))}
      </ul>
    </div>
  );
}

function TableChart({ chart }: { chart: Chart }) {
  const cols = chart.columns ?? Object.keys(chart.rows[0] ?? {});
  if (chart.rows.length === 0) return <NoData />;
  return (
    <div className="max-h-80 overflow-auto border border-slate-200">
      <table className="w-full border-collapse text-left text-xs">
        <thead>
          <tr className="text-slate-500">
            {cols.map((c) => (
              <th key={c} className="sticky top-0 border-b border-slate-200 bg-white px-2 py-2 font-mono text-[11px] font-medium whitespace-nowrap">
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {chart.rows.map((r, i) => (
            <tr key={i} className="border-b border-slate-100">
              {cols.map((c) => (
                <td key={c} className="px-2 py-1.5 font-mono text-[11px] whitespace-nowrap text-slate-800">
                  {typeof r[c] === 'number' ? fmt(r[c]) : String(r[c] ?? '–')}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function ChartBody({ chart }: { chart: Chart }) {
  switch (chart.kind) {
    case 'scorecard':
      return <Scorecards chart={chart} />;
    case 'bar':
      return <BarChart chart={chart} />;
    case 'line':
      return <LineChart chart={chart} />;
    case 'heatmap':
      return <Heatmap chart={chart} />;
    case 'pie':
      return <PieChart chart={chart} />;
    case 'table':
      return <TableChart chart={chart} />;
  }
}

export default function DashboardPanel() {
  const [source, setSource] = useState<Source>('databricks');
  // each source keeps its own charts, so switching tabs never shows the other one's data
  const [sets, setSets] = useState<Record<Source, { charts: Chart[]; seconds: number | null }>>({
    local: { charts: [], seconds: null },
    bigquery: { charts: [], seconds: null },
    databricks: { charts: [], seconds: null },
  });
  const charts = sets[source].charts;
  const seconds = sets[source].seconds;
  const [reporting, setReporting] = useState(false);
  const [page, setPage] = useState('Q1');
  const [running, setRunning] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const pages = useMemo(() => {
    const seen = new Map<string, string>();
    charts.forEach((c) => seen.set(c.page, c.page_title.replace(/^Q\d\s+/, '')));
    return Array.from(seen, ([id, title]) => ({ id, title }));
  }, [charts]);

  const load = async () => {
    const src = source;
    setRunning(true);
    setError(null);
    try {
      const res = await fetch('/api/lakehouse/dashboard', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ source: src }),
      });
      const json = await res.json();
      if (!res.ok) throw new Error(json.error || 'Failed to load the dashboard');
      setSets((prev) => ({ ...prev, [src]: { charts: json.charts as Chart[], seconds: json.durationSeconds ?? null } }));
      setPage((cur) => ((json.charts as Chart[]).some((c) => c.page === cur) ? cur : json.charts[0].page));
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load the dashboard');
    } finally {
      setRunning(false);
    }
  };

  // Report: runs the Q1-Q6 queries on the chosen source, then opens a printable page (choose "Save as PDF").
  // The tab opens first, inside the click, so the browser does not block it.
  const exportReport = async () => {
    const src = source;
    const win = window.open('', '_blank');
    if (!win) {
      setError('The browser blocked the report tab. Allow pop-ups for this site and click Generate Report again.');
      return;
    }
    win.document.write('<p style="font:14px sans-serif;padding:24px">Building the report from ' + (src === 'bigquery' ? 'BigQuery' : src === 'databricks' ? 'Databricks' : 'the local Gold layer') + '...</p>');
    setReporting(true);
    setError(null);
    try {
      const res = await fetch('/api/lakehouse/run', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ steps: ['questions'], source: src }),
      });
      const json = await res.json();
      if (!res.ok) throw new Error(json.error || 'Failed to build the report');
      const list = (json.results?.[0]?.summary ?? []) as unknown as QuestionAnswer[];
      if (list.length === 0) throw new Error('The query job returned no answers.');
      win.document.open();
      win.document.write(buildReportHtml(list, new Date().toLocaleString(), src));
      win.document.close();
      setTimeout(() => { win.focus(); win.print(); }, 400);
    } catch (err) {
      win.close();
      setError(err instanceof Error ? err.message : 'Failed to build the report');
    } finally {
      setReporting(false);
    }
  };

  const visible = charts.filter((c) => c.page === page);
  const wide = (c: Chart) => c.kind === 'scorecard' || c.kind === 'heatmap' || c.kind === 'table';

  return (
    <section className="border border-slate-200 bg-white p-6">
      <div className="flex flex-col justify-between gap-4 border-b border-slate-200 pb-4 sm:flex-row sm:items-end">
        <div>
          <h2 className="font-display flex items-center gap-2 text-lg font-semibold text-slate-900">
            <BarChart3 className="h-4 w-4 text-blue-700" />
            Dashboard
          </h2>
          <p className="mt-0.5 text-xs text-slate-500">
            The dashboard charts, drawn from the Gold tables in Databricks.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2.5">
          <button
            type="button"
            disabled={running || reporting}
            onClick={exportReport}
            title="Builds the analytics report and opens the print dialog: choose Save as PDF"
            className="inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md border border-slate-300 bg-white px-4 py-2.5 text-xs font-semibold text-slate-800 hover:bg-slate-50 disabled:opacity-50"
          >
            <FileText className="h-3.5 w-3.5 text-blue-700" />
            {reporting ? 'Building report...' : 'Generate Report (PDF)'}
          </button>
          <button
            type="button"
            disabled={running}
            onClick={load}
            className="inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md bg-blue-700 px-5 py-2.5 text-xs font-semibold text-white hover:bg-blue-800 disabled:opacity-50"
          >
            <Play className="h-3.5 w-3.5" />
            {running ? (source === 'bigquery' ? 'Querying BigQuery...' : source === 'databricks' ? 'Querying Databricks...' : 'Running PySpark...') : charts.length > 0 ? 'Refresh Dashboard' : 'Load Dashboard'}
          </button>
        </div>
      </div>

      <div role="tablist" aria-label="Dashboard data source" className="mt-4 flex gap-1 border-b border-slate-200">
        {(
          [
            ['databricks', 'Databricks'],
          ] as const
        ).map(([value, label]) => (
          <button
            key={value}
            type="button"
            role="tab"
            aria-selected={source === value}
            disabled={running || reporting}
            onClick={() => setSource(value)}
            className={`-mb-px px-5 py-2.5 text-sm font-semibold disabled:opacity-50 ${
              source === value ? 'border-b-2 border-blue-700 text-blue-700' : 'text-slate-600 hover:text-slate-900'
            }`}
          >
            {label}
          </button>
        ))}
      </div>

      {error && (
        <div className="mt-4 border border-red-300 bg-red-50 px-4 py-3 text-xs text-red-900">
          <pre className="whitespace-pre-wrap font-mono text-[11px]">{error}</pre>
        </div>
      )}

      {charts.length === 0 ? (
        <div className="mt-4 border border-dashed border-slate-200 bg-slate-50 p-6 text-center text-xs text-slate-500">
          {running ? 'Running the chart queries. This can take a minute...' : 'Pick a source, then click Load Dashboard.'}
        </div>
      ) : (
        <>
          <div role="tablist" aria-label="Dashboard pages" className="mt-4 flex flex-wrap gap-1 border-b border-slate-200">
            {pages.map((p) => (
              <button
                key={p.id}
                type="button"
                role="tab"
                aria-selected={p.id === page}
                onClick={() => setPage(p.id)}
                className={
                  p.id === page
                    ? '-mb-px border border-b-white border-slate-200 bg-white px-4 py-2 text-xs font-semibold text-blue-700'
                    : 'px-4 py-2 text-xs font-medium text-slate-600 hover:text-slate-900'
                }
              >
                {p.title}
              </button>
            ))}
          </div>
          <p className="mt-3 font-mono text-[11px] text-slate-500">
            source: {source === 'bigquery' ? 'BigQuery (gold dataset)' : source === 'databricks' ? 'Databricks (Gold tables)' : 'local Delta Gold'}
            {seconds !== null ? ` · queries ran in ${seconds}s` : ''}
          </p>
          <div className="mt-3 grid grid-cols-1 gap-4 lg:grid-cols-2">
            {visible.map((c) => (
              <div key={c.id} className={`border border-slate-200 p-4 ${wide(c) ? 'lg:col-span-2' : ''}`}>
                <h3 className="font-display mb-2 text-sm font-semibold text-slate-900">{c.title}</h3>
                <ChartBody chart={c} />
              </div>
            ))}
          </div>
        </>
      )}
    </section>
  );
}
