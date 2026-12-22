import React, { useEffect, useMemo, useState } from 'react';
import { QueryBuilder, defaultOperators, formatQuery, type Field, type RuleGroupType } from 'react-querybuilder';
import 'react-querybuilder/dist/query-builder.css';
import './queryBuilderTheme.css';
import { Check, Columns3, Download, Filter, Link2, Loader2, Play, Plus, Table2, X } from 'lucide-react';

interface Column {
  name: string;
  type: string;
}
interface TableMeta {
  name: string;
  columns: Column[];
}
interface Meta {
  catalog: string;
  schema: string;
  tables: TableMeta[];
}
interface Pair {
  left: string; // "table.column" from an earlier table
  right: string; // "table.column" from the joined table
}
interface Join {
  type: 'inner' | 'left' | 'right' | 'full';
  on: Pair[];
}
interface Result {
  tables: string[];
  columns: Column[];
  rows: Array<Record<string, unknown>>;
  matching: number;
  limit: number;
  sql: string;
  seconds: number;
}

const EMPTY: RuleGroupType = { combinator: 'and', rules: [] };
const LIMITS = [50, 200, 500, 1000, 5000];
const MAX_TABLES = 6;

const JOIN_TYPES: Array<[Join['type'], string]> = [
  ['inner', 'Inner join: only rows that match in both'],
  ['left', 'Left join: keep every row of the earlier tables'],
  ['right', 'Right join: keep every row of this table'],
  ['full', 'Full join: keep every row of both'],
];

const OPS = {
  number: ['=', '!=', '<', '>', '<=', '>=', 'between', 'notBetween', 'in', 'notIn', 'null', 'notNull'],
  text: ['=', '!=', 'contains', 'doesNotContain', 'beginsWith', 'endsWith', 'in', 'notIn', 'null', 'notNull'],
  bool: ['=', '!=', 'null', 'notNull'],
};

const isNumeric = (t: string) => /^(TINYINT|SMALLINT|INT|INTEGER|BIGINT|LONG|FLOAT|DOUBLE|DECIMAL|REAL|BYTE|SHORT)/i.test(t);
const isDate = (t: string) => /^(DATE|TIMESTAMP)/i.test(t);
const tableOf = (ref: string) => ref.slice(0, ref.indexOf('.'));
const columnOf = (ref: string) => ref.slice(ref.indexOf('.') + 1);

/** One query-builder field per column, with the operators and input that suit its type. */
function toField(table: string, c: Column, label: string): Field {
  const name = `${table}.${c.name}`;
  const pick = (names: string[]) => defaultOperators.filter((o) => names.includes(o.name));
  if (isNumeric(c.type)) return { name, label, inputType: 'number', operators: pick(OPS.number) };
  if (/^BOOLEAN/i.test(c.type)) {
    return {
      name,
      label,
      valueEditorType: 'select',
      values: [
        { name: 'true', label: 'true' },
        { name: 'false', label: 'false' },
      ],
      operators: pick(OPS.bool),
    };
  }
  if (isDate(c.type)) {
    const dateOnly = /^DATE/i.test(c.type);
    return { name, label, inputType: dateOnly ? 'date' : 'text', placeholder: dateOnly ? undefined : 'YYYY-MM-DD HH:MM:SS', operators: pick(OPS.number) };
  }
  return { name, label, inputType: 'text', operators: pick(OPS.text) };
}

/** Pairs of key columns that probably match (zone_key = pickup_zone_key, date_key = pickup_date_key, ...). */
function suggest(next: TableMeta, before: TableMeta[]): Pair[] {
  const out: Pair[] = [];
  for (const bt of before)
    for (const a of bt.columns)
      for (const b of next.columns) {
        if (!a.name.endsWith('_key') || !b.name.endsWith('_key')) continue;
        if (a.name === b.name || a.name.endsWith(`_${b.name}`) || b.name.endsWith(`_${a.name}`)) {
          out.push({ left: `${bt.name}.${a.name}`, right: `${next.name}.${b.name}` });
        }
      }
  return out;
}

/** Drops filter rules that use a table that is no longer selected. */
function prune(group: any, tables: Set<string>): any {
  return {
    ...group,
    rules: (group.rules ?? [])
      .map((r: any) => (Array.isArray(r.rules) ? prune(r, tables) : r))
      .filter((r: any) => (Array.isArray(r.rules) ? r.rules.length > 0 : tables.has(tableOf(String(r.field ?? ''))))),
  };
}

function show(v: unknown): string {
  if (v == null) return '—';
  if (typeof v === 'number') return v.toLocaleString(undefined, { maximumFractionDigits: 4 });
  return String(v);
}

function downloadCsv(result: Result) {
  const esc = (v: unknown) => {
    const s = v == null ? '' : String(v);
    return /[",\n\r]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
  };
  const lines = [result.columns.map((c) => esc(c.name)).join(',')];
  for (const r of result.rows) lines.push(result.columns.map((c) => esc(r[c.name])).join(','));
  const url = URL.createObjectURL(new Blob([lines.join('\r\n')], { type: 'text/csv;charset=utf-8' }));
  const a = document.createElement('a');
  a.href = url;
  a.download = `${result.tables.join('_')}_report.csv`;
  a.click();
  URL.revokeObjectURL(url);
}

// ---------------------------------------------------------------- small shared pieces (one look for every picker)
function Chip({ on, onClick, children, title, badge }: { on: boolean; onClick: () => void; children: React.ReactNode; title?: string; badge?: string }) {
  return (
    <button
      type="button"
      onClick={onClick}
      title={title}
      aria-pressed={on}
      className={`inline-flex items-center gap-1.5 rounded-full border px-3 py-1 text-xs font-medium transition-colors ${
        on ? 'border-blue-700 bg-blue-700 text-white shadow-sm' : 'border-slate-300 bg-white text-slate-700 hover:border-blue-500 hover:bg-blue-50'
      }`}
    >
      {on && <Check className="h-3 w-3" />}
      {children}
      {badge && <span className="rounded-full bg-white/25 px-1.5 text-[10px] font-semibold">{badge}</span>}
    </button>
  );
}

function Card({ n, icon, title, hint, children }: { n: number; icon: React.ReactNode; title: string; hint?: string; children: React.ReactNode }) {
  return (
    <div className="mt-5 rounded-lg border border-slate-200 bg-white shadow-sm">
      <div className="flex items-start gap-3 border-b border-slate-100 px-4 py-3">
        <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full bg-blue-700 text-xs font-semibold text-white">{n}</span>
        <div>
          <h3 className="flex items-center gap-1.5 text-sm font-semibold text-slate-900">
            {icon}
            {title}
          </h3>
          {hint && <p className="mt-0.5 text-xs text-slate-500">{hint}</p>}
        </div>
      </div>
      <div className="p-4">{children}</div>
    </div>
  );
}

const selectCls = 'rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-xs text-slate-800 focus:border-blue-600 focus:outline-none focus:ring-1 focus:ring-blue-600';

/** Build a report over the Gold tables: pick tables (joined), columns and conditions, run it on the local Gold layer (PySpark), see the rows here. */
export default function CustomReportPanel() {
  const [meta, setMeta] = useState<Meta | null>(null);
  const [metaError, setMetaError] = useState<string | null>(null);
  const [tables, setTables] = useState<string[]>([]);
  const [joins, setJoins] = useState<Record<string, Join>>({});
  const [columns, setColumns] = useState<string[]>([]);
  const [query, setQuery] = useState<RuleGroupType>(EMPTY);
  const [sortBy, setSortBy] = useState('');
  const [direction, setDirection] = useState<'asc' | 'desc'>('asc');
  const [limit, setLimit] = useState(200);
  const [running, setRunning] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [result, setResult] = useState<Result | null>(null);

  useEffect(() => {
    (async () => {
      try {
        const res = await fetch('/api/report/meta');
        let json: any;
        try {
          json = await res.json();
        } catch {
          throw new Error('The server does not know the report routes yet: restart it (npm run dev) and reload the page.');
        }
        if (!res.ok) throw new Error(json.error || 'Could not read the Gold tables.');
        setMeta(json);
        const first = json.tables.find((t: TableMeta) => t.name === 'agg_zone_hour') ?? json.tables[0];
        if (first) setTables([first.name]);
      } catch (err) {
        setMetaError(err instanceof Error ? err.message : 'Could not read the Gold tables.');
      }
    })();
  }, []);

  const byName = useMemo(() => new Map((meta?.tables ?? []).map((t) => [t.name, t])), [meta]);
  const picked = tables.map((n) => byName.get(n)).filter(Boolean) as TableMeta[];

  const toggleTable = (name: string) => {
    setResult(null);
    setError(null);
    if (tables.includes(name)) {
      const next = tables.filter((t) => t !== name);
      if (!next.length) return; // keep at least one table
      const keep = new Set(next);
      setTables(next);
      setColumns((cur) => cur.filter((c) => keep.has(tableOf(c))));
      setQuery((q) => prune(q, keep));
      if (sortBy && !keep.has(tableOf(sortBy))) setSortBy('');
      // joins: forget the removed table; drop pairs that pointed at it
      setJoins((cur) => {
        const out: Record<string, Join> = {};
        next.slice(1).forEach((t, i) => {
          const before = new Set(next.slice(0, i + 1));
          const j = cur[t];
          const on = (j?.on ?? []).filter((p) => before.has(tableOf(p.left)));
          out[t] = { type: j?.type ?? 'inner', on: on.length ? on : suggest(byName.get(t)!, next.slice(0, i + 1).map((x) => byName.get(x)!)).slice(0, 1) };
        });
        return out;
      });
      return;
    }
    if (tables.length >= MAX_TABLES) {
      setError(`Join at most ${MAX_TABLES} tables.`);
      return;
    }
    const t = byName.get(name)!;
    setTables([...tables, name]);
    if (tables.length > 0) {
      const sug = suggest(t, picked);
      setJoins((cur) => ({ ...cur, [name]: { type: 'inner', on: sug.slice(0, 1) } }));
    }
  };

  const setJoin = (table: string, fn: (j: Join) => Join) => setJoins((cur) => ({ ...cur, [table]: fn(cur[table] ?? { type: 'inner', on: [] }) }));

  const toggleColumn = (ref: string) => setColumns((cur) => (cur.includes(ref) ? cur.filter((c) => c !== ref) : [...cur, ref]));
  const setTableColumns = (t: TableMeta, on: boolean) =>
    setColumns((cur) => {
      const others = cur.filter((c) => tableOf(c) !== t.name);
      return on ? [...others, ...t.columns.map((c) => `${t.name}.${c.name}`)] : others;
    });

  // filter fields: one group per table (flat when there is only one table)
  const fields = useMemo(() => {
    if (picked.length === 1) return picked[0].columns.map((c) => toField(picked[0].name, c, c.name));
    return picked.map((t) => ({ label: t.name, options: t.columns.map((c) => toField(t.name, c, `${t.name}.${c.name}`)) }));
  }, [picked]);

  const incompleteJoin = tables.slice(1).find((t) => !(joins[t]?.on?.length && joins[t].on.every((p) => p.left && p.right)));

  const run = async () => {
    if (incompleteJoin) {
      setError(`Say how "${incompleteJoin}" is joined: pick the columns that match.`);
      return;
    }
    setRunning(true);
    setError(null);
    try {
      const res = await fetch('/api/report/run', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          tables,
          joins: tables.slice(1).map((t) => ({ table: t, ...joins[t] })),
          columns,
          query,
          orderBy: sortBy ? { column: sortBy, direction } : null,
          limit,
        }),
      });
      const json = await res.json();
      if (!res.ok) throw new Error(json.error || 'The report failed.');
      setResult(json);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'The report failed.');
    } finally {
      setRunning(false);
    }
  };

  const groups = [
    { label: 'Summary tables', tables: meta?.tables.filter((t) => t.name.startsWith('agg_')) ?? [] },
    { label: 'Dimension tables (names for the keys)', tables: meta?.tables.filter((t) => t.name.startsWith('dim_')) ?? [] },
  ];

  return (
    <section className="border border-slate-200 bg-white p-6">
      <h2 className="font-display text-lg font-semibold text-slate-900">Custom Report</h2>
      <p className="mt-0.5 text-xs text-slate-500">
        Build your own report from the Gold tables: choose tables (and how they join), the columns to show and the conditions. The query runs on the local Gold layer (PySpark)
        {meta ? (
          <>
            {' '}
            (<span className="font-mono">{meta.catalog}.{meta.schema}</span>)
          </>
        ) : null}{' '}
        and the rows come back here.
      </p>

      {metaError && <div className="mt-4 border border-red-300 bg-red-50 px-4 py-3 text-xs text-red-900">{metaError}</div>}
      {!meta && !metaError && (
        <div className="mt-4 flex items-center gap-2 text-xs text-slate-500">
          <Loader2 className="h-4 w-4 animate-spin" /> Reading the Gold tables from the local Gold layer (starting Spark takes about half a minute)...
        </div>
      )}
      {meta && meta.tables.length === 0 && (
        <div className="mt-4 border border-amber-300 bg-amber-50 px-4 py-3 text-xs text-amber-900">
          No Gold tables found in data/gold_delta yet. Run the local pipeline first (upload a file on the Upload &amp; Pipeline tab).
        </div>
      )}

      {meta && picked.length > 0 && (
        <>
          {/* 1. tables and joins */}
          <Card
            n={1}
            icon={<Table2 className="h-4 w-4 text-blue-700" />}
            title="Tables"
            hint="Click to add or remove. The first table you pick is the main one; each extra table is joined to it."
          >
            <div className="space-y-3">
              {groups.map((g) =>
                g.tables.length ? (
                  <div key={g.label}>
                    <div className="mb-1.5 text-[11px] font-semibold uppercase tracking-wide text-slate-400">{g.label}</div>
                    <div className="flex flex-wrap gap-2">
                      {g.tables.map((t) => (
                        <Chip
                          key={t.name}
                          on={tables.includes(t.name)}
                          onClick={() => toggleTable(t.name)}
                          badge={tables.includes(t.name) ? (tables[0] === t.name ? 'main' : String(tables.indexOf(t.name) + 1)) : undefined}
                          title={`${t.columns.length} columns`}
                        >
                          {t.name}
                        </Chip>
                      ))}
                    </div>
                  </div>
                ) : null,
              )}
            </div>

            {tables.slice(1).map((t, i) => {
              const before = picked.slice(0, i + 1);
              const next = byName.get(t)!;
              const join = joins[t] ?? { type: 'inner' as const, on: [] };
              const sug = suggest(next, before);
              return (
                <div key={t} className="mt-4 rounded-md border border-blue-200 bg-blue-50/60 p-3">
                  <div className="flex flex-wrap items-center gap-2 text-xs">
                    <Link2 className="h-4 w-4 text-blue-700" />
                    <span className="font-semibold text-slate-900">Join</span>
                    <span className="rounded-full bg-blue-700 px-2.5 py-0.5 font-medium text-white">{t}</span>
                    <select
                      aria-label={`Join type for ${t}`}
                      value={join.type}
                      onChange={(e) => setJoin(t, (j) => ({ ...j, type: e.target.value as Join['type'] }))}
                      className={selectCls}
                    >
                      {JOIN_TYPES.map(([v, label]) => (
                        <option key={v} value={v}>
                          {label}
                        </option>
                      ))}
                    </select>
                    <span className="text-slate-600">where</span>
                  </div>

                  <div className="mt-2 space-y-2">
                    {join.on.map((p, k) => (
                      <div key={k} className="flex flex-wrap items-center gap-2 text-xs">
                        <select
                          aria-label="Column of an earlier table"
                          value={p.left}
                          onChange={(e) => setJoin(t, (j) => ({ ...j, on: j.on.map((x, y) => (y === k ? { ...x, left: e.target.value } : x)) }))}
                          className={selectCls}
                        >
                          <option value="">(pick a column)</option>
                          {before.map((bt) => (
                            <optgroup key={bt.name} label={bt.name}>
                              {bt.columns.map((c) => (
                                <option key={c.name} value={`${bt.name}.${c.name}`}>
                                  {bt.name}.{c.name}
                                </option>
                              ))}
                            </optgroup>
                          ))}
                        </select>
                        <span className="font-semibold text-slate-700">=</span>
                        <select
                          aria-label={`Column of ${t}`}
                          value={p.right}
                          onChange={(e) => setJoin(t, (j) => ({ ...j, on: j.on.map((x, y) => (y === k ? { ...x, right: e.target.value } : x)) }))}
                          className={selectCls}
                        >
                          <option value="">(pick a column)</option>
                          {next.columns.map((c) => (
                            <option key={c.name} value={`${t}.${c.name}`}>
                              {t}.{c.name}
                            </option>
                          ))}
                        </select>
                        {join.on.length > 1 && (
                          <button
                            type="button"
                            aria-label="Remove this match"
                            onClick={() => setJoin(t, (j) => ({ ...j, on: j.on.filter((_x, y) => y !== k) }))}
                            className="rounded-full p-1 text-slate-500 hover:bg-white hover:text-red-700"
                          >
                            <X className="h-3.5 w-3.5" />
                          </button>
                        )}
                      </div>
                    ))}
                  </div>

                  <div className="mt-2 flex flex-wrap items-center gap-2 text-xs">
                    <button
                      type="button"
                      onClick={() => setJoin(t, (j) => ({ ...j, on: [...j.on, { left: '', right: '' }] }))}
                      className="inline-flex items-center gap-1 rounded-full border border-blue-300 bg-white px-2.5 py-1 font-medium text-blue-800 hover:bg-blue-50"
                    >
                      <Plus className="h-3 w-3" /> Another match
                    </button>
                    {sug.length > 0 && <span className="text-slate-500">Suggested:</span>}
                    {sug.slice(0, 6).map((s) => {
                      const used = join.on.some((p) => p.left === s.left && p.right === s.right);
                      return (
                        <button
                          key={`${s.left}|${s.right}`}
                          type="button"
                          disabled={used}
                          onClick={() => setJoin(t, (j) => ({ ...j, on: [...j.on.filter((p) => p.left && p.right), s] }))}
                          className="rounded-full border border-slate-300 bg-white px-2.5 py-1 font-mono text-[11px] text-slate-700 hover:border-blue-500 hover:bg-blue-50 disabled:opacity-40"
                        >
                          {columnOf(s.left)} = {columnOf(s.right)}
                        </button>
                      );
                    })}
                  </div>
                </div>
              );
            })}
          </Card>

          {/* 2. columns */}
          <Card
            n={2}
            icon={<Columns3 className="h-4 w-4 text-blue-700" />}
            title="Columns to show"
            hint="Click the columns you want. Pick none to show every column."
          >
            <div className="space-y-4">
              {picked.map((t) => {
                const chosen = t.columns.filter((c) => columns.includes(`${t.name}.${c.name}`)).length;
                return (
                  <div key={t.name}>
                    <div className="mb-1.5 flex items-center justify-between">
                      <span className="text-xs font-semibold text-slate-800">
                        {t.name} <span className="font-normal text-slate-400">· {chosen} of {t.columns.length} chosen</span>
                      </span>
                      <span className="text-[11px]">
                        <button type="button" className="font-semibold text-blue-700 hover:underline" onClick={() => setTableColumns(t, true)}>
                          All
                        </button>
                        {' · '}
                        <button type="button" className="font-semibold text-blue-700 hover:underline" onClick={() => setTableColumns(t, false)}>
                          None
                        </button>
                      </span>
                    </div>
                    <div className="flex flex-wrap gap-2">
                      {t.columns.map((c) => (
                        <Chip key={c.name} on={columns.includes(`${t.name}.${c.name}`)} onClick={() => toggleColumn(`${t.name}.${c.name}`)} title={c.type.toLowerCase()}>
                          {c.name}
                        </Chip>
                      ))}
                    </div>
                  </div>
                );
              })}
            </div>
          </Card>

          {/* 3. conditions */}
          <Card
            n={3}
            icon={<Filter className="h-4 w-4 text-blue-700" />}
            title="Filter the rows"
            hint='Each line is one condition: column, operator, value. "+ Condition" adds a line, "+ Group" adds a bracketed group. AND keeps rows matching every condition in the group, OR keeps rows matching any one. For "in" and "between" type values separated by commas.'
          >
            <div className="max-w-full overflow-x-auto">
              <QueryBuilder
                fields={fields as any}
                query={query}
                onQueryChange={setQuery}
                showNotToggle
                translations={{
                  addRule: { label: '+ Condition', title: 'Add a condition' },
                  addGroup: { label: '+ Group', title: 'Add a group of conditions' },
                }}
              />
            </div>
            {query.rules.length > 0 && (
              <p className="mt-3 text-[11px] text-slate-600">
                Keeps rows where: <span className="font-mono text-slate-800">{formatQuery(query, 'sql')}</span>
              </p>
            )}
          </Card>

          {/* 4. sort, rows, run */}
          <Card n={4} icon={<Play className="h-4 w-4 text-blue-700" />} title="Sort and run">
            <div className="flex flex-wrap items-end gap-3">
              <div>
                <label htmlFor="report-sort" className="text-[11px] font-semibold text-slate-600">
                  Sort by
                </label>
                <div className="mt-1 flex gap-2">
                  <select id="report-sort" value={sortBy} onChange={(e) => setSortBy(e.target.value)} className={selectCls}>
                    <option value="">(no sorting)</option>
                    {picked.map((t) => (
                      <optgroup key={t.name} label={t.name}>
                        {t.columns.map((c) => (
                          <option key={c.name} value={`${t.name}.${c.name}`}>
                            {c.name}
                          </option>
                        ))}
                      </optgroup>
                    ))}
                  </select>
                  <select aria-label="Sort direction" value={direction} onChange={(e) => setDirection(e.target.value as 'asc' | 'desc')} disabled={!sortBy} className={`${selectCls} disabled:opacity-50`}>
                    <option value="asc">ascending</option>
                    <option value="desc">descending</option>
                  </select>
                </div>
              </div>
              <div>
                <label htmlFor="report-limit" className="text-[11px] font-semibold text-slate-600">
                  Rows to fetch
                </label>
                <select id="report-limit" value={limit} onChange={(e) => setLimit(Number(e.target.value))} className={`${selectCls} mt-1 block`}>
                  {LIMITS.map((n) => (
                    <option key={n} value={n}>
                      {n.toLocaleString()}
                    </option>
                  ))}
                </select>
              </div>
              <button
                type="button"
                disabled={running}
                onClick={run}
                className="inline-flex items-center gap-2 rounded-md bg-blue-700 px-5 py-2 text-xs font-semibold text-white shadow-sm hover:bg-blue-800 disabled:opacity-50"
              >
                {running ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : <Play className="h-3.5 w-3.5" />}
                {running ? 'Running on the local Gold layer (PySpark)...' : 'Run report'}
              </button>
            </div>
          </Card>

          {error && (
            <div className="mt-4 border border-red-300 bg-red-50 px-4 py-3 text-xs text-red-900">
              <pre className="whitespace-pre-wrap font-mono text-[11px]">{error}</pre>
            </div>
          )}

          {/* result */}
          {result && (
            <div className="mt-6">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <p className="text-sm font-semibold text-slate-900">
                  {result.rows.length.toLocaleString()} of {result.matching.toLocaleString()} matching rows
                  <span className="ml-2 text-xs font-normal text-slate-500">
                    {result.tables.join(' + ')} · {result.seconds}s
                    {result.matching > result.rows.length ? ` · only the first ${result.limit.toLocaleString()} are fetched` : ''}
                  </span>
                </p>
                <button
                  type="button"
                  onClick={() => downloadCsv(result)}
                  disabled={result.rows.length === 0}
                  className="inline-flex items-center gap-1 rounded-md border border-slate-300 bg-white px-3 py-1.5 text-xs font-semibold text-slate-800 hover:bg-slate-50 disabled:opacity-50"
                >
                  <Download className="h-3.5 w-3.5" /> Download CSV
                </button>
              </div>

              <details className="mt-2">
                <summary className="cursor-pointer text-[11px] font-semibold text-slate-600">The SQL that ran on the local Gold layer (PySpark)</summary>
                <pre className="mt-1 overflow-auto border border-slate-200 bg-slate-50 p-3 font-mono text-[11px] text-slate-800">{result.sql}</pre>
              </details>

              {result.rows.length === 0 ? (
                <div className="mt-3 border border-dashed border-slate-200 bg-slate-50 p-6 text-center text-xs text-slate-500">
                  No rows match these conditions.
                </div>
              ) : (
                <div className="mt-3 max-h-[28rem] overflow-auto rounded-md border border-slate-200">
                  <table className="w-full border-collapse text-left text-xs">
                    <thead>
                      <tr>
                        {result.columns.map((c) => (
                          <th key={c.name} className="sticky top-0 whitespace-nowrap border-b border-slate-200 bg-slate-100 px-3 py-2 font-mono text-[11px] font-semibold text-slate-700">
                            {c.name}
                          </th>
                        ))}
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-100">
                      {result.rows.map((r, i) => (
                        <tr key={i} className="hover:bg-slate-50">
                          {result.columns.map((c) => (
                            <td
                              key={c.name}
                              className={`whitespace-nowrap px-3 py-1.5 font-mono text-[11px] text-slate-800 ${typeof r[c.name] === 'number' ? 'text-right tabular-nums' : ''}`}
                            >
                              {show(r[c.name])}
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
  );
}
