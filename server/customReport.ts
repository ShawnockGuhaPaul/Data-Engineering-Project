/**
 * Custom report on BigQuery: the UI builds a query with react-querybuilder (tables, joins, columns, conditions, sort,
 * limit); the server turns it into SQL and runs it on the BigQuery `gold` dataset with the `bq` tool.
 *
 * The browser never sends SQL. It sends a structured request. Every table and column name is checked against the Gold
 * tables BigQuery reports (INFORMATION_SCHEMA), every operator against a fixed list, and every value goes to BigQuery
 * as a query parameter, never inside the SQL text.
 * Settings (environment or .env): BQ_BIN (default "bq", /snap/bin/bq is tried too), BQ_PROJECT, BQ_LOCATION (US),
 * BQ_GOLD_DATASET (gold), MAX_BYTES (cost cap per query).
 */
import { spawn } from 'child_process';

const BQ_BIN = () => process.env.BQ_BIN || 'bq';
const DATASET = () => process.env.BQ_GOLD_DATASET || 'gold';
const MAX_BYTES = () => process.env.MAX_BYTES || '200000000000';

const MAX_ROWS = 5000;
const DEFAULT_ROWS = 200;
const MAX_RULES = 50;

interface Param {
  name: string;
  value: string;
  type: string;
}

function bq(args: string[], sql: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const bins = [BQ_BIN(), '/snap/bin/bq'];
    const base = ['query', '--nouse_legacy_sql', '--quiet', '--format=json', `--location=${process.env.BQ_LOCATION || 'US'}`, `--maximum_bytes_billed=${MAX_BYTES()}`];
    if (process.env.BQ_PROJECT) base.push(`--project_id=${process.env.BQ_PROJECT}`);
    const attempt = (i: number) => {
      const child = spawn(bins[i], [...base, ...args], {
        env: { ...process.env, PATH: `${process.env.PATH ?? ''}:/snap/bin` }, // bq needs gcloud, which the Ubuntu snap puts in /snap/bin
        stdio: ['pipe', 'pipe', 'pipe'],
      });
      let out = '';
      let err = '';
      const timer = setTimeout(() => child.kill(), 5 * 60 * 1000);
      child.stdout.on('data', (d) => (out += d));
      child.stderr.on('data', (d) => (err += d));
      child.on('error', (e: NodeJS.ErrnoException) => {
        clearTimeout(timer);
        if (e.code === 'ENOENT' && i + 1 < bins.length) attempt(i + 1);
        else reject(new Error('The bq tool was not found. Set BQ_BIN=/path/to/bq in .env (try: which bq in Ubuntu).'));
      });
      child.on('close', (code) => {
        clearTimeout(timer);
        if (code === 0) return resolve(out);
        const detail = (out + err)
          .split('\n')
          .filter((l) => l.trim() && !/warn/i.test(l))
          .join(' ')
          .slice(-500);
        reject(
          new Error(
            /reauth|login|credential|authenticat/i.test(detail)
              ? 'BigQuery login is not valid. In the Ubuntu terminal run: gcloud auth login'
              : `BigQuery: ${detail}`,
          ),
        );
      });
      child.stdin.end(sql);
    };
    attempt(0);
  });
}

function typed(value: unknown, type: string): unknown {
  if (value == null) return null;
  const t = type.toUpperCase();
  if (/^(INT64|INTEGER|FLOAT64|FLOAT|NUMERIC|BIGNUMERIC|DECIMAL)/.test(t)) return Number(value);
  if (/^BOOL/.test(t)) return String(value).toLowerCase() === 'true';
  return value;
}

/** Runs one statement. `hints` = the output columns in order with their types (bq prints every value as text). */
async function runSql(sql: string, params: Param[] = [], rowLimit = MAX_ROWS, hints?: Array<[string, string]>) {
  const args = [`--max_rows=${rowLimit}`, ...params.map((p) => `--parameter=${p.name}:${p.type}:${p.value}`)];
  const out = await bq(args, sql);
  const start = out.indexOf('[');
  const raw: Array<Record<string, unknown>> = start >= 0 ? JSON.parse(out.slice(start)) : [];
  const cols = hints ?? (raw[0] ? Object.keys(raw[0]).map((n): [string, string] => [n, 'STRING']) : []);
  return {
    columns: cols.map(([name, type]) => ({ name, type })),
    rows: raw.map((r) => Object.fromEntries(cols.map(([n, t]) => [n, typed(r[n], t)]))),
    truncated: false,
  };
}

// ---------------------------------------------------------------- which Gold tables and columns exist
export interface ReportColumn {
  name: string;
  type: string;
}
export interface ReportTable {
  name: string;
  columns: ReportColumn[];
}

let metaCache: { at: number; tables: ReportTable[] } | null = null;

export async function getReportMeta(): Promise<{ catalog: string; schema: string; tables: ReportTable[] }> {
  if (!metaCache || Date.now() - metaCache.at > 5 * 60 * 1000) {
    const { rows } = await runSql(
      `SELECT table_name, column_name, data_type
         FROM ${DATASET()}.INFORMATION_SCHEMA.COLUMNS
        WHERE REGEXP_CONTAINS(table_name, r'^(agg|dim)_')
        ORDER BY table_name, ordinal_position`,
      [],
      MAX_ROWS,
      [['table_name', 'STRING'], ['column_name', 'STRING'], ['data_type', 'STRING']],
    );
    const byTable = new Map<string, ReportColumn[]>();
    for (const r of rows) {
      const list = byTable.get(String(r.table_name)) ?? [];
      list.push({ name: String(r.column_name), type: String(r.data_type) });
      byTable.set(String(r.table_name), list);
    }
    metaCache = { at: Date.now(), tables: [...byTable].map(([name, columns]) => ({ name, columns })) };
  }
  return { catalog: process.env.BQ_PROJECT || 'BigQuery', schema: DATASET(), tables: metaCache.tables };
}

// ---------------------------------------------------------------- the rule tree -> a WHERE clause
const BINARY: Record<string, string> = { '=': '=', '!=': '<>', '<': '<', '>': '>', '<=': '<=', '>=': '>=' };
const LIKE: Record<string, [string, (v: string) => string]> = {
  contains: ['LIKE', (v) => `%${v}%`],
  doesNotContain: ['NOT LIKE', (v) => `%${v}%`],
  beginsWith: ['LIKE', (v) => `${v}%`],
  doesNotBeginWith: ['NOT LIKE', (v) => `${v}%`],
  endsWith: ['LIKE', (v) => `%${v}`],
  doesNotEndWith: ['NOT LIKE', (v) => `%${v}`],
};

const quote = (name: string) => `\`${name.replace(/`/g, '')}\``;

/** "table.column" -> `table`.`column` (the name was validated before this is used). */
const qualified = (ref: string) => {
  const i = ref.indexOf('.');
  return `${quote(ref.slice(0, i))}.${quote(ref.slice(i + 1))}`;
};

function paramType(dataType: string): string {
  const t = dataType.toUpperCase();
  if (/^(INT64|INTEGER)/.test(t)) return 'INT64';
  if (/^(FLOAT|NUMERIC|BIGNUMERIC|DECIMAL)/.test(t)) return 'FLOAT64';
  if (t === 'DATE') return 'DATE';
  if (t.startsWith('DATETIME')) return 'DATETIME';
  if (t.startsWith('TIMESTAMP')) return 'TIMESTAMP';
  if (t.startsWith('BOOL')) return 'BOOL';
  return 'STRING';
}

function listOf(value: unknown): string[] {
  const items = Array.isArray(value) ? value : String(value ?? '').split(',');
  return items.map((v) => String(v).trim()).filter((v) => v !== '');
}

function buildWhere(group: any, columns: Map<string, string>, params: Param[], counter: { rules: number }): string {
  if (!group || typeof group !== 'object' || !Array.isArray(group.rules)) throw new Error('The condition tree is not valid.');
  const joiner = group.combinator === 'or' ? ' OR ' : ' AND ';
  const parts: string[] = [];

  for (const rule of group.rules) {
    if (rule && Array.isArray(rule.rules)) {
      const inner = buildWhere(rule, columns, params, counter);
      if (inner) parts.push(`(${inner})`);
      continue;
    }
    if (rule?.disabled) continue;
    if (++counter.rules > MAX_RULES) throw new Error(`Too many conditions (the limit is ${MAX_RULES}).`);

    const field = String(rule?.field ?? '');
    const dataType = columns.get(field);
    if (!dataType) throw new Error(`"${field}" is not a column of the selected tables.`);
    const col = qualified(field);
    const op = String(rule?.operator ?? '');
    const kind = paramType(dataType);

    const bind = (raw: string): string => {
      if (kind === 'INT64' || kind === 'FLOAT64') {
        if (raw.trim() === '' || !Number.isFinite(Number(raw))) throw new Error(`"${raw}" is not a number (column ${field}).`);
      }
      if (kind === 'BOOL' && !/^(true|false)$/i.test(raw)) throw new Error(`Use true or false for column ${field}.`);
      const name = `p${params.length}`;
      params.push({ name, value: raw, type: kind });
      return `@${name}`;
    };
    const need = (n: number): string[] => {
      const vals = listOf(rule.value);
      if (vals.length < n) throw new Error(`Fill in the value for "${field}".`);
      return vals;
    };

    let sql: string;
    if (op === 'null') sql = `${col} IS NULL`;
    else if (op === 'notNull') sql = `${col} IS NOT NULL`;
    else if (op in BINARY) {
      const raw = Array.isArray(rule.value) ? String(rule.value[0] ?? '') : String(rule.value ?? '');
      if (raw === '') throw new Error(`Fill in the value for "${field}".`);
      sql = `${col} ${BINARY[op]} ${bind(raw)}`;
    } else if (op in LIKE) {
      const raw = String(rule.value ?? '');
      if (raw === '') throw new Error(`Fill in the value for "${field}".`);
      const [word, wrap] = LIKE[op];
      const name = `p${params.length}`;
      params.push({ name, value: wrap(raw.replace(/[\\%_]/g, '\\$&')), type: 'STRING' });
      sql = `CAST(${col} AS STRING) ${word} @${name}`;
    } else if (op === 'in' || op === 'notIn') {
      const vals = need(1);
      sql = `${col} ${op === 'in' ? 'IN' : 'NOT IN'} (${vals.map(bind).join(', ')})`;
    } else if (op === 'between' || op === 'notBetween') {
      const vals = need(2);
      sql = `${col} ${op === 'between' ? 'BETWEEN' : 'NOT BETWEEN'} ${bind(vals[0])} AND ${bind(vals[1])}`;
    } else {
      throw new Error(`The operator "${op}" is not supported.`);
    }
    parts.push(sql);
  }

  const joined = parts.join(joiner);
  return joined && group.not ? `NOT (${joined})` : joined;
}

// ---------------------------------------------------------------- run a report
export interface JoinSpec {
  /** the table being joined (every table after the first needs one) */
  table: string;
  type?: string; // inner | left | right | full
  /** column pairs, "table.column" = "table.column": left from an earlier table, right from this one */
  on: Array<{ left: string; right: string }>;
}

export interface ReportRequest {
  /** tables in order: the first is the main table, the others are joined to it */
  tables?: string[];
  table?: string; // one table (older form of the request)
  joins?: JoinSpec[];
  /** "table.column" names; empty = every column of every selected table */
  columns?: string[];
  query?: unknown;
  orderBy?: { column: string; direction?: string } | null;
  limit?: number;
}

const JOIN_TYPES: Record<string, string> = { inner: 'INNER JOIN', left: 'LEFT JOIN', right: 'RIGHT JOIN', full: 'FULL OUTER JOIN' };
const MAX_TABLES = 6;

export async function runReport(req: ReportRequest) {
  const meta = await getReportMeta();
  const names = [...new Set(req.tables?.length ? req.tables : req.table ? [req.table] : [])];
  if (!names.length) throw new Error('Pick at least one table.');
  if (names.length > MAX_TABLES) throw new Error(`Join at most ${MAX_TABLES} tables.`);
  const tables = names.map((n) => {
    const t = meta.tables.find((x) => x.name === n);
    if (!t) throw new Error(`"${n}" is not a Gold table I can read.`);
    return t;
  });

  // every column of every selected table, by its "table.column" name
  const columns = new Map<string, string>();
  for (const t of tables) for (const c of t.columns) columns.set(`${t.name}.${c.name}`, c.type);
  const known = (ref: string, what: string) => {
    if (!columns.has(ref)) throw new Error(`"${ref}" is not a column of the selected tables (${what}).`);
    return ref;
  };

  const fqn = (name: string) => `\`${DATASET()}.${name}\` AS ${quote(name)}`;
  let from = fqn(tables[0].name);
  tables.slice(1).forEach((t, idx) => {
    const join = (req.joins ?? []).find((j) => j.table === t.name);
    if (!join || !join.on?.length) throw new Error(`Say how "${t.name}" is joined: pick the columns that match.`);
    const before = new Set(tables.slice(0, idx + 1).map((x) => x.name));
    const kind = JOIN_TYPES[String(join.type ?? 'inner').toLowerCase()];
    if (!kind) throw new Error(`Unknown join type "${join.type}".`);
    const on = join.on.map((p) => {
      known(p.left, `join of ${t.name}`);
      known(p.right, `join of ${t.name}`);
      if (!before.has(p.left.slice(0, p.left.indexOf('.')))) throw new Error(`Join of ${t.name}: "${p.left}" must be from a table listed before it.`);
      if (p.right.slice(0, p.right.indexOf('.')) !== t.name) throw new Error(`Join of ${t.name}: "${p.right}" must be a column of ${t.name}.`);
      return `${qualified(p.left)} = ${qualified(p.right)}`;
    });
    from += ` ${kind} ${fqn(t.name)} ON ${on.join(' AND ')}`;
  });

  // output columns: the chosen ones (or all), named just by column when that is unique, else table.column
  const chosen = (req.columns?.length ? req.columns : [...columns.keys()]).map((c) => known(c, 'columns to show'));
  const baseCount = new Map<string, number>();
  for (const c of chosen) baseCount.set(c.slice(c.indexOf('.') + 1), (baseCount.get(c.slice(c.indexOf('.') + 1)) ?? 0) + 1);
  const select = chosen
    .map((c) => {
      const base = c.slice(c.indexOf('.') + 1);
      return `${qualified(c)} AS ${quote((baseCount.get(base) ?? 0) > 1 ? c.replace('.', '__') : base)}`;
    })
    .join(', ');

  const params: Param[] = [];
  const where = req.query ? buildWhere(req.query, columns, params, { rules: 0 }) : '';
  let order = '';
  if (req.orderBy?.column) {
    known(req.orderBy.column, 'sort');
    order = ` ORDER BY ${qualified(req.orderBy.column)} ${req.orderBy.direction === 'desc' ? 'DESC' : 'ASC'}`;
  }
  const limit = Math.min(Math.max(Math.floor(Number(req.limit) || DEFAULT_ROWS), 1), MAX_ROWS);
  const whereSql = where ? ` WHERE ${where}` : '';

  const sql = `SELECT ${select} FROM ${from}${whereSql}${order} LIMIT ${limit}`;
  const countSql = `SELECT count(*) AS n FROM ${from}${whereSql}`;

  const started = Date.now();
  const hints = chosen.map((c): [string, string] => {
    const base = c.slice(c.indexOf('.') + 1);
    return [(baseCount.get(base) ?? 0) > 1 ? c.replace('.', '__') : base, columns.get(c) ?? 'STRING'];
  });
  const [result, count] = await Promise.all([runSql(sql, params, limit, hints), runSql(countSql, params, 1, [['n', 'INT64']])]);

  // the SQL as shown to the user: values filled in (display only; Databricks receives them as parameters)
  const shown = (q: string) =>
    q.replace(/@p(\d+)/g, (_m, i) => {
      const p = params[Number(i)];
      return p && !/^(INT64|FLOAT64|BOOL)$/.test(p.type) ? `'${p.value.replace(/'/g, "''")}'` : (p?.value ?? '');
    });

  return {
    tables: names,
    columns: result.columns,
    rows: result.rows,
    matching: Number(count.rows[0]?.n ?? result.rows.length),
    limit,
    sql: shown(sql),
    seconds: Math.round((Date.now() - started) / 100) / 10,
  };
}
