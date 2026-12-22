/**
 * Custom report: the UI builds a query with react-querybuilder (columns, conditions, sort, limit) for one Gold table;
 * the server turns it into SQL and runs it on the Databricks SQL warehouse (Statement Execution API).
 *
 * The browser never sends SQL. It sends a structured request (table, columns, a rule tree). Every table and column name
 * is checked against the Gold tables Databricks reports (information_schema), every operator against a fixed list, and
 * every value goes to Databricks as a bound parameter, never inside the SQL text.
 * Settings (environment or .env): DATABRICKS_HOST, DATABRICKS_TOKEN, optional DATABRICKS_WAREHOUSE_ID,
 * LAKEHOUSE_CATALOG, LAKEHOUSE_SCHEMA.
 */

const host = () => (process.env.DATABRICKS_HOST || '').trim().replace(/\/+$/, '');
const token = () => (process.env.DATABRICKS_TOKEN || '').trim();
const CATALOG = () => process.env.LAKEHOUSE_CATALOG || 'workspace';
const SCHEMA = () => process.env.LAKEHOUSE_SCHEMA || 'lakehouse';

const MAX_ROWS = 5000;
const DEFAULT_ROWS = 200;
const MAX_RULES = 50;

async function api(method: string, path: string, body?: unknown): Promise<any> {
  if (!host() || !token()) throw new Error('Set DATABRICKS_HOST and DATABRICKS_TOKEN in .env to build reports from Databricks.');
  let res: Response;
  try {
    res = await fetch(`${host()}${path}`, {
      method,
      headers: { Authorization: `Bearer ${token()}`, 'Content-Type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(60000),
    });
  } catch {
    throw new Error(`Databricks is not reachable at ${host()}.`);
  }
  const text = await res.text();
  if (res.status === 401 || res.status === 403) throw new Error('Databricks rejected the token. Check DATABRICKS_TOKEN in .env.');
  if (!res.ok) throw new Error(`Databricks API ${res.status}: ${text.slice(0, 400)}`);
  return text ? JSON.parse(text) : {};
}

let warehouse: string | null = null;
async function warehouseId(): Promise<string> {
  if (!warehouse) {
    warehouse = process.env.DATABRICKS_WAREHOUSE_ID || '';
    if (!warehouse) {
      const found: any[] = (await api('GET', '/api/2.0/sql/warehouses')).warehouses ?? [];
      if (!found.length) throw new Error('No SQL warehouse found in the Databricks workspace.');
      warehouse = found[0].id as string;
    }
  }
  return warehouse;
}

interface Param {
  name: string;
  value: string;
  type: string;
}

function typed(value: unknown, type: string): unknown {
  if (value == null) return null;
  const t = type.toUpperCase();
  if (/^(TINYINT|SMALLINT|INT|INTEGER|BIGINT|LONG|BYTE|SHORT)$/.test(t)) return Number(value);
  if (/^(FLOAT|DOUBLE|DECIMAL|REAL)/.test(t)) return Number(value);
  if (t === 'BOOLEAN') return String(value).toLowerCase() === 'true';
  return value;
}

/** Runs one statement on the warehouse and returns the columns and typed rows. */
async function runSql(sql: string, params: Param[] = [], rowLimit = MAX_ROWS) {
  const first = await api('POST', '/api/2.0/sql/statements', {
    warehouse_id: await warehouseId(),
    statement: sql,
    catalog: CATALOG(),
    schema: SCHEMA(),
    wait_timeout: '30s',
    on_wait_timeout: 'CONTINUE',
    row_limit: rowLimit,
    parameters: params.length ? params : undefined,
  });
  let st = first;
  const deadline = Date.now() + 5 * 60 * 1000; // a stopped warehouse can take a few minutes to start
  while (['PENDING', 'RUNNING'].includes(st.status?.state)) {
    if (Date.now() > deadline) throw new Error('Databricks took too long to answer (the SQL warehouse may be starting). Try again in a minute.');
    await new Promise((r) => setTimeout(r, 2000));
    st = await api('GET', `/api/2.0/sql/statements/${first.statement_id}`);
  }
  if (st.status?.state !== 'SUCCEEDED') {
    throw new Error(st.status?.error?.message || `The query ended as ${st.status?.state}.`);
  }
  const cols: Array<{ name: string; type_text: string }> = st.manifest?.schema?.columns ?? [];
  const data: unknown[][] = st.result?.data_array ?? [];
  return {
    columns: cols.map((c) => ({ name: c.name, type: c.type_text })),
    rows: data.map((r) => Object.fromEntries(cols.map((c, i) => [c.name, typed(r[i], c.type_text)]))),
    truncated: Boolean(st.manifest?.truncated),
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
         FROM \`${CATALOG()}\`.information_schema.columns
        WHERE table_schema = '${SCHEMA()}' AND table_name RLIKE '^(agg|dim)_'
        ORDER BY table_name, ordinal_position`,
    );
    const byTable = new Map<string, ReportColumn[]>();
    for (const r of rows) {
      const list = byTable.get(String(r.table_name)) ?? [];
      list.push({ name: String(r.column_name), type: String(r.data_type) });
      byTable.set(String(r.table_name), list);
    }
    metaCache = { at: Date.now(), tables: [...byTable].map(([name, columns]) => ({ name, columns })) };
  }
  return { catalog: CATALOG(), schema: SCHEMA(), tables: metaCache.tables };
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
  if (/^(TINYINT|SMALLINT|INT|INTEGER|BYTE|SHORT)$/.test(t)) return 'INT';
  if (/^(BIGINT|LONG)$/.test(t)) return 'BIGINT';
  if (/^(FLOAT|DOUBLE|DECIMAL|REAL)/.test(t)) return 'DOUBLE';
  if (t === 'DATE') return 'DATE';
  if (t.startsWith('TIMESTAMP')) return 'TIMESTAMP';
  if (t === 'BOOLEAN') return 'BOOLEAN';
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
      if (kind === 'INT' || kind === 'BIGINT' || kind === 'DOUBLE') {
        if (raw.trim() === '' || !Number.isFinite(Number(raw))) throw new Error(`"${raw}" is not a number (column ${field}).`);
      }
      if (kind === 'BOOLEAN' && !/^(true|false)$/i.test(raw)) throw new Error(`Use true or false for column ${field}.`);
      const name = `p${params.length}`;
      params.push({ name, value: raw, type: kind });
      return `:${name}`;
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
      sql = `CAST(${col} AS STRING) ${word} :${name}`;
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

  const fqn = (name: string) => `\`${meta.catalog}\`.\`${meta.schema}\`.${quote(name)} AS ${quote(name)}`;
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
      return `${qualified(c)} AS ${quote((baseCount.get(base) ?? 0) > 1 ? c : base)}`;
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
  const [result, count] = await Promise.all([runSql(sql, params, limit), runSql(countSql, params, 1)]);

  // the SQL as shown to the user: values filled in (display only; Databricks receives them as parameters)
  const shown = (q: string) =>
    q.replace(/:p(\d+)/g, (_m, i) => {
      const p = params[Number(i)];
      return p && !/^(INT|BIGINT|DOUBLE|BOOLEAN)$/.test(p.type) ? `'${p.value.replace(/'/g, "''")}'` : (p?.value ?? '');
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
