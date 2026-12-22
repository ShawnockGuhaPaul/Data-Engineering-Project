/**
 * Ask the Gold tables a question in plain language, answered by Databricks Genie (AI/BI Genie).
 *
 * Genie turns the question into SQL over the tables of its space (workspace.lakehouse.agg_* / dim_*), runs it on the SQL
 * warehouse and writes a short answer. This module talks to the Genie Conversation API: start a conversation (or add a
 * message to one), wait until the message is complete, then fetch the answer text, the SQL and the result rows.
 * Set the space up once with: python databricks/create_genie_space.py
 * Settings (environment or .env): DATABRICKS_HOST, DATABRICKS_TOKEN, optional DATABRICKS_GENIE_SPACE_ID (otherwise the
 * space titled "Ride-sharing lakehouse" is used).
 */

const SPACE_TITLE = 'Ride-sharing lakehouse';
const host = () => (process.env.DATABRICKS_HOST || '').trim().replace(/\/+$/, '');
const token = () => (process.env.DATABRICKS_TOKEN || '').trim();
const MAX_ROWS = 500;

export const genieConfigured = () => Boolean(host() && token());

async function api(method: string, path: string, body?: unknown): Promise<any> {
  if (!genieConfigured()) throw new Error('Set DATABRICKS_HOST and DATABRICKS_TOKEN in .env to ask questions with Databricks Genie.');
  let lastError = 'unknown error';
  for (let attempt = 0; attempt < 3; attempt++) {
    let res: Response;
    try {
      res = await fetch(`${host()}${path}`, {
        method,
        headers: { Authorization: `Bearer ${token()}`, 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(60000),
      });
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
      await new Promise((r) => setTimeout(r, 1500 * (attempt + 1))); // a dropped connection: try again
      continue;
    }
    const text = await res.text();
    if (res.status === 401 || res.status === 403) throw new Error('Databricks rejected the token. Check DATABRICKS_TOKEN in .env.');
    if (!res.ok) throw new Error(`Databricks API ${res.status}: ${text.slice(0, 400)}`);
    return text ? JSON.parse(text) : {};
  }
  throw new Error(`Databricks is not reachable at ${host()} (${lastError}).`);
}

let spaceId: string | null = null;
async function space(): Promise<string> {
  if (process.env.DATABRICKS_GENIE_SPACE_ID) return process.env.DATABRICKS_GENIE_SPACE_ID.trim();
  if (!spaceId) {
    const list: any[] = (await api('GET', '/api/2.0/genie/spaces')).spaces ?? [];
    const found = list.find((s) => s.title === SPACE_TITLE);
    if (!found) throw new Error(`There is no Genie space called "${SPACE_TITLE}" yet. Create it once with: python databricks/create_genie_space.py`);
    spaceId = found.space_id as string;
  }
  return spaceId;
}

function typed(value: unknown, type: string): unknown {
  if (value == null) return null;
  const t = type.toUpperCase();
  if (/^(BYTE|SHORT|INT|INTEGER|LONG|BIGINT|SMALLINT|TINYINT|FLOAT|DOUBLE|DECIMAL|REAL)/.test(t)) return Number(value);
  if (t === 'BOOLEAN') return String(value).toLowerCase() === 'true';
  return value;
}

export interface GenieAnswer {
  conversationId: string;
  messageId: string;
  question: string;
  /** Genie's written answer */
  answer: string | null;
  /** what Genie understood, in one sentence */
  description: string | null;
  sql: string | null;
  columns: Array<{ name: string; type: string }>;
  rows: Array<Record<string, unknown>>;
  totalRows: number;
  suggestions: string[];
  seconds: number;
}

const TERMINAL = new Set(['COMPLETED', 'FAILED', 'CANCELLED', 'QUERY_RESULT_EXPIRED']);

/** Ask one question. Pass the conversationId of an earlier answer to ask a follow-up in the same conversation. */
export async function askGenie(question: string, conversationId?: string | null): Promise<GenieAnswer> {
  const text = String(question ?? '').trim();
  if (!text) throw new Error('Type a question first.');
  if (text.length > 1000) throw new Error('The question is too long (1000 characters at most).');

  const started = Date.now();
  const sp = await space();
  let cid = conversationId || '';
  let mid = '';
  if (cid) {
    const res = await api('POST', `/api/2.0/genie/spaces/${sp}/conversations/${encodeURIComponent(cid)}/messages`, { content: text });
    mid = res.message_id ?? res.id;
  } else {
    const res = await api('POST', `/api/2.0/genie/spaces/${sp}/start-conversation`, { content: text });
    cid = res.conversation_id ?? res.message?.conversation_id;
    mid = res.message_id ?? res.message?.id;
  }
  if (!cid || !mid) throw new Error('Genie did not start the conversation.');

  const base = `/api/2.0/genie/spaces/${sp}/conversations/${encodeURIComponent(cid)}/messages/${encodeURIComponent(mid)}`;
  let msg: any = {};
  const deadline = Date.now() + 5 * 60 * 1000; // a sleeping SQL warehouse can take a few minutes to start
  while (Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 2000));
    msg = await api('GET', base);
    if (TERMINAL.has(msg.status)) break;
  }
  if (!TERMINAL.has(msg.status)) throw new Error('Genie took too long to answer. Try again in a minute.');
  if (msg.status !== 'COMPLETED') {
    const why = msg.error?.error || msg.error?.message || msg.status;
    throw new Error(`Genie could not answer this question (${why}). Try rephrasing it.`);
  }

  const attachments: any[] = msg.attachments ?? [];
  const textPart = attachments.find((a) => a.text)?.text?.content ?? null;
  const queryPart = attachments.find((a) => a.query);
  const suggestions: string[] = attachments.find((a) => a.suggested_questions)?.suggested_questions?.questions ?? [];

  let columns: GenieAnswer['columns'] = [];
  let rows: GenieAnswer['rows'] = [];
  let totalRows = 0;
  if (queryPart) {
    try {
      const result = await api('GET', `${base}/attachments/${queryPart.attachment_id}/query-result`);
      const sr = result.statement_response ?? {};
      const cols: Array<{ name: string; type_text?: string; type_name?: string }> = sr.manifest?.schema?.columns ?? [];
      const data: unknown[][] = sr.result?.data_array ?? [];
      columns = cols.map((c) => ({ name: c.name, type: c.type_text ?? c.type_name ?? 'STRING' }));
      totalRows = Number(sr.manifest?.total_row_count ?? data.length);
      rows = data.slice(0, MAX_ROWS).map((r) => Object.fromEntries(cols.map((c, i) => [c.name, typed(r[i], c.type_text ?? c.type_name ?? 'STRING')])));
    } catch {
      /* the answer and the SQL are still useful without the rows */
    }
  }

  return {
    conversationId: cid,
    messageId: mid,
    question: text,
    answer: textPart,
    description: queryPart?.query?.description ?? null,
    sql: queryPart?.query?.query ?? null,
    columns,
    rows,
    totalRows,
    suggestions,
    seconds: Math.round((Date.now() - started) / 100) / 10,
  };
}
