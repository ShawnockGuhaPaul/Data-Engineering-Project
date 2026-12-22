import React, { useEffect, useRef, useState } from 'react';
import { Download, Loader2, MessageSquarePlus, Send, Sparkles } from 'lucide-react';

interface Answer {
  conversationId: string;
  messageId: string;
  question: string;
  answer: string | null;
  description: string | null;
  sql: string | null;
  columns: Array<{ name: string; type: string }>;
  rows: Array<Record<string, unknown>>;
  totalRows: number;
  suggestions: string[];
  seconds: number;
}

interface Turn {
  question: string;
  answer?: Answer;
  error?: string;
}

const EXAMPLES = [
  'What are the top 10 pickup zones by revenue?',
  'How many trips were there per service?',
  'What is the average pickup wait time by service?',
  'Which payment types are the most common?',
  'Which zones have the highest demand per supply?',
];

const WORKING = ['Reading your question...', 'Writing the SQL...', 'Running it on Databricks...', 'Putting the answer together...'];

/** Genie writes light markdown: **bold** and "- " bullet lines. */
function Rich({ text }: { text: string }) {
  const inline = (s: string) =>
    s.split(/(\*\*[^*]+\*\*)/g).map((part, i) =>
      part.startsWith('**') && part.endsWith('**') ? <strong key={i}>{part.slice(2, -2)}</strong> : <React.Fragment key={i}>{part}</React.Fragment>,
    );
  const blocks: React.ReactNode[] = [];
  let bullets: string[] = [];
  const flush = () => {
    if (bullets.length) {
      blocks.push(
        <ul key={`u${blocks.length}`} className="ml-5 list-disc space-y-0.5">
          {bullets.map((b, i) => (
            <li key={i}>{inline(b)}</li>
          ))}
        </ul>,
      );
      bullets = [];
    }
  };
  for (const line of text.split('\n')) {
    const m = line.match(/^\s*[-*]\s+(.*)$/);
    if (m) bullets.push(m[1]);
    else {
      flush();
      if (line.trim()) blocks.push(<p key={`p${blocks.length}`}>{inline(line)}</p>);
    }
  }
  flush();
  return <div className="space-y-1.5">{blocks}</div>;
}

function show(v: unknown): string {
  if (v == null) return '—';
  if (typeof v === 'number') return v.toLocaleString(undefined, { maximumFractionDigits: 4 });
  return String(v);
}

function downloadCsv(a: Answer) {
  const esc = (v: unknown) => {
    const s = v == null ? '' : String(v);
    return /[",\n\r]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
  };
  const lines = [a.columns.map((c) => esc(c.name)).join(',')];
  for (const r of a.rows) lines.push(a.columns.map((c) => esc(r[c.name])).join(','));
  const url = URL.createObjectURL(new Blob([lines.join('\r\n')], { type: 'text/csv;charset=utf-8' }));
  const link = document.createElement('a');
  link.href = url;
  link.download = 'answer.csv';
  link.click();
  URL.revokeObjectURL(url);
}

/** Ask the Gold tables a question in plain language: Databricks Genie writes and runs the SQL and explains the result. */
export default function AskPanel() {
  const [turns, setTurns] = useState<Turn[]>([]);
  const [text, setText] = useState('');
  const [busy, setBusy] = useState(false);
  const [step, setStep] = useState(0);
  const [conversationId, setConversationId] = useState<string | null>(null);
  const end = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!busy) return;
    setStep(0);
    const t = setInterval(() => setStep((s) => Math.min(s + 1, WORKING.length - 1)), 7000);
    return () => clearInterval(t);
  }, [busy]);

  useEffect(() => {
    end.current?.scrollIntoView({ behavior: 'smooth', block: 'end' });
  }, [turns, busy]);

  const ask = async (question: string) => {
    const q = question.trim();
    if (!q || busy) return;
    setText('');
    setBusy(true);
    setTurns((t) => [...t, { question: q }]);
    try {
      const res = await fetch('/api/ask', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ question: q, conversationId }),
      });
      let json: any;
      try {
        json = await res.json();
      } catch {
        throw new Error('The server does not know the Ask route yet: restart it (npm run dev) and reload the page.');
      }
      if (!res.ok) throw new Error(json.error || 'Genie could not answer.');
      setConversationId(json.conversationId);
      setTurns((t) => t.map((x, i) => (i === t.length - 1 ? { question: q, answer: json } : x)));
    } catch (err) {
      setTurns((t) => t.map((x, i) => (i === t.length - 1 ? { question: q, error: err instanceof Error ? err.message : 'Genie could not answer.' } : x)));
    } finally {
      setBusy(false);
    }
  };

  const reset = () => {
    setTurns([]);
    setConversationId(null);
    setText('');
  };

  const last = turns[turns.length - 1]?.answer;

  return (
    <section className="border border-slate-200 bg-white p-6">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <h2 className="font-display flex items-center gap-2 text-lg font-semibold text-slate-900">
            <Sparkles className="h-4 w-4 text-blue-700" /> Ask AI
          </h2>
          <p className="mt-0.5 text-xs text-slate-500">
            Ask a question about the Gold data in your own words. Databricks Genie writes the SQL, runs it on the Gold tables and explains the result.
            Follow-up questions understand the earlier ones.
          </p>
        </div>
        {turns.length > 0 && (
          <button
            type="button"
            onClick={reset}
            disabled={busy}
            className="inline-flex items-center gap-1 rounded-md border border-slate-300 bg-white px-3 py-1.5 text-xs font-semibold text-slate-800 hover:bg-slate-50 disabled:opacity-50"
          >
            <MessageSquarePlus className="h-3.5 w-3.5" /> New conversation
          </button>
        )}
      </div>

      {turns.length === 0 && (
        <div className="mt-5">
          <div className="text-[11px] font-semibold uppercase tracking-wide text-slate-400">Try one of these</div>
          <div className="mt-2 flex flex-wrap gap-2">
            {EXAMPLES.map((e) => (
              <button
                key={e}
                type="button"
                onClick={() => ask(e)}
                disabled={busy}
                className="rounded-full border border-slate-300 bg-white px-3 py-1.5 text-xs text-slate-700 hover:border-blue-500 hover:bg-blue-50 disabled:opacity-50"
              >
                {e}
              </button>
            ))}
          </div>
        </div>
      )}

      <div className="mt-5 space-y-5">
        {turns.map((t, i) => (
          <div key={i} className="space-y-3">
            <div className="flex justify-end">
              <div className="max-w-[85%] rounded-2xl rounded-tr-sm bg-blue-700 px-4 py-2 text-sm text-white">{t.question}</div>
            </div>

            {t.error && <div className="border border-red-300 bg-red-50 px-4 py-3 text-xs text-red-900">{t.error}</div>}

            {!t.answer && !t.error && (
              <div className="flex items-center gap-2 text-xs text-slate-500">
                <Loader2 className="h-4 w-4 animate-spin text-blue-700" /> {WORKING[step]}
                <span className="text-slate-400">(this takes about half a minute)</span>
              </div>
            )}

            {t.answer && (
              <div className="rounded-lg border border-slate-200 bg-slate-50/60 p-4">
                {t.answer.answer ? (
                  <div className="text-sm text-slate-900">
                    <Rich text={t.answer.answer} />
                  </div>
                ) : (
                  t.answer.description && <p className="text-sm text-slate-900">{t.answer.description}</p>
                )}

                {t.answer.columns.length > 0 && (
                  <div className="mt-3">
                    <div className="mb-1 flex items-center justify-between">
                      <span className="text-[11px] text-slate-500">
                        {t.answer.rows.length.toLocaleString()}
                        {t.answer.totalRows > t.answer.rows.length ? ` of ${t.answer.totalRows.toLocaleString()}` : ''} rows · {t.answer.seconds}s
                      </span>
                      <button
                        type="button"
                        onClick={() => downloadCsv(t.answer!)}
                        className="inline-flex items-center gap-1 text-[11px] font-semibold text-blue-700 hover:underline"
                      >
                        <Download className="h-3 w-3" /> CSV
                      </button>
                    </div>
                    <div className="max-h-72 overflow-auto rounded-md border border-slate-200 bg-white">
                      <table className="w-full border-collapse text-left text-xs">
                        <thead>
                          <tr>
                            {t.answer.columns.map((c) => (
                              <th key={c.name} className="sticky top-0 whitespace-nowrap border-b border-slate-200 bg-slate-100 px-3 py-2 font-mono text-[11px] font-semibold text-slate-700">
                                {c.name}
                              </th>
                            ))}
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-slate-100">
                          {t.answer.rows.map((r, ri) => (
                            <tr key={ri} className="hover:bg-slate-50">
                              {t.answer!.columns.map((c) => (
                                <td key={c.name} className={`whitespace-nowrap px-3 py-1.5 font-mono text-[11px] text-slate-800 ${typeof r[c.name] === 'number' ? 'text-right tabular-nums' : ''}`}>
                                  {show(r[c.name])}
                                </td>
                              ))}
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  </div>
                )}

                {t.answer.sql && (
                  <details className="mt-3">
                    <summary className="cursor-pointer text-[11px] font-semibold text-slate-600">The SQL Genie used</summary>
                    <pre className="mt-1 overflow-auto border border-slate-200 bg-white p-3 font-mono text-[11px] text-slate-800">{t.answer.sql}</pre>
                  </details>
                )}
              </div>
            )}
          </div>
        ))}
        <div ref={end} />
      </div>

      {last && last.suggestions.length > 0 && !busy && (
        <div className="mt-4">
          <div className="text-[11px] font-semibold uppercase tracking-wide text-slate-400">You could also ask</div>
          <div className="mt-2 flex flex-wrap gap-2">
            {last.suggestions.map((s) => (
              <button
                key={s}
                type="button"
                onClick={() => ask(s)}
                className="rounded-full border border-slate-300 bg-white px-3 py-1.5 text-xs text-slate-700 hover:border-blue-500 hover:bg-blue-50"
              >
                {s}
              </button>
            ))}
          </div>
        </div>
      )}

      <form
        className="mt-5 flex gap-2"
        onSubmit={(e) => {
          e.preventDefault();
          ask(text);
        }}
      >
        <input
          value={text}
          onChange={(e) => setText(e.target.value)}
          disabled={busy}
          maxLength={1000}
          placeholder={turns.length ? 'Ask a follow-up question...' : 'Ask a question, for example: which zones earn the most revenue?'}
          className="flex-1 rounded-md border border-slate-300 bg-white px-3 py-2.5 text-sm text-slate-900 focus:border-blue-600 focus:outline-none focus:ring-1 focus:ring-blue-600 disabled:opacity-60"
        />
        <button
          type="submit"
          disabled={busy || !text.trim()}
          className="inline-flex items-center gap-2 rounded-md bg-blue-700 px-5 py-2.5 text-xs font-semibold text-white shadow-sm hover:bg-blue-800 disabled:opacity-50"
        >
          {busy ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : <Send className="h-3.5 w-3.5" />}
          Ask
        </button>
      </form>
    </section>
  );
}
