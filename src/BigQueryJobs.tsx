import React, { useEffect, useState } from 'react';

interface Job {
  jobId: string;
  step: string | null;
  kind: string;
  statement: string | null;
  destination: string | null;
  state: 'running' | 'success' | 'failed';
  error: string | null;
  createdAt: string;
  durationSeconds: number | null;
  gigabytesProcessed: number | null;
}

export interface Step {
  id: string;
  label: string;
  state: string;
  jobs: number;
  durationSeconds: number | null;
  gigabytes: number | null;
}

export interface Status {
  since: string;
  steps: Step[];
  jobs: Job[];
}

const STEP_LABEL: Record<string, string> = {
  bronze_ingest: 'Bronze',
  silver: 'Silver',
  gold: 'Gold',
  analytics_insights: 'Analytics & Insights',
};

/** BigQuery's own job history for the run (polled), summarised per pipeline step. */
export function useBigQueryStatus(since: string | null) {
  const [status, setStatus] = useState<Status | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let alive = true;
    const refresh = async () => {
      try {
        const res = await fetch(`/api/pipeline/bigquery${since ? `?since=${encodeURIComponent(since)}` : ''}`);
        let json: any;
        try {
          json = await res.json();
        } catch {
          throw new Error('The server does not know the BigQuery status yet: restart it (npm run dev) and reload the page.');
        }
        if (!res.ok) throw new Error(json.error || 'BigQuery status failed');
        if (alive) {
          setStatus(json);
          setError(null);
        }
      } catch (err) {
        if (alive) setError(err instanceof Error ? err.message : 'Cannot read the BigQuery status.');
      }
    };
    refresh();
    const t = setInterval(refresh, 8000);
    return () => {
      alive = false;
      clearInterval(t);
    };
  }, [since]);

  return { status, error };
}

/** One line for a step card: what BigQuery says about that step's jobs. */
export function bigQueryLine(step: Step | undefined): string | null {
  if (!step || step.state === 'pending') return null;
  const state = step.state === 'success' ? 'done' : step.state === 'running' ? 'running' : 'failed';
  return `BigQuery: ${state} · ${step.jobs} job${step.jobs === 1 ? '' : 's'}${step.gigabytes ? ` · ${step.gigabytes.toFixed(2)} GB` : ''}`;
}

/** The individual BigQuery jobs, collapsed under the pipeline steps. */
export function BigQueryJobTable({ status, error }: { status: Status | null; error: string | null }) {
  return (
    <details className="mt-4 border border-slate-200 p-3">
      <summary className="cursor-pointer text-xs font-semibold text-slate-800">
        BigQuery jobs{status ? ` (${status.jobs.length})` : ''}
        <span className="ml-2 font-normal text-slate-500">read from BigQuery's own job history</span>
      </summary>
      {error && <div className="mt-3 border border-red-300 bg-red-50 px-4 py-3 text-xs text-red-900">{error}</div>}
      {status && status.jobs.length > 0 && (
        <div className="mt-3 max-h-64 overflow-auto border border-slate-200">
          <table className="w-full border-collapse text-left text-xs">
            <thead>
              <tr className="text-slate-500">
                {['Started', 'Step', 'Job', 'Writes to', 'Status', 'Time'].map((h) => (
                  <th key={h} className="sticky top-0 whitespace-nowrap border-b border-slate-200 bg-white px-3 py-2 font-medium">
                    {h}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {status.jobs.map((j) => (
                <tr key={j.jobId} className="hover:bg-slate-50">
                  <td className="whitespace-nowrap px-3 py-1.5 font-mono text-[11px] text-slate-600">{new Date(j.createdAt).toLocaleTimeString()}</td>
                  <td className="whitespace-nowrap px-3 py-1.5 text-slate-800">{j.step ? STEP_LABEL[j.step] : 'Other'}</td>
                  <td className="whitespace-nowrap px-3 py-1.5 font-mono text-[11px] text-slate-700">{j.statement ?? j.kind}</td>
                  <td className="px-3 py-1.5 font-mono text-[11px] text-slate-700">{j.destination ?? '—'}</td>
                  <td className="px-3 py-1.5">
                    <span
                      title={j.error ?? undefined}
                      className={`rounded px-1.5 py-0.5 text-[10px] font-semibold ${
                        j.state === 'success' ? 'bg-emerald-100 text-emerald-800' : j.state === 'failed' ? 'bg-red-100 text-red-800' : 'bg-blue-100 text-blue-800'
                      }`}
                    >
                      {j.state === 'success' ? 'Done' : j.state === 'failed' ? 'Failed' : 'Running'}
                    </span>
                  </td>
                  <td className="whitespace-nowrap px-3 py-1.5 font-mono text-[11px] tabular-nums text-slate-600">
                    {j.durationSeconds != null ? `${j.durationSeconds}s` : '—'}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {status && status.jobs.length === 0 && !error && (
        <div className="mt-3 text-xs text-slate-500">BigQuery has not run any job for this pipeline yet.</div>
      )}
    </details>
  );
}
