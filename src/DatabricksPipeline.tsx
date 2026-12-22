import React, { useEffect, useState } from 'react';
import { CheckCircle2, Circle, ExternalLink, Loader2, MinusCircle, XCircle } from 'lucide-react';

interface Step {
  id: string;
  label: string;
  state: string;
  durationSeconds: number | null;
}

interface Upload {
  fileName: string;
  sizeBytes: number;
  state: 'uploading' | 'done' | 'failed';
  startedAt: number;
  finishedAt: number | null;
  error: string | null;
}

interface DatabricksStatus {
  configured: boolean;
  upload: Upload | null;
  waitingForTrigger: boolean;
  workspaceUrl: string;
  runId: string | null;
  runUrl: string | null;
  runState: string | null;
  startedAt: string | null;
  startedBy: string | null;
  currentStep: string | null;
  steps: Step[];
}

function StepIcon({ state }: { state: string }) {
  if (state === 'success') return <CheckCircle2 className="h-5 w-5 text-emerald-600" />;
  if (state === 'running') return <Loader2 className="h-5 w-5 animate-spin text-blue-700" />;
  if (state === 'failed') return <XCircle className="h-5 w-5 text-red-600" />;
  if (state === 'skipped') return <MinusCircle className="h-5 w-5 text-slate-400" />;
  return <Circle className="h-5 w-5 text-slate-300" />;
}

const STATE_TEXT: Record<string, string> = {
  success: 'Done',
  running: 'Running now',
  failed: 'Failed',
  skipped: 'Skipped (not run)',
  queued: 'Waiting to start',
  pending: 'Not started',
};

const TRIGGER_TEXT: Record<string, string> = {
  FILE_ARRIVAL: 'started by the file upload',
  ONE_TIME: 'started by hand',
  PERIODIC: 'scheduled',
};

/** The Databricks job for the uploaded file, step by step (read through the server from the Databricks Jobs API). */
export default function DatabricksPipeline() {
  const [status, setStatus] = useState<DatabricksStatus | null>(null);
  const [error, setError] = useState<string | null>(null);

  const refresh = async () => {
    try {
      const res = await fetch('/api/pipeline/databricks');
      const json = await res.json();
      if (!res.ok) throw new Error(json.error || 'Databricks status failed');
      setStatus(json);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Cannot read the Databricks status.');
    }
  };

  useEffect(() => {
    refresh();
    const t = setInterval(refresh, 4000);
    return () => clearInterval(t);
  }, []);

  const current = status?.steps.find((s) => s.id === status.currentStep);
  const failed = status?.steps.find((s) => s.state === 'failed');
  const up = status?.upload;

  let headline = 'No run yet';
  if (status && !status.configured) headline = 'Databricks is not set up';
  else if (up?.state === 'uploading') headline = `Sending ${up.fileName} to the Databricks raw folder...`;
  else if (up?.state === 'failed') headline = `Could not send ${up.fileName} to Databricks`;
  else if (status?.waitingForTrigger) headline = `${up?.fileName} is in Databricks. Waiting for the job to start (about a minute)...`;
  else if (failed) headline = `Stopped at: ${failed.label}`;
  else if (current) headline = `Now running: ${current.label}`;
  else if (status?.runState === 'success') headline = 'Databricks pipeline finished: Bronze → Silver → Gold → Analytics & Insights done';
  else if (status?.runId) headline = `Run ${status.runState ?? ''}`;

  return (
    <section className="border border-slate-200 bg-white p-6">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div>
          <h2 className="font-display text-base font-semibold text-slate-900">Databricks pipeline steps</h2>
          <p
            className={`mt-0.5 text-sm font-medium ${
              failed || up?.state === 'failed' ? 'text-red-700' : current || up?.state === 'uploading' ? 'text-blue-800' : 'text-slate-600'
            }`}
          >
            {headline}
          </p>
          {status?.runId && (
            <p className="mt-0.5 font-mono text-[11px] text-slate-500">
              run {status.runId}
              {status.startedBy ? ` · ${TRIGGER_TEXT[status.startedBy] ?? status.startedBy}` : ''}
              {status.startedAt ? ` · ${new Date(status.startedAt).toLocaleString()}` : ''}
            </p>
          )}
        </div>
        {status?.runUrl && (
          <a
            href={status.runUrl}
            target="_blank"
            rel="noreferrer"
            className="inline-flex items-center gap-1 rounded-md border border-slate-300 bg-white px-3 py-1.5 text-xs font-semibold text-slate-800 hover:bg-slate-50"
          >
            <ExternalLink className="h-3.5 w-3.5" /> Open the run in Databricks
          </a>
        )}
      </div>

      {error && <div className="mt-4 border border-red-300 bg-red-50 px-4 py-3 text-xs text-red-900">{error}</div>}
      {up?.state === 'failed' && up.error && (
        <div className="mt-4 border border-red-300 bg-red-50 px-4 py-3 text-xs text-red-900">{up.error}</div>
      )}
      {status && !status.configured && (
        <div className="mt-4 border border-amber-300 bg-amber-50 px-4 py-3 text-xs text-amber-900">
          Put <span className="font-mono">DATABRICKS_HOST</span> and <span className="font-mono">DATABRICKS_TOKEN</span> in{' '}
          <span className="font-mono">.env</span> and restart the server. Uploads are then copied to Databricks too.
        </div>
      )}

      <ol className="mt-5 grid gap-3 sm:grid-cols-3 lg:grid-cols-5">
        {(status?.steps ?? []).map((s, i) => {
          const active = s.id === status?.currentStep;
          return (
            <li
              key={s.id}
              className={`border p-3 ${
                active
                  ? 'border-blue-600 bg-blue-50'
                  : s.state === 'failed'
                    ? 'border-red-300 bg-red-50'
                    : s.state === 'success'
                      ? 'border-emerald-200 bg-emerald-50/50'
                      : 'border-slate-200 bg-white'
              }`}
            >
              <div className="flex items-center gap-2">
                <StepIcon state={s.state} />
                <span className="text-[11px] font-semibold text-slate-500">STEP {i + 1}</span>
              </div>
              <div className="mt-2 text-sm font-semibold text-slate-900">{s.label}</div>
              <div className="mt-0.5 text-xs text-slate-600">
                {STATE_TEXT[s.state] ?? s.state}
                {s.durationSeconds != null && s.state !== 'pending' ? ` · ${s.durationSeconds}s` : ''}
              </div>
            </li>
          );
        })}
      </ol>
    </section>
  );
}
