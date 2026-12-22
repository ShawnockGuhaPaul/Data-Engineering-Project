import React, { useEffect, useRef, useState } from 'react';
import { CheckCircle2, ChevronDown, ChevronRight, Circle, Loader2, Upload, XCircle, MinusCircle, ExternalLink } from 'lucide-react';

interface Step {
  id: string;
  label: string;
  state: string;
  durationSeconds: number | null;
}

interface RunStatus {
  airflowUrl: string;
  runId: string | null;
  runState: string | null;
  startedAt: string | null;
  currentStep: string | null;
  steps: Step[];
  gridUrl: string;
}

const ACCEPT = '.parquet,.csv';

interface BuiltFile {
  fileName: string;
  sizeBytes: number;
  modifiedAt: string;
  status: 'complete' | 'bronze' | 'new';
  bronzeBatch: string | null;
  bronzeRows: number | null;
  bronzeAt: string | null;
}

interface BuiltInfo {
  files: BuiltFile[];
  silverTables: string[];
  goldTables: string[];
}

const FILE_STATUS: Record<BuiltFile['status'], { label: string; style: string }> = {
  complete: { label: 'Built (Bronze → Gold)', style: 'bg-emerald-100 text-emerald-800' },
  bronze: { label: 'In Bronze only', style: 'bg-amber-100 text-amber-800' },
  new: { label: 'Not loaded yet', style: 'bg-slate-100 text-slate-600' },
};

const fmtSize = (b: number) => (b >= 1e9 ? `${(b / 1e9).toFixed(2)} GB` : b >= 1e6 ? `${(b / 1e6).toFixed(1)} MB` : `${Math.max(1, Math.round(b / 1e3))} KB`);


function StepIcon({ state }: { state: string }) {
  if (state === 'success') return <CheckCircle2 className="h-5 w-5 text-emerald-600" />;
  if (state === 'running') return <Loader2 className="h-5 w-5 animate-spin text-blue-700" />;
  if (state === 'retry') return <Loader2 className="h-5 w-5 animate-spin text-amber-600" />;
  if (state === 'failed') return <XCircle className="h-5 w-5 text-red-600" />;
  if (state === 'skipped') return <MinusCircle className="h-5 w-5 text-slate-400" />;
  return <Circle className="h-5 w-5 text-slate-300" />;
}

const STATE_TEXT: Record<string, string> = {
  success: 'Done',
  running: 'Running now',
  retry: 'Retrying',
  failed: 'Failed',
  skipped: 'Skipped (not run)',
  queued: 'Waiting to start',
  pending: 'Not started',
};

export default function PipelinePanel() {
  const [status, setStatus] = useState<RunStatus | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [uploading, setUploading] = useState(false);
  const [progress, setProgress] = useState(0);
  const [message, setMessage] = useState<{ type: 'ok' | 'err' | 'info'; text: string } | null>(null);
  const [dragging, setDragging] = useState(false);
  const [showAirflow, setShowAirflow] = useState(true);
  const [airflowFrame, setAirflowFrame] = useState<string>('');
  const [built, setBuilt] = useState<BuiltInfo | null>(null);
  const [filesOpen, setFilesOpen] = useState(true);
  const watchRun = useRef<string | undefined>(undefined);
  const input = useRef<HTMLInputElement>(null);

  const refresh = async () => {
    try {
      const q = watchRun.current ? `?run=${encodeURIComponent(watchRun.current)}` : '';
      const res = await fetch(`/api/pipeline/status${q}`);
      const json = await res.json();
      if (!res.ok) throw new Error(json.error || 'Airflow status failed');
      setStatus(json);
      setError(null);
      // Airflow runs on the same machine; reach it with the host name this page was opened with
      const url = new URL(json.gridUrl);
      url.hostname = window.location.hostname || url.hostname;
      setAirflowFrame(url.toString());
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Cannot read the Airflow status.');
    }
  };

  const refreshFiles = async () => {
    try {
      const res = await fetch('/api/pipeline/files');
      if (res.ok) setBuilt(await res.json());
    } catch {
      /* the status panel reports connection problems */
    }
  };

  useEffect(() => {
    refreshFiles();
    if (!filesOpen) return;
    const t = setInterval(refreshFiles, 5000);
    return () => clearInterval(t);
  }, [filesOpen]);

  useEffect(() => {
    refresh();
    const t = setInterval(refresh, 3000);
    return () => clearInterval(t);
  }, []);

  const upload = (file: File) => {
    setMessage(null);
    setUploading(true);
    setProgress(0);
    const xhr = new XMLHttpRequest();
    xhr.open('POST', `/api/pipeline/upload?name=${encodeURIComponent(file.name)}`);
    xhr.setRequestHeader('Content-Type', 'application/octet-stream');
    xhr.upload.onprogress = (e) => e.lengthComputable && setProgress(Math.round((e.loaded / e.total) * 100));
    xhr.onload = () => {
      setUploading(false);
      let json: any = {};
      try { json = JSON.parse(xhr.responseText); } catch { /* not JSON */ }
      if (xhr.status >= 200 && xhr.status < 300) {
        watchRun.current = json.runId ?? undefined;
        setShowAirflow(true);
        setMessage(
          json.warning
            ? { type: 'info', text: json.warning }
            : { type: 'ok', text: `${json.fileName} uploaded (${(json.sizeBytes / 1e6).toFixed(1)} MB). The pipeline has started.` },
        );
        refresh();
      } else {
        setMessage({ type: 'err', text: json.error || `Upload failed (${xhr.status}).` });
      }
    };
    xhr.onerror = () => {
      setUploading(false);
      setMessage({ type: 'err', text: 'Upload failed: cannot reach the server.' });
    };
    xhr.send(file);
  };

  const pick = (files: FileList | null) => {
    if (files && files[0]) upload(files[0]);
    if (input.current) input.current.value = '';
  };

  const current = status?.steps.find((s) => s.id === status.currentStep);
  const failed = status?.steps.find((s) => s.state === 'failed');
  const headline = !status?.runId
    ? 'No run yet'
    : failed
      ? `Stopped at: ${failed.label}`
      : current
        ? `Now running: ${current.label}`
        : status.runState === 'success'
          ? 'Pipeline finished: Bronze → Silver → Gold done'
          : `Run ${status.runState ?? ''}`;

  return (
    <div className="space-y-6">
      {/* Upload */}
      <section className="border border-slate-200 bg-white p-6">
        <h1 className="font-display text-lg font-semibold text-slate-900">Upload a raw file</h1>
        <p className="mt-1 text-sm text-slate-600">
          Yellow, green or High Volume FHV <span className="font-mono">.parquet</span>, <span className="font-mono">taxi_zone_lookup.csv</span> or{' '}
          <span className="font-mono">train.csv</span>. The file is saved in <span className="font-mono">data/raw</span> and the Airflow pipeline starts at once.
        </p>

        <div
          onDragOver={(e) => { e.preventDefault(); setDragging(true); }}
          onDragLeave={() => setDragging(false)}
          onDrop={(e) => { e.preventDefault(); setDragging(false); pick(e.dataTransfer.files); }}
          onClick={() => !uploading && input.current?.click()}
          className={`mt-4 flex cursor-pointer flex-col items-center justify-center gap-2 border-2 border-dashed px-6 py-10 text-center transition-colors ${
            dragging ? 'border-blue-600 bg-blue-50' : 'border-slate-300 bg-slate-50 hover:bg-slate-100'
          }`}
        >
          <Upload className="h-7 w-7 text-blue-700" />
          <div className="text-sm font-medium text-slate-800">
            {uploading ? `Uploading… ${progress}%` : 'Drop a file here, or click to choose'}
          </div>
          {uploading && (
            <div className="h-2 w-64 overflow-hidden bg-slate-200">
              <div className="h-full bg-blue-700" style={{ width: `${progress}%` }} />
            </div>
          )}
          <input ref={input} type="file" accept={ACCEPT} className="hidden" onChange={(e) => pick(e.target.files)} />
        </div>

        {message && (
          <div
            className={`mt-4 border px-4 py-3 text-xs font-medium ${
              message.type === 'err'
                ? 'border-red-300 bg-red-50 text-red-900'
                : message.type === 'ok'
                  ? 'border-emerald-300 bg-emerald-50 text-emerald-900'
                  : 'border-amber-300 bg-amber-50 text-amber-900'
            }`}
          >
            {message.text}
          </div>
        )}
      </section>

      {/* Steps */}
      <section className="border border-slate-200 bg-white p-6">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="font-display text-base font-semibold text-slate-900">Pipeline steps</h2>
            <p className={`mt-0.5 text-sm font-medium ${failed ? 'text-red-700' : current ? 'text-blue-800' : 'text-slate-600'}`}>
              {headline}
            </p>
          </div>
          {status?.runId && (
            <span className="font-mono text-[11px] text-slate-500">{status.runId}</span>
          )}
        </div>

        {error && (
          <div className="mt-4 border border-red-300 bg-red-50 px-4 py-3 text-xs text-red-900">{error}</div>
        )}

        <ol className="mt-5 grid gap-3 sm:grid-cols-3 lg:grid-cols-6">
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

      {/* Which files are already built */}
      <section className="border border-slate-200 bg-white p-6">
        <button
          type="button"
          onClick={() => setFilesOpen((v) => !v)}
          aria-expanded={filesOpen}
          className="flex w-full items-center justify-between gap-2 text-left"
        >
          <span className="flex items-center gap-2">
            {filesOpen ? <ChevronDown className="h-4 w-4 text-slate-500" /> : <ChevronRight className="h-4 w-4 text-slate-500" />}
            <span className="font-display text-base font-semibold text-slate-900">Files already built</span>
          </span>
          <span className="font-mono text-[11px] text-slate-500">
            {built
              ? `${built.files.filter((f) => f.status === 'complete').length} of ${built.files.length} files built`
              : 'loading...'}
          </span>
        </button>

        {filesOpen && (
          <div className="mt-4">
            {!built || built.files.length === 0 ? (
              <div className="border border-dashed border-slate-200 bg-slate-50 p-6 text-center text-xs text-slate-500">
                No supported files in data/raw yet. Upload one above.
              </div>
            ) : (
              <div className="max-h-72 overflow-auto border border-slate-200">
                <table className="w-full border-collapse text-left text-xs">
                  <thead>
                    <tr className="text-slate-500">
                      {['File', 'Size', 'Status', 'Bronze batch', 'Bronze rows'].map((h) => (
                        <th key={h} className="sticky top-0 border-b border-slate-200 bg-white px-3 py-2 font-medium whitespace-nowrap">
                          {h}
                        </th>
                      ))}
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100">
                    {built.files.map((f) => (
                      <tr key={f.fileName} className="hover:bg-slate-50">
                        <td className="px-3 py-2 font-mono text-[11px] text-slate-900">{f.fileName}</td>
                        <td className="px-3 py-2 font-mono text-[11px] whitespace-nowrap tabular-nums text-slate-700">{fmtSize(f.sizeBytes)}</td>
                        <td className="px-3 py-2 whitespace-nowrap">
                          <span className={`rounded px-1.5 py-0.5 text-[10px] font-semibold ${FILE_STATUS[f.status].style}`}>
                            {FILE_STATUS[f.status].label}
                          </span>
                        </td>
                        <td className="px-3 py-2 font-mono text-[11px] text-slate-600">{f.bronzeBatch ?? '—'}</td>
                        <td className="px-3 py-2 font-mono text-[11px] tabular-nums text-slate-600">
                          {f.bronzeRows != null ? f.bronzeRows.toLocaleString() : '—'}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}

            {built && (
              <div className="mt-3 grid gap-2 text-[11px] text-slate-600 sm:grid-cols-2">
                <div>
                  <span className="font-semibold text-slate-800">Silver tables:</span>{' '}
                  <span className="font-mono">{built.silverTables.length ? built.silverTables.join(', ') : 'none yet'}</span>
                </div>
                <div>
                  <span className="font-semibold text-slate-800">Gold tables:</span>{' '}
                  <span className="font-mono">{built.goldTables.length ? built.goldTables.join(', ') : 'none yet'}</span>
                </div>
              </div>
            )}
          </div>
        )}
      </section>

      {/* Airflow screen */}
      <section className="border border-slate-200 bg-white p-6">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="font-display text-base font-semibold text-slate-900">Airflow</h2>
            <p className="mt-0.5 text-xs text-slate-500">
              The Airflow screen for this run. Sign in there once if it asks for a login.
            </p>
          </div>
          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={() => setShowAirflow((v) => !v)}
              className="rounded-md border border-slate-300 bg-white px-3 py-1.5 text-xs font-semibold text-slate-800 hover:bg-slate-50"
            >
              {showAirflow ? 'Hide' : 'Show'} Airflow screen
            </button>
            {airflowFrame && (
              <a
                href={airflowFrame}
                target="_blank"
                rel="noreferrer"
                className="inline-flex items-center gap-1 rounded-md border border-slate-300 bg-white px-3 py-1.5 text-xs font-semibold text-slate-800 hover:bg-slate-50"
              >
                <ExternalLink className="h-3.5 w-3.5" /> Open in new tab
              </a>
            )}
          </div>
        </div>
        {showAirflow && airflowFrame && (
          <iframe
            key={status?.runId ?? 'airflow'}
            title="Airflow"
            src={airflowFrame}
            className="mt-4 h-[640px] w-full border border-slate-200"
          />
        )}
      </section>
    </div>
  );
}
