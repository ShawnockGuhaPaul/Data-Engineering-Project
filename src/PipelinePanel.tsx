import React, { useRef, useState } from 'react';
import DatabricksPipeline from './DatabricksPipeline';
import { Upload } from 'lucide-react';

const ACCEPT = '.parquet,.csv';

/** Upload a raw file (it goes to the Databricks raw folder) and watch the Databricks pipeline steps. */
export default function PipelinePanel() {
  const [uploading, setUploading] = useState(false);
  const [progress, setProgress] = useState(0);
  const [message, setMessage] = useState<{ type: 'ok' | 'err' | 'info'; text: string } | null>(null);
  const [dragging, setDragging] = useState(false);
  const input = useRef<HTMLInputElement>(null);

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
        setMessage(
          json.databricks
            ? {
                type: 'ok',
                text: `${json.fileName} uploaded (${(json.sizeBytes / 1e6).toFixed(1)} MB). It is being sent to Databricks, which then starts its pipeline.`,
              }
            : {
                type: 'info',
                text: `${json.fileName} uploaded, but Databricks is not set up (DATABRICKS_HOST / DATABRICKS_TOKEN in .env), so nothing was sent.`,
              },
        );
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

  return (
    <div className="space-y-6">
      {/* Upload */}
      <section className="border border-slate-200 bg-white p-6">
        <h1 className="font-display text-lg font-semibold text-slate-900">Upload a raw file</h1>
        <p className="mt-1 text-sm text-slate-600">
          Yellow, green or High Volume FHV <span className="font-mono">.parquet</span>, <span className="font-mono">taxi_zone_lookup.csv</span> or{' '}
          <span className="font-mono">train.csv</span>. The file is sent to the Databricks raw folder, where the Databricks pipeline starts by itself.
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

      {/* Databricks: the uploaded file, step by step */}
      <DatabricksPipeline />
    </div>
  );
}
