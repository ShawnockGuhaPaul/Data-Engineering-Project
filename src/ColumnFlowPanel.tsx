import React, { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { FLOW_SOURCES, computeEdges, nodeId } from './columnFlowData';

const KIND_COLOR: Record<string, string> = {
  src: '#8a8982',
  copy: '#4f7f5a',
  cast: '#2f6fb0',
  calc: '#c0661a',
  add: '#7b4fb0',
  nul: '#9a9a9a',
  tbl: '#1d1d1b',
};

const LEGEND: Array<[string, string]> = [
  ['src', 'Source column'],
  ['copy', 'Copied unchanged'],
  ['cast', 'Typed / renamed'],
  ['calc', 'Calculated'],
  ['add', 'Added (constant / lineage)'],
  ['nul', 'NULL placeholder (dashed)'],
  ['tbl', 'Table name (Gold dimensions and summaries)'],
];

interface Geo {
  w: number;
  h: number;
  paths: Array<{ d: string; color: string }>;
}

/** The data flow: how each column moves from the raw file through Bronze and Silver to Gold. Hover a column to trace it. */
export default function ColumnFlowPanel() {
  const keys = Object.keys(FLOW_SOURCES);
  const [cur, setCur] = useState(keys[0]);
  const [hover, setHover] = useState<string | null>(null);
  const [geo, setGeo] = useState<Geo>({ w: 0, h: 0, paths: [] });
  const [scale, setScale] = useState(1);
  const wrap = useRef<HTMLDivElement>(null);
  const board = useRef<HTMLDivElement>(null);
  const nodeEls = useRef(new Map<string, HTMLDivElement>());

  const src = FLOW_SOURCES[cur];
  const edges = useMemo(() => computeEdges(src), [src]);
  const kinds = useMemo(() => {
    const m = new Map<string, string>();
    src.layers.forEach((L, i) => L.nodes.forEach((n) => m.set(nodeId(i, n.l), n.k)));
    return m;
  }, [src]);
  // columns nothing downstream reads (Silver and earlier): shown faded with a red right edge
  const ends = useMemo(() => {
    const used = new Set(edges.map((e) => e.from));
    const out = new Set<string>();
    src.layers.forEach((L, i) => {
      if (L.g) return;
      L.nodes.forEach((n) => {
        if (!used.has(nodeId(i, n.l)) && !/partition|filter|rule|lineage/.test(n.n)) out.add(nodeId(i, n.l));
      });
    });
    return out;
  }, [src, edges]);

  // the whole lineage of the hovered column: everything it comes from and everything it feeds
  const trace = useMemo(() => {
    if (!hover) return null;
    const edgeIdx = new Set<number>();
    const nodes = new Set<string>([hover]);
    const walk = (id: string, down: boolean) => {
      edges.forEach((e, idx) => {
        if ((down ? e.from : e.to) !== id || edgeIdx.has(idx)) return;
        edgeIdx.add(idx);
        const next = down ? e.to : e.from;
        nodes.add(next);
        walk(next, down);
      });
    };
    walk(hover, true);
    walk(hover, false);
    return { edgeIdx, nodes };
  }, [hover, edges]);

  const measure = useCallback(() => {
    const b = board.current;
    const w = wrap.current;
    if (!b || !w) return;
    // shrink the whole diagram to the page width so every layer is visible at once (never enlarge past 100%)
    const fit = Math.min(1, w.clientWidth / b.offsetWidth);
    setScale((s) => (Math.abs(s - fit) > 0.001 ? fit : s));
    const rb = b.getBoundingClientRect();
    const k = rb.width / b.offsetWidth || 1; // current on-screen scale: lines are drawn in the board's own units
    const pos = (id: string) => {
      const el = nodeEls.current.get(id);
      if (!el) return null;
      const r = el.getBoundingClientRect();
      return { l: (r.left - rb.left) / k, r: (r.right - rb.left) / k, y: (r.top + r.height / 2 - rb.top) / k };
    };
    const paths = edges.flatMap((e) => {
      const p = pos(e.from);
      const q = pos(e.to);
      if (!p || !q) return [];
      const dx = Math.max(20, (q.l - p.r) / 2);
      return [{ d: `M${p.r},${p.y} C${p.r + dx},${p.y} ${q.l - dx},${q.y} ${q.l},${q.y}`, color: KIND_COLOR[kinds.get(e.to) ?? 'src'] }];
    });
    setGeo({ w: b.offsetWidth, h: b.offsetHeight, paths });
  }, [edges, kinds]);

  useLayoutEffect(measure, [measure]);
  useEffect(() => {
    const b = board.current;
    const w = wrap.current;
    const ro = typeof ResizeObserver !== 'undefined' && b ? new ResizeObserver(() => measure()) : null;
    if (ro && b) ro.observe(b);
    if (ro && w) ro.observe(w);
    window.addEventListener('resize', measure);
    document.fonts?.ready.then(measure);
    return () => {
      ro?.disconnect();
      window.removeEventListener('resize', measure);
    };
  }, [measure]);

  return (
    <section className="border border-slate-200 bg-white p-6">
      <h2 className="font-display text-lg font-semibold text-slate-900">Data flow: how each column moves through the layers</h2>
      <p className="mt-0.5 text-xs text-slate-500">
        Raw file → Bronze → Silver → Gold. Pick a source, then hover a column to trace its full lineage. Q1–Q6 tags on Gold columns show
        which questions use them.
      </p>

      <div role="tablist" aria-label="Data source" className="mt-4 flex flex-wrap gap-2">
        {keys.map((k) => (
          <button
            key={k}
            type="button"
            role="tab"
            aria-selected={cur === k}
            onClick={() => {
              setHover(null);
              setCur(k);
            }}
            className={`rounded-full border px-4 py-1.5 text-xs font-semibold ${
              cur === k ? 'border-slate-900 bg-slate-900 text-white' : 'border-slate-300 bg-white text-slate-700 hover:bg-slate-50'
            }`}
          >
            {FLOW_SOURCES[k].title}
          </button>
        ))}
      </div>

      <div className="mt-3 flex flex-wrap gap-x-4 gap-y-1 text-[11px] text-slate-600">
        {LEGEND.map(([k, label]) => (
          <span key={k} className="inline-flex items-center gap-1.5">
            <i className="inline-block h-2.5 w-2.5 rounded-sm" style={{ background: KIND_COLOR[k] }} />
            {label}
          </span>
        ))}
        <span className="inline-flex items-center gap-1.5">
          <i className="inline-block h-2.5 w-2.5 rounded-sm bg-red-700" />
          Faded, red right edge = not ingested / not carried on
        </span>
      </div>

      <div ref={wrap} className="mt-3 overflow-hidden border border-slate-200 bg-slate-50">
        <div style={{ height: geo.h * scale }}>
        <div ref={board} style={{ transform: `scale(${scale})`, transformOrigin: 'top left' }} className="relative flex w-max gap-10 p-4">
          <svg className="pointer-events-none absolute left-0 top-0" width={geo.w} height={geo.h} viewBox={`0 0 ${geo.w} ${geo.h}`}>
            {geo.paths.map((p, i) => (
              <path
                key={i}
                d={p.d}
                fill="none"
                stroke={p.color}
                strokeWidth={trace ? (trace.edgeIdx.has(i) ? 2.4 : 0.6) : 1.1}
                opacity={trace ? (trace.edgeIdx.has(i) ? 1 : 0.12) : 0.45}
              />
            ))}
          </svg>

          {src.layers.map((L, i) => (
            <div key={`${cur}-${i}`} className={`relative z-10 ${L.w ? 'w-[360px]' : L.g ? 'w-[300px]' : 'w-[230px]'}`}>
              <div className="mb-2 border-b-2 border-slate-200 pb-1.5">
                <b className="text-[15px] text-slate-900">{L.t}</b>
                <small className="block text-xs text-slate-500">{L.s}</small>
              </div>
              {L.nodes.map((n) => {
                const id = nodeId(i, n.l);
                const isTable = n.k === 'tbl';
                return (
                  <div
                    key={id}
                    ref={(el) => {
                      if (el) nodeEls.current.set(id, el);
                      else nodeEls.current.delete(id);
                    }}
                    onMouseEnter={() => setHover(id)}
                    onMouseLeave={() => setHover(null)}
                    style={{
                      borderLeft: `5px solid ${KIND_COLOR[n.k] ?? KIND_COLOR.src}`,
                      borderRightColor: ends.has(id) ? '#b3261e' : undefined,
                      borderRightWidth: ends.has(id) ? 5 : undefined,
                      borderStyle: n.k === 'nul' ? 'dashed' : undefined,
                      opacity: trace && !trace.nodes.has(id) ? 0.18 : ends.has(id) && !trace ? 0.55 : 1,
                    }}
                    className={`mb-1 flex cursor-default items-baseline justify-between gap-1.5 rounded-md border border-slate-200 px-2 py-0.5 font-mono text-[12.5px] text-slate-900 ${
                      isTable ? 'mt-3 bg-slate-100 font-semibold' : 'bg-white'
                    } ${hover === id ? 'ring-2 ring-slate-900' : ''}`}
                  >
                    <span>{n.d}</span>
                    <em className="text-right font-sans text-[11px] not-italic text-slate-500">{n.n}</em>
                  </div>
                );
              })}
            </div>
          ))}
        </div>
        </div>
      </div>

      <p className="mt-3 text-xs text-slate-500">
        Bronze ingests only the columns the questions and validation rules need (parquet keeps its native types, CSV is stored as strings).
        Silver types them, derives values and sets <span className="font-mono">dq_flags</span>. Gold has two facts:{' '}
        <span className="font-mono">fct_trip</span> (one row per trip) and <span className="font-mono">fct_vehicle_activity_hour</span> (one
        row per vehicle, zone and hour). Foreign keys (FK→) point to the 5 dimension tables, and the 4 summary tables are added up from the
        two facts. Columns marked "rule", "lineage", "partition" or "filter" have no outgoing line but are still used.
      </p>
    </section>
  );
}
