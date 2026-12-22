import { spawn } from 'child_process';
import crypto from 'crypto';
import fs from 'fs';
import path from 'path';

const DATA_ROOT = path.resolve(process.cwd(), 'data');
const RAW_DIR = path.join(DATA_ROOT, 'raw');
const BRONZE_DELTA_DIR = path.join(DATA_ROOT, 'bronze_delta');
const CHECKPOINT_MANIFEST = path.join(BRONZE_DELTA_DIR, '_ingested_files.json');
const UI_PREVIEW_FILE = path.join(BRONZE_DELTA_DIR, '_ui_preview.json');
const PYSPARK_SCRIPT = path.resolve(process.cwd(), 'pipelines', 'm1_raw_to_bronze.py');
const READ_BRONZE_SCRIPT = path.resolve(process.cwd(), 'pipelines', 'read_bronze.py');

export interface RawFileInfo {
  fileName: string;
  sizeBytes: number;
  fileHash: string;
  rowCount: number;
  checkpointed: boolean;
  lastBatchId: string | null;
}

export interface DeltaTableFileInfo {
  tableName: string;
  relativePath: string;
  fileType: 'parquet' | 'delta_log';
  sizeBytes: number;
}

export interface BronzePreviewPayload {
  table_name: string;
  table_path: string;
  total_table_rows: number;
  updated_at: string;
  rows: Array<Record<string, unknown>>;
}

export interface BronzeState {
  rawFiles: RawFileInfo[];
  bronzeTables: string[];
  deltaFiles: DeltaTableFileInfo[];
  preview: BronzePreviewPayload | null;
  pythonCommand: string;
}

function ensureRawFilesSeeded() {
  if (!fs.existsSync(RAW_DIR)) {
    fs.mkdirSync(RAW_DIR, { recursive: true });
  }
  if (!fs.existsSync(BRONZE_DELTA_DIR)) {
    fs.mkdirSync(BRONZE_DELTA_DIR, { recursive: true });
  }

  const existing = fs.readdirSync(RAW_DIR).filter((f) => !f.startsWith('.'));
  if (existing.length === 0) {
    fs.writeFileSync(
      path.join(RAW_DIR, 'nyc_taxi_zone_lookup.csv'),
      [
        'LocationID,Borough,Zone,service_zone',
        '161,Manhattan,Midtown Center,Yellow Zone',
        '132,Queens,JFK Airport,Airports',
        '138,Queens,LaGuardia Airport,Airports',
        '230,Manhattan,Times Sq/Theatre District,Yellow Zone',
        '255,Brooklyn,Williamsburg (North Side),Boro Zone',
        '211,Manhattan,SoHo,Yellow Zone',
      ].join('\n') + '\n',
      'utf-8'
    );

    fs.writeFileSync(
      path.join(RAW_DIR, 'nyc_yellow_2026_10_batch01.csv'),
      [
        'VendorID,tpep_pickup_datetime,tpep_dropoff_datetime,passenger_count,trip_distance,PULocationID,DOLocationID,payment_type,fare_amount,total_amount',
        '2,2026-10-15 08:12:04,2026-10-15 08:29:41,1,3.42,161,230,1,19.50,24.80',
        '1,2026-10-15 08:15:33,2026-10-15 08:52:10,2,17.80,132,161,1,70.00,82.55',
        '2,2026-10-15 08:19:50,2026-10-15 08:31:12,1,1.95,211,230,2,13.00,16.25',
        '2,2026-10-15 08:22:11,2026-10-15 08:19:00,1,2.10,,237,5,-14.00,-14.00',
        '1,2026-10-15 08:28:40,2026-10-15 08:44:05,3,4.15,255,161,1,22.00,27.90',
      ].join('\n') + '\n',
      'utf-8'
    );

    fs.writeFileSync(
      path.join(RAW_DIR, 'porto_gps_sample_stream.csv'),
      [
        'TRIP_ID,CALL_TYPE,TAXI_ID,TIMESTAMP,MISSING_DATA,LON,LAT',
        '1372636858620000589,C,20000589,1763280000,False,-8.618643,41.141412',
        '1372636858620000589,C,20000589,1763280015,False,-8.618499,41.141376',
        '1372636858620000590,B,20000312,1763280030,True,0.0,0.0',
        '1372637172620000591,A,20000148,1763280045,False,-8.629120,41.158010',
      ].join('\n') + '\n',
      'utf-8'
    );
  }
}

export function resolvePythonExecutable(): string {
  if (process.env.PYTHON_BIN && fs.existsSync(process.env.PYTHON_BIN)) {
    return process.env.PYTHON_BIN;
  }
  const candidates = [
    path.resolve(process.cwd(), '.venv', 'Scripts', 'python.exe'),
    path.resolve(process.cwd(), 'venv', 'Scripts', 'python.exe'),
    path.resolve(process.cwd(), '.venv', 'bin', 'python'),
    path.resolve(process.cwd(), 'venv', 'bin', 'python'),
  ];
  for (const candidate of candidates) {
    if (fs.existsSync(candidate)) return candidate;
  }

  return process.platform === 'win32' ? 'python' : 'python3';
}

// Raw files can be large (parquet, a 2 GB CSV), so hash them in chunks and cache by size + mtime.
const hashCache = new Map<string, { key: string; hash: string }>();
function sha256File(fullPath: string, stat: fs.Stats): string {
  const key = `${stat.size}:${stat.mtimeMs}`;
  const cached = hashCache.get(fullPath);
  if (cached && cached.key === key) return cached.hash;
  const h = crypto.createHash('sha256');
  const fd = fs.openSync(fullPath, 'r');
  try {
    const buf = Buffer.allocUnsafe(1 << 20);
    let n: number;
    while ((n = fs.readSync(fd, buf, 0, buf.length, null)) > 0) h.update(buf.subarray(0, n));
  } finally {
    fs.closeSync(fd);
  }
  const hash = h.digest('hex');
  hashCache.set(fullPath, { key, hash });
  return hash;
}

const RAW_EXTENSIONS = /\.(csv|parquet|json|ndjson)$/i;
/** Raw data files under data/raw, including sub-folders, as paths relative to data/raw. */
function listRawFiles(dir: string = RAW_DIR, prefix = ''): string[] {
  const out: string[] = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (entry.name.startsWith('.')) continue;
    const rel = prefix ? `${prefix}/${entry.name}` : entry.name;
    if (entry.isDirectory()) out.push(...listRawFiles(path.join(dir, entry.name), rel));
    else if (RAW_EXTENSIONS.test(entry.name)) out.push(rel);
  }
  return out;
}

/** Drop Spark console progress bars ("[Stage 13:====> (4 + 4) / 8]") so the real error is readable. */
function cleanPythonLog(text: string): string {
  return text
    .split(/[\r\n]+/)
    .map((l) => l.replace(/\[Stage \d+:[^\]]*\]/g, '').trimEnd())
    .filter((l) => l.trim().length > 0)
    .join('\n');
}

function readManifest(): Record<string, { file_hash?: string; batch_id?: string }> {
  if (!fs.existsSync(CHECKPOINT_MANIFEST)) return {};
  try {
    const parsed = JSON.parse(fs.readFileSync(CHECKPOINT_MANIFEST, 'utf-8'));
    return typeof parsed === 'object' && parsed !== null ? parsed : {};
  } catch {
    return {};
  }
}

function scanDeltaFiles(): DeltaTableFileInfo[] {
  if (!fs.existsSync(BRONZE_DELTA_DIR)) return [];
  const collected: DeltaTableFileInfo[] = [];

  const entries = fs.readdirSync(BRONZE_DELTA_DIR, { withFileTypes: true });
  for (const entry of entries) {
    if (!entry.isDirectory() || entry.name.startsWith('_')) continue;
    const tableName = entry.name;
    const tableDir = path.join(BRONZE_DELTA_DIR, tableName);

    const walk = (dir: string) => {
      for (const item of fs.readdirSync(dir, { withFileTypes: true })) {
        const full = path.join(dir, item.name);
        if (item.isDirectory()) {
          walk(full);
        } else if (item.name.endsWith('.parquet') || (full.includes('_delta_log') && item.name.endsWith('.json'))) {
          const stat = fs.statSync(full);
          collected.push({
            tableName,
            relativePath: path.relative(process.cwd(), full).replace(/\\/g, '/'),
            fileType: item.name.endsWith('.parquet') ? 'parquet' : 'delta_log',
            sizeBytes: stat.size,
          });
        }
      }
    };
    walk(tableDir);
  }

  return collected.sort((a, b) => a.relativePath.localeCompare(b.relativePath));
}

function listBronzeTables(): string[] {
  if (!fs.existsSync(BRONZE_DELTA_DIR)) return [];
  return fs
    .readdirSync(BRONZE_DELTA_DIR, { withFileTypes: true })
    .filter(
      (entry) =>
        entry.isDirectory() &&
        !entry.name.startsWith('_') &&
        fs.existsSync(path.join(BRONZE_DELTA_DIR, entry.name, '_delta_log'))
    )
    .map((entry) => entry.name)
    .sort();
}

export function getBronzeState(): BronzeState {
  ensureRawFilesSeeded();
  const manifest = readManifest();
  const fileNames = listRawFiles().sort();

  const rawFiles: RawFileInfo[] = fileNames.map((fileName) => {
    const fullPath = path.join(RAW_DIR, fileName);
    const stat = fs.statSync(fullPath);
    const fileHash = sha256File(fullPath, stat);
    const cp = manifest[fileName];
    // Row counts are only worked out for small text files; a large file would need a full read.
    const isText = /\.(csv|json|ndjson|txt)$/i.test(fileName) && stat.size <= 20 * 1024 * 1024;
    const rowCount = isText
      ? Math.max(
          0,
          fs.readFileSync(fullPath, 'utf-8').split(/\r?\n/).filter((l) => l.trim().length > 0).length -
            (fileName.endsWith('.csv') ? 1 : 0)
        )
      : 0;

    return {
      fileName,
      sizeBytes: stat.size,
      fileHash: fileHash.slice(0, 12),
      rowCount,
      checkpointed: Boolean(cp && cp.file_hash === fileHash),
      lastBatchId: cp?.batch_id ?? null,
    };
  });

  let preview: BronzePreviewPayload | null = null;
  if (fs.existsSync(UI_PREVIEW_FILE)) {
    try {
      preview = JSON.parse(fs.readFileSync(UI_PREVIEW_FILE, 'utf-8')) as BronzePreviewPayload;
    } catch {
      preview = null;
    }
  }

  return {
    rawFiles,
    bronzeTables: listBronzeTables(),
    deltaFiles: scanDeltaFiles(),
    preview,
    pythonCommand: resolvePythonExecutable(),
  };
}

export async function runPySparkBronzeIngestion(rawFileName: string): Promise<{
  status: string;
  batchId: string | null;
  fileName: string;
  rowsWritten: number;
  message: string;
  command: string;
  logs: string;
}> {
  ensureRawFilesSeeded();
  // A path relative to data/raw (sub-folders allowed), never outside it.
  const cleanName = path.posix.normalize(rawFileName.replace(/\\/g, '/').replace(/^data\/raw\//, '').trim());
  if (!cleanName || cleanName === '.' || cleanName.startsWith('..') || path.posix.isAbsolute(cleanName)) {
    throw new Error('Please enter or select a valid file name inside data/raw/.');
  }

  const fullPath = path.join(RAW_DIR, cleanName);
  if (!fs.existsSync(fullPath) || !fs.statSync(fullPath).isFile()) {
    throw new Error(`File not found: data/raw/${cleanName}`);
  }

  const pythonBin = resolvePythonExecutable();
  const args = [PYSPARK_SCRIPT, cleanName];
  const commandStr = `${pythonBin} pipelines/m1_raw_to_bronze.py ${cleanName}`;

  return new Promise((resolve, reject) => {
    const child = spawn(pythonBin, args, {
      cwd: process.cwd(),
      env: process.env,
    });

    let stdout = '';
    let stderr = '';

    child.stdout.on('data', (chunk) => {
      stdout += chunk.toString();
    });

    child.stderr.on('data', (chunk) => {
      stderr += chunk.toString();
    });

    child.on('error', (err) => {
      reject(
        new Error(
          `Failed to start Python (${pythonBin}): ${err.message}. Make sure Python 3.10+ and Java 11/17 are installed and run: pip install -r pipelines/requirements.txt`
        )
      );
    });

    child.on('close', (code) => {
      const combinedLogs = [stdout.trim(), stderr.trim()].filter(Boolean).join('\n');

      if (code !== 0) {
        const missingPkg = /No module named '(pyspark|delta)'/i.test(combinedLogs);
        const missingJava = /JAVA_HOME|JavaPackage|UnsupportedClassVersionError|Unable to locate a Java Runtime|JAVA_GATEWAY_EXITED|java is not recognized|is not recognized as an internal/i.test(
          combinedLogs
        );
        const hint = missingPkg
          ? 'PySpark/Delta is not installed in this Python environment. Run: pip install -r pipelines/requirements.txt'
          : missingJava
            ? 'PySpark failed to launch the Java gateway. Ensure JDK 17 is installed (winget install EclipseAdoptium.Temurin.17.JDK), JAVA_HOME is set, and restart your terminal before running npm run dev.'
            : 'PySpark exited with an error. Inspect the execution log below.';

        const snippet =
          combinedLogs.length > 3000
            ? `${combinedLogs.slice(0, 1500)}\n...\n${combinedLogs.slice(-1500)}`
            : combinedLogs;

        reject(new Error(`${hint}\n\n${snippet}`));
        return;
      }

      // Extract the last JSON line emitted by m1_raw_to_bronze.py
      const lines = stdout
        .split(/\r?\n/)
        .map((l) => l.trim())
        .filter(Boolean);

      let parsed: Record<string, unknown> | null = null;
      for (let i = lines.length - 1; i >= 0; i--) {
        if (lines[i].startsWith('{')) {
          try {
            parsed = JSON.parse(lines[i]);
            break;
          } catch {
            // keep scanning
          }
        }
      }

      resolve({
        status: String(parsed?.status ?? 'Ingested'),
        batchId: parsed?.batch_id ? String(parsed.batch_id) : null,
        fileName: cleanName,
        rowsWritten: Number(parsed?.rows_written ?? 0),
        message: String(
          parsed?.message ??
            `Completed PySpark Delta ingestion for data/raw/${cleanName}.`
        ),
        command: commandStr,
        logs: combinedLogs,
      });
    });
  });
}

export async function readBronzeDeltaTable(
  tableName: string,
  limit = 50
): Promise<{
  preview: BronzePreviewPayload;
  command: string;
}> {
  const cleanTable = path.basename(tableName.trim());
  if (!cleanTable) {
    throw new Error('Please select a Bronze Delta table.');
  }
  const deltaLogPath = path.join(BRONZE_DELTA_DIR, cleanTable, '_delta_log');
  if (!fs.existsSync(deltaLogPath)) {
    throw new Error(`Delta table not found: data/bronze_delta/${cleanTable}`);
  }

  const pythonBin = resolvePythonExecutable();
  const safeLimit = Math.max(1, Math.min(200, Number(limit) || 50));
  const args = [READ_BRONZE_SCRIPT, cleanTable, String(safeLimit)];
  const commandStr = `${pythonBin} pipelines/read_bronze.py ${cleanTable} ${safeLimit}`;

  return new Promise((resolve, reject) => {
    const child = spawn(pythonBin, args, {
      cwd: process.cwd(),
      env: process.env,
    });

    let stdout = '';
    let stderr = '';

    child.stdout.on('data', (chunk) => {
      stdout += chunk.toString();
    });
    child.stderr.on('data', (chunk) => {
      stderr += chunk.toString();
    });
    child.on('error', (err) => {
      reject(new Error(`Failed to run Python (${pythonBin}): ${err.message}`));
    });

    child.on('close', (code) => {
      if (code !== 0) {
        const combined = [stdout.trim(), stderr.trim()].filter(Boolean).join('\n');
        reject(new Error(`Failed to read Delta table ${cleanTable}.\n\n${cleanPythonLog(combined).slice(-1500)}`));
        return;
      }

      const lines = stdout
        .split(/\r?\n/)
        .map((l) => l.trim())
        .filter(Boolean);

      for (let i = lines.length - 1; i >= 0; i--) {
        if (lines[i].startsWith('{')) {
          try {
            const parsed = JSON.parse(lines[i]) as BronzePreviewPayload;
            resolve({ preview: parsed, command: commandStr });
            return;
          } catch {
            // continue
          }
        }
      }
      reject(new Error('Delta reader exited without returning table rows.'));
    });
  });
}
