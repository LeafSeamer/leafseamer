import {execFile} from 'node:child_process';
import {createHash} from 'node:crypto';
import {stat} from 'node:fs/promises';
import path from 'node:path';
import {promisify} from 'node:util';

const execute = promisify(execFile);
const maxRows = 10000;
const maxBytes = 8 * 1024 * 1024;
const endMarker = 'leafseamer_schedule_capture_complete';
const query = `SELECT CASE WHEN
    coalesce(octet_length(source_record_key::text), 0)::bigint + coalesce(octet_length(title::text), 0)
      + coalesce(octet_length(display_time::text), 0) <= ${maxBytes}
    THEN json_build_array(source_record_key, title, display_time)::text
    ELSE 'oversized' END
  FROM leafseamer_export.schedule_display
  ORDER BY source_record_key COLLATE "C"
  LIMIT ${maxRows + 1}`;

export class ScheduleCaptureError extends Error {}

export async function capturePostgresSchedule({psql, serviceFile, service, signal}) {
  if (![psql, serviceFile].every(value => typeof value === 'string' && path.isAbsolute(value)) ||
      typeof service !== 'string' || !/^[A-Za-z0-9_-]{1,63}$/.test(service)) {
    throw new ScheduleCaptureError('arguments');
  }
  // 服务条目必须来自显式指定的文件。将第二级检索根指向同一普通文件，
  // 避免条目缺失时改用系统目录中同名的连接。
  if (!(await stat(serviceFile).catch(() => null))?.isFile()) throw new ScheduleCaptureError('schedule_capture_unavailable');
  const env = {PGSERVICEFILE: serviceFile, PGSERVICE: service, PGSYSCONFDIR: serviceFile,
    PGCONNECT_TIMEOUT: '5', PGCLIENTENCODING: 'UTF8'};
  if (process.platform === 'win32') env.SystemRoot = process.env.SystemRoot;
  const args = ['-X', '-w', '-qAt', '-P', 'pager=off', '-v', 'ON_ERROR_STOP=1', '-v', 'FETCH_COUNT=32',
    '-c', 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY',
    '-c', "SET LOCAL search_path = pg_catalog", '-c', "SET LOCAL statement_timeout = '8s'",
    '-c', "SET LOCAL client_encoding = 'UTF8'", '-c', query, '-c', 'COMMIT',
    '-c', `SELECT '${endMarker}'`];
  let stdout;
  try {
    ({stdout} = await execute(psql, args, {env, signal, encoding: 'buffer', timeout: 10000,
      killSignal: 'SIGKILL', maxBuffer: maxBytes + endMarker.length + 2, windowsHide: true}));
  } catch (error) {
    throw new ScheduleCaptureError(error.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER'
      ? 'schedule_capture_size' : 'schedule_capture_unavailable');
  }
  let lines;
  try {
    lines = new TextDecoder('utf-8', {fatal: true}).decode(stdout).split(/\r?\n/);
  } catch {
    throw new ScheduleCaptureError('schedule_capture_encoding');
  }
  if (lines.pop() !== '' || lines.pop() !== endMarker) throw new ScheduleCaptureError('schedule_capture_incomplete');
  if (lines.length > maxRows) throw new ScheduleCaptureError('schedule_capture_rows');
  const rows = [];
  const keys = new Set();
  for (const line of lines) {
    if (line === 'oversized') throw new ScheduleCaptureError('schedule_capture_size');
    let row;
    try { row = JSON.parse(line); } catch { throw new ScheduleCaptureError('schedule_capture_row'); }
    if (!Array.isArray(row) || row.length !== 3 || typeof row[0] !== 'string' || !row[0].length ||
        typeof row[1] !== 'string' || !(row[2] === null || typeof row[2] === 'string')) {
      throw new ScheduleCaptureError('schedule_capture_row');
    }
    if (keys.has(row[0])) throw new ScheduleCaptureError('schedule_capture_duplicate_key');
    keys.add(row[0]);
    rows.push({source_record_key: row[0], title: row[1], display_time: row[2]});
  }
  const bytes = Buffer.from(JSON.stringify(rows));
  if (bytes.length > maxBytes) throw new ScheduleCaptureError('schedule_capture_size');
  return {format: 'leafseamer.postgres-display-capture/1', coherence: 'transaction_snapshot',
    row_count: rows.length, rows_sha256: createHash('sha256').update(bytes).digest('hex'), rows};
}
