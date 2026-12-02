import {createHash} from 'node:crypto';
import {canonical} from './runtime/auth-clock-value.mjs';
import {ScheduleCaptureError} from './postgres-schedule-capture.mjs';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
export function readImport(db,scope,id) {
  const record = db.prepare(`SELECT q.*,s.connection_ref,s.public_json,s.public_digest,r.finished_at,r.failure,r.capture_json,r.capture_digest
    FROM schedule_import_request q JOIN schedule_import_source s ON s.source_id=q.source_id AND s.revision=q.source_revision
    LEFT JOIN schedule_import_result r USING(import_id) WHERE q.import_id=?`).get(id);
  if (!record) return null;
  let capture = null;
  if (record.capture_json !== null) {
    if (sha(record.capture_json) !== record.capture_digest) throw new ScheduleCaptureError('schedule_import_integrity');
    capture = JSON.parse(record.capture_json);
  }
  const source = JSON.parse(record.public_json);
  if ('sha256:'+sha(record.public_json) !== record.public_digest || canonical(source.scope) !== canonical(scope) ||
      source.connection_ref !== record.connection_ref || source.id !== record.source_id ||
      source.revision !== String(record.source_revision)) throw new ScheduleCaptureError('schedule_import_integrity');
  const source_ref = {scope,id:source.id,revision:source.revision,digest:record.public_digest};
  if(!['leafseamer.postgres-display-source/1','leafseamer.sheets-display-source/1'].includes(source.format))
    throw new ScheduleCaptureError('schedule_import_integrity');
  const format=source.format==='leafseamer.sheets-display-source/1'?'leafseamer.sheets-display-import/1':'leafseamer.postgres-display-import/1';
  const metadata = {format,import_id:id,scope,source_ref,
    started_at:record.started_at,finished_at:record.finished_at,clock:'host_wall',capture_sha256:record.capture_digest};
  const snapshot_ref = capture ? {scope,id,revision:'1',digest:'sha256:'+sha(canonical(metadata))} : null;
  return {...metadata,source,snapshot_ref,state:capture ? 'validated' : record.failure ? 'failed' : 'fetching',
    reason:record.failure,capture};
}
