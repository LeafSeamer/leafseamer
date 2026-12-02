import {createHash} from 'node:crypto';
import {canonical} from './runtime/auth-clock-value.mjs';
import {ScheduleCaptureError} from './postgres-schedule-capture.mjs';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const columns='q.*,s.connection_ref,s.public_json,s.public_digest,r.finished_at,r.failure,r.capture_digest';
const joined=`FROM schedule_import_request q JOIN schedule_import_source s ON s.source_id=q.source_id AND s.revision=q.source_revision
    LEFT JOIN schedule_import_result r USING(import_id)`;
function describe(scope,record) {
  const id=record.import_id;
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
  const snapshot_ref = record.capture_digest ? {scope,id,revision:'1',digest:'sha256:'+sha(canonical(metadata))} : null;
  return {...metadata,source,snapshot_ref,state:snapshot_ref ? 'validated' : record.failure==='schedule_import_cancelled' ? 'cancelled' : record.failure ? 'failed' : 'fetching',reason:record.failure};
}
export function readImport(db,scope,id,{includeCapture=true}={}) {
  const record=db.prepare('SELECT '+columns+(includeCapture?',r.capture_json ':' ')+joined+' WHERE q.import_id=?').get(id);
  if(!record)return null;
  if(!includeCapture)return describe(scope,record);
  let capture=null;
  if(record.capture_json!==null){
    if(sha(record.capture_json)!==record.capture_digest)throw new ScheduleCaptureError('schedule_import_integrity');
    capture=JSON.parse(record.capture_json);
  }
  return {...describe(scope,record),capture};
}
export function readSourceStatus(db,scope,sourceId){
  const query='SELECT '+columns+' '+joined+' WHERE q.source_id=?';
  const newest=db.prepare(query+' ORDER BY q.rowid DESC LIMIT 1').get(sourceId);
  if(!newest)return null;
  const latest=describe(scope,newest);
  const good=latest.snapshot_ref?newest:db.prepare(query+' AND r.capture_digest IS NOT NULL ORDER BY q.rowid DESC LIMIT 1').get(sourceId);
  return {latest,last_validated_snapshot_ref:good?describe(scope,good).snapshot_ref:null};
}
