import {createHash,randomUUID} from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import {capturePostgresSchedule,ScheduleCaptureError} from './postgres-schedule-capture.mjs';
import {canonical} from './runtime/auth-clock-value.mjs';
import {withScheduleImportStorage} from './storage.mjs';
import {readLocalFile} from './trusted-pairing-profile.mjs';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const uuid = value => typeof value === 'string' && /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$(?![\s\S])/.test(value);
const now = () => new Date().toISOString();
const reject = code => {throw new ScheduleCaptureError(code);};

function profile(file,service) {
  let value;
  try { value = JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(readLocalFile(file,16384))); }
  catch { reject('schedule_import_profile'); }
  if (!value || Object.keys(value).sort().join(',') !== 'database_instance_id,format,psql,revision,seamer_id,service,service_file,source_id' ||
      value.format !== 'leafseamer.postgres-display-source/1' || value.seamer_id !== service.service_id ||
      value.database_instance_id !== service.database_instance_id || !uuid(value.source_id) ||
      !Number.isInteger(value.revision) || value.revision < 1 || value.revision > 2147483647 ||
      ![value.psql,value.service_file].every(p => typeof p === 'string' && path.isAbsolute(p)) ||
      typeof value.service !== 'string' || !/^[A-Za-z0-9_-]{1,63}$(?![\s\S])/.test(value.service)) reject('schedule_import_profile');
  return value;
}

function describeSource(config,scope,connection_ref) {
  return {format:'leafseamer.postgres-display-source/1',scope,id:config.source_id,revision:String(config.revision),
    connection_ref,dataset:'leafseamer_export.schedule_display',record_key:'source_record_key',
    mapping:'postgres-display/1',mode:'display_only'};
}

function readImport(db,scope,id) {
  const record = db.prepare(`SELECT q.*,s.connection_ref,s.public_json,s.public_digest,r.finished_at,r.failure,r.capture_json,r.capture_digest
    FROM schedule_import_request q JOIN schedule_import_source s ON s.source_id=q.source_id AND s.revision=q.source_revision
    LEFT JOIN schedule_import_result r USING(import_id) WHERE q.import_id=?`).get(id);
  if (!record) return null;
  let capture = null;
  if (record.capture_json !== null) {
    if (sha(record.capture_json) !== record.capture_digest) reject('schedule_import_integrity');
    capture = JSON.parse(record.capture_json);
  }
  const source = JSON.parse(record.public_json);
  if ('sha256:'+sha(record.public_json) !== record.public_digest || canonical(source.scope) !== canonical(scope) ||
      source.connection_ref !== record.connection_ref || source.id !== record.source_id ||
      source.revision !== String(record.source_revision)) reject('schedule_import_integrity');
  const source_ref = {scope,id:source.id,revision:source.revision,digest:record.public_digest};
  const metadata = {format:'leafseamer.postgres-display-import/1',import_id:id,scope,source_ref,
    started_at:record.started_at,finished_at:record.finished_at,clock:'host_wall',capture_sha256:record.capture_digest};
  const snapshot_ref = capture ? {scope,id,revision:'1',digest:'sha256:'+sha(canonical(metadata))} : null;
  return {...metadata,source,snapshot_ref,state:capture ? 'validated' : record.failure ? 'failed' : 'fetching',
    reason:record.failure,capture};
}

// 此目录为受保护的 Seamer 数据目录。所有者锁确保此时没有活着的维护采集。
function recover(db,directory) {
  const abandoned = db.prepare(`SELECT import_id FROM schedule_import_request q
    WHERE NOT EXISTS(SELECT 1 FROM schedule_import_result r WHERE r.import_id=q.import_id)`).pluck().all();
  for (const id of abandoned) {
    if (!uuid(id)) reject('schedule_import_integrity');
    fs.rmSync(path.join(directory,'.schedule-import-'+id+'.conf'),{force:true});
    db.prepare('INSERT INTO schedule_import_result VALUES(?,?,?,NULL,NULL)').run(id,now(),'schedule_import_interrupted');
  }
}

export async function postgresScheduleImport(directory,id,profileFile=null) {
  if (!uuid(id)) reject('arguments');
  return withScheduleImportStorage(directory,async (db,service) => {
    recover(db,directory);
    const scope = {authority_service_id:service.service_id,database_instance_id:service.database_instance_id};
    const prior = readImport(db,scope,id);
    if (profileFile === null) return prior ?? reject('schedule_import_missing');
    const source = profile(profileFile,service);
    const profileDigest = sha(canonical(source));
    const saved = db.prepare('SELECT * FROM schedule_import_source WHERE source_id=? AND revision=?').get(source.source_id,source.revision);
    if (saved && saved.profile_digest !== profileDigest) reject('schedule_import_source_conflict');
    if (prior) {
      if (prior.source_ref.id !== source.source_id || prior.source_ref.revision !== String(source.revision)) reject('schedule_import_id_conflict');
      return prior;
    }
    const latest = db.prepare('SELECT max(revision) FROM schedule_import_source WHERE source_id=?').pluck().get(source.source_id) ?? 0;
    if (source.revision !== (saved ? latest : latest+1)) reject('schedule_import_source_revision');
    let config;
    try { config = readLocalFile(source.service_file,65536); }
    catch { reject('schedule_import_service_file'); }
    const configDigest = sha(config);
    if (saved && saved.service_file_digest !== configDigest) reject('schedule_import_source_conflict');
    const staged = path.join(directory,'.schedule-import-'+id+'.conf');
    if (fs.lstatSync(staged,{throwIfNoEntry:false})) reject('schedule_import_staging_conflict');
    db.transaction(() => {
      if (!saved) {
        const connection = randomUUID(), body = canonical(describeSource(source,scope,connection));
        db.prepare('INSERT INTO schedule_import_source VALUES(?,?,?,?,?,?,?)')
          .run(source.source_id,source.revision,connection,body,'sha256:'+sha(body),profileDigest,configDigest);
      }
      db.prepare('INSERT INTO schedule_import_request VALUES(?,?,?,?)').run(id,source.source_id,source.revision,now());
    }).immediate();
    let captureText = null, failure = null, handle;
    try {
      handle = fs.openSync(staged,'wx',0o600);
      fs.writeFileSync(handle,config);
      const capture = await capturePostgresSchedule({psql:source.psql,serviceFile:staged,service:source.service});
      captureText = JSON.stringify(capture);
    } catch (error) {
      failure = error instanceof ScheduleCaptureError ? error.message : 'schedule_import_unavailable';
    } finally {
      if (handle !== undefined) {
        try { fs.closeSync(handle); } finally { fs.rmSync(staged,{force:true}); }
      }
    }
    db.prepare('INSERT INTO schedule_import_result VALUES(?,?,?,?,?)')
      .run(id,now(),failure,captureText,captureText === null ? null : sha(captureText));
    return readImport(db,scope,id);
  });
}
