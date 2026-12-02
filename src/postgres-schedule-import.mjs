import {createHash,randomUUID} from 'node:crypto';
import fs from 'node:fs';
import {readImport} from './schedule-import-original.mjs';
import path from 'node:path';
import {capturePostgresSchedule,ScheduleCaptureError} from './postgres-schedule-capture.mjs';
import {captureSheetsSchedule,validSheetSource} from './sheets-schedule-capture.mjs';
import {canonical} from './runtime/auth-clock-value.mjs';
import {readLocalFile} from './trusted-pairing-profile.mjs';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const uuid = value => typeof value === 'string' && /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$(?![\s\S])/.test(value);
const now = () => new Date().toISOString();
const reject = code => {throw new ScheduleCaptureError(code);};

export function readScheduleSource(file,service,provider) {
  let value;
  try { value = JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(readLocalFile(file,16384))); }
  catch { reject('schedule_import_profile'); }
  const sheets=provider==='sheets';
  const fields=sheets?'database_instance_id,format,last_row,revision,seamer_id,sheet_name,source_id,spreadsheet_id,timezone,token_file':
    'database_instance_id,format,psql,revision,seamer_id,service,service_file,source_id';
  if (!value || Object.keys(value).sort().join(',') !== fields ||
      value.format !== 'leafseamer.'+provider+'-display-source/1' || value.seamer_id !== service.service_id ||
      value.database_instance_id !== service.database_instance_id || !uuid(value.source_id) ||
      !Number.isInteger(value.revision) || value.revision < 1 || value.revision > 2147483647) reject('schedule_import_profile');
  if (sheets) {
    if (!validSheetSource(value)) reject('schedule_import_profile');
  } else if (![value.psql,value.service_file].every(p => typeof p === 'string' && path.isAbsolute(p)) ||
      typeof value.service !== 'string' || !/^[A-Za-z0-9_-]{1,63}$(?![\s\S])/.test(value.service)) reject('schedule_import_profile');
  return value;
}

function describeSource(config,scope,connection_ref) {
  if(config.format==='leafseamer.sheets-display-source/1')return {format:config.format,scope,id:config.source_id,
    revision:String(config.revision),connection_ref,spreadsheet_id:config.spreadsheet_id,sheet_name:config.sheet_name,
    last_row:config.last_row,timezone:config.timezone,record_key:'source_record_key',mapping:'sheets-display/1',mode:'display_only'};
  return {format:'leafseamer.postgres-display-source/1',scope,id:config.source_id,revision:String(config.revision),
    connection_ref,dataset:'leafseamer_export.schedule_display',record_key:'source_record_key',
    mapping:'postgres-display/1',mode:'display_only'};
}

// 此目录为受保护的 Seamer 数据目录。所有者锁确保此时没有活着的维护采集。
export function recoverScheduleImports(db,directory) {
  const cancelled=db.prepare("SELECT 1 FROM schedule_import_result WHERE import_id=? AND failure='schedule_import_cancelled'");
  for(const file of fs.readdirSync(directory)){
    const match=/^\.schedule-import-([0-9a-f-]+)\.conf$/.exec(file);
    if(match&&uuid(match[1])&&cancelled.get(match[1]))fs.unlinkSync(path.join(directory,file));
  }
  const abandoned = db.prepare(`SELECT import_id FROM schedule_import_request q
    WHERE NOT EXISTS(SELECT 1 FROM schedule_import_result r WHERE r.import_id=q.import_id)`).pluck().all();
  for (const id of abandoned) {
    if (!uuid(id)) reject('schedule_import_integrity');
    fs.rmSync(path.join(directory,'.schedule-import-'+id+'.conf'),{force:true});
    db.prepare('INSERT INTO schedule_import_result VALUES(?,?,?,NULL,NULL)').run(id,now(),'schedule_import_interrupted');
  }
}

export async function scheduleImport(directory,id,profileFile=null,provider='postgres') {
  if (!uuid(id)) reject('arguments');
  const {withScheduleImportStorage}=await import('./storage.mjs');
  return withScheduleImportStorage(directory,async (db,service) => {
    if(provider==='sheets'&&Number(service.schema_revision)<52)reject('schedule_import_migration_required');
    recoverScheduleImports(db,directory);
    if(profileFile===null)return readImport(db,{authority_service_id:service.service_id,database_instance_id:service.database_instance_id},id)??reject('schedule_import_missing');
    return captureScheduleImport(db,service,directory,id,readScheduleSource(profileFile,service,provider));
  });
}

export async function captureScheduleImport(db,service,directory,id,source,options) {
    if(!uuid(id)||source.seamer_id!==service.service_id||source.database_instance_id!==service.database_instance_id)reject('schedule_import_profile');
    const provider=source.format==='leafseamer.sheets-display-source/1'?'sheets':'postgres';
    const scope={authority_service_id:service.service_id,database_instance_id:service.database_instance_id};
    const prior=readImport(db,scope,id,options);
    const profileDigest = sha(canonical(source));
    const saved = db.prepare('SELECT * FROM schedule_import_source WHERE source_id=? AND revision=?').get(source.source_id,source.revision);
    if (saved && saved.profile_digest !== profileDigest) reject('schedule_import_source_conflict');
    if (prior) {
      if (prior.source_ref.id !== source.source_id || prior.source_ref.revision !== String(source.revision)) reject('schedule_import_id_conflict');
      return prior;
    }
    const latest = db.prepare('SELECT max(revision) FROM schedule_import_source WHERE source_id=?').pluck().get(source.source_id) ?? 0;
    if (source.revision !== (saved ? latest : latest+1)) reject('schedule_import_source_revision');
    if(latest&&!saved){
      const previous=db.prepare('SELECT public_json FROM schedule_import_source WHERE source_id=? AND revision=?').pluck().get(source.source_id,latest);
      if(JSON.parse(previous).format!==source.format)reject('schedule_import_source_conflict');
    }
    let config,configDigest=profileDigest;
    if(provider==='postgres'){
      try { config = readLocalFile(source.service_file,65536); }
      catch { reject('schedule_import_service_file'); }
      configDigest=sha(config);
    }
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
      let capture;
      if(provider==='sheets')capture=await captureSheetsSchedule(source,options?.signal);
      else{
        handle = fs.openSync(staged,'wx',0o600);
        fs.writeFileSync(handle,config);
        capture = await capturePostgresSchedule({psql:source.psql,serviceFile:staged,service:source.service,signal:options?.signal});
      }
      captureText = JSON.stringify(capture);
    } catch (error) {
      failure = error instanceof ScheduleCaptureError ? error.message : 'schedule_import_unavailable';
    } finally {
      if (handle !== undefined) {
        try { fs.closeSync(handle); } finally { fs.rmSync(staged,{force:true}); }
      }
    }
    if(options?.signal?.aborted){
      const result=readImport(db,scope,id,options);
      if(result?.state!=='cancelled')reject('schedule_import_integrity');
      return result;
    }
    db.prepare('INSERT INTO schedule_import_result VALUES(?,?,?,?,?)')
      .run(id,now(),failure,captureText,captureText === null ? null : sha(captureText));
    return readImport(db,scope,id,options);
}
export const postgresScheduleImport=(directory,id,profileFile=null)=>scheduleImport(directory,id,profileFile,'postgres');
