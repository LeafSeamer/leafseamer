import {randomUUID} from 'node:crypto';
import {readLocalFile} from './trusted-pairing-profile.mjs';
import {ScheduleCaptureError} from './postgres-schedule-capture.mjs';
import {readScheduleSource} from './postgres-schedule-import.mjs';

const fields=(value,keys)=>value&&typeof value==='object'&&Object.keys(value).sort().join(',')===keys;
const invalid=()=>{throw new ScheduleCaptureError('schedule_poll_profile');};

export function startScheduleImportPolling(file,service,capture,report){
 if(Number(service.schema_revision)<52)throw new ScheduleCaptureError('schedule_import_migration_required');
 let profile;
 try{profile=JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(readLocalFile(file,32768)));}
 catch{invalid();}
 if(!fields(profile,'database_instance_id,format,interval_seconds,seamer_id,sources')||
  profile.format!=='leafseamer.schedule-polling/1'||profile.seamer_id!==service.service_id||
  profile.database_instance_id!==service.database_instance_id||!Number.isInteger(profile.interval_seconds)||
  profile.interval_seconds<60||profile.interval_seconds>86400||!Array.isArray(profile.sources)||
  profile.sources.length<1||profile.sources.length>16)invalid();
 const sources=profile.sources.map(entry=>{
  if(!fields(entry,'profile_file,provider')||!['postgres','sheets'].includes(entry.provider))invalid();
  return readScheduleSource(entry.profile_file,service,entry.provider);
 });
 if(new Set(sources.map(s=>s.source_id)).size!==sources.length)invalid();
 let timer,pending,closed=false;
 async function poll(){
  for(const source of sources){
   if(closed)return;
   const id=randomUUID();
   let result;
   try{
    const saved=await capture(id,source);
    result={import_id:id,state:saved.state,reason:saved.reason,snapshot_ref:saved.snapshot_ref};
   }catch(error){
    result={import_id:id,state:'failed',reason:error instanceof ScheduleCaptureError?error.message:'schedule_import_unavailable',snapshot_ref:null};
   }
   try{report({event:'schedule_source_poll',source_id:source.source_id,source_revision:String(source.revision),...result});}
   catch{/* 状态接收端失败不改变已持久化的采集结果。 */}
  }
 }
 function schedule(delay){
  timer=setTimeout(()=>{
   pending=poll().finally(()=>{if(!closed)schedule(profile.interval_seconds*1000);});
  },delay);
 }
 schedule(0);
 return {close(){closed=true;clearTimeout(timer);return pending;}};
}
