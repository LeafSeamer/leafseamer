import {createHash,randomUUID} from 'node:crypto';
import {canonical,digest,same} from './runtime/auth-clock-value.mjs';
import {readImport,readSourceStatus} from './schedule-import-original.mjs';

const need=(ok,code)=>{if(!ok)throw Object.assign(new Error('schedule_'+code),{code:'schedule_'+code});};
const id=v=>typeof v==='string' && /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$(?![\s\S])/.test(v);
const revision=v=>typeof v==='string' && /^[1-9][0-9]{0,14}$(?![\s\S])/.test(v);
const shape=(v,keys)=>v && typeof v==='object' && !Array.isArray(v) && Object.keys(v).sort().join(',')===keys;
const view=row=>({title:row.title,display_time:row.display_time});
const maxRows=10000;
const rowsById=rows=>new Map(rows.map(row=>[row.logical_item_id,row]));
function checkSelection({expected_revision,selected,confirm_removals}){
 need((expected_revision===null||revision(expected_revision))&&typeof confirm_removals==='boolean'&&Array.isArray(selected)&&
  selected.length>0&&selected.length<=2*maxRows&&selected.every((v,i)=>Number.isInteger(v)&&v>=0&&(i===0||v>selected[i-1])),'request');
}

// 保留现存行的相对次序。恢复的行优先跟随原有前邻，否则置于原有后邻之前。
function restoreOrder(current,prior,added){
 if(!added.size)return [...current.values()];
 const groups=new Map(),leading=[];
 let anchor=null,firstSurvivor=null;
 for(const row of prior){
  const id=row.logical_item_id;
  if(added.has(id)){
   if(anchor===null)leading.push(row);
   else groups.get(anchor).push(row);
  }else if(current.has(id)){
   anchor=id;firstSurvivor??=id;groups.set(id,[]);
  }
 }
 const ordered=firstSurvivor===null?[...leading]:[];
 for(const [id,row] of current){
  if(added.has(id))continue;
  if(id===firstSurvivor)ordered.push(...leading);
  ordered.push(row,...(groups.get(id)??[]));
 }
 return ordered;
}

function encode(value){
 const text=canonical(value);
 const checksum='sha256:'+createHash('sha256').update(text).digest('hex');
 const ref={scope:value.scope,id:value.diff_id??value.schedule_id,revision:value.revision,digest:checksum};
 const envelopeBytes=Buffer.byteLength(canonical({result:{ref,body:null}}))-4;
 need(Buffer.byteLength(text)+envelopeBytes<=16*1024*1024,'display_size');
 return [text,checksum];
}

function original(scope,row){
  if(!row)return null;
  const body=JSON.parse(row.body_jcs);
  need(same(body.scope,scope)&&digest(body)===row.body_digest,'integrity');
  return {body,ref:{scope,id:body.diff_id??body.schedule_id,revision:body.revision,digest:row.body_digest}};
}
export function readDisplayDraft(db,scope,schedule,version=null){
  const row=version===null?db.prepare('SELECT * FROM schedule_display_draft WHERE schedule_id=? ORDER BY revision DESC LIMIT 1').get(schedule):
   db.prepare('SELECT * FROM schedule_display_draft WHERE schedule_id=? AND revision=?').get(schedule,Number(version));
  return original(scope,row);
}
export function displayDraftStore({db,scope,writer,authorize,authority,rollbackEnabled}){
 const reference=(id,revision,digest)=>({scope,id,revision,digest});
 const draft=(schedule,version)=>readDisplayDraft(db,scope,schedule,version);
 function diff(ref,schedule,definition){
  need(id(ref?.id),'request');
  const value=original(scope,db.prepare('SELECT * FROM schedule_display_diff WHERE diff_id=? AND schedule_id=? AND definition_id=?').get(ref.id,schedule,definition));
  need(value&&same(value.ref,ref),'version_conflict');
  return value;
 }
 function target(schedule,definition){
  const bound=db.prepare('SELECT definition_id FROM schedule_identity WHERE schedule_id=?').pluck().get(schedule);
  need(!bound||bound===definition,'missing');
  need(db.prepare('SELECT 1 FROM definition_head WHERE definition_id=?').get(definition),'missing');
  return bound;
 }
 function mutation(handle,operation,input,work){
  const {schedule_id,definition_id,context,...payload}=input;
  need(id(schedule_id)&&id(definition_id)&&shape(context,'context_id,idempotency_key')&&id(context.context_id)&&id(context.idempotency_key),'request');
  return writer(()=>{
   function proof(){return authorize(handle,operation,definition_id,context.context_id);}
   const actor=proof();
   const importAccess=()=>authorize(handle,'readUnboundScheduleImport',null,null);
   const sourceProof=operation==='previewDisplayImport'?importAccess():null;
   const key=digest({scope,request_epoch:actor.request_epoch,actor:actor.actor,operation,idempotency_key:context.idempotency_key});
   const checksum=digest({schedule_id,definition_id,payload});
   const prior=db.prepare('SELECT request_digest,diff_id,draft_revision FROM schedule_display_request WHERE request_key=?').get(key);
   let result;
   if(prior){
    need(prior.request_digest===checksum,'request_conflict');
    result=prior.draft_revision===null?original(scope,db.prepare('SELECT * FROM schedule_display_diff WHERE diff_id=?').get(prior.diff_id)):
     draft(schedule_id,String(prior.draft_revision));
    need(result,'integrity');
   }else{
    authority.assertRunCapacityInTransaction(actor);
    const bound=target(schedule_id,definition_id);
    result=work(bound);
    db.prepare('INSERT INTO schedule_display_request VALUES(?,?,?,?,?,?)').run(key,context.context_id,checksum,
     result.body.diff_id??result.body.diff_ref.id,result.body.diff_id?null:Number(result.ref.revision),canonical(actor));
   }
   need(same(proof(),actor)&&(!sourceProof||same(sourceProof,importAccess())),'authorization_changed');
   return result;
  });
 }
 function read(handle,input,operation,get){
  need(id(input.schedule_id)&&id(input.definition_id),'request');
  return writer(()=>{
   const proof=authorize(handle,operation,input.definition_id,null);
   target(input.schedule_id,input.definition_id);
   const result=get();
   need(result,'missing');
   need(same(proof,authorize(handle,operation,input.definition_id,null)),'authorization_changed');
   return result;
  });
 }
 function saveDiff(body){
  const [text,checksum]=encode(body);
  db.prepare('INSERT INTO schedule_display_diff VALUES(?,?,?,?,?,?)').run(body.diff_id,body.schedule_id,body.definition_id,body.snapshot_ref.id,text,checksum);
  return {body,ref:reference(body.diff_id,'1',checksum)};
 }
 function saveDraft(input,base,rows){
  need(rows.length<=maxRows,'display_size');
  const version=String(Number(input.expected_revision??0)+1);need(revision(version),'capacity');
  const {schedule_id,definition_id,diff_ref,selected,confirm_removals}=input;
  const body={format:'leafseamer.display-schedule-draft/1',scope,schedule_id,definition_id,revision:version,
   prior_ref:base?.ref??null,diff_ref,selected,confirm_removals,rows};
  const [text,checksum]=encode(body);
  db.prepare('INSERT INTO schedule_display_draft VALUES(?,?,?,?,?)').run(schedule_id,Number(version),diff_ref.id,text,checksum);
  return {body,ref:reference(schedule_id,version,checksum)};
 }
 function checkedDraft(scheduleId,ref){
  need(revision(ref?.revision),'request');
  const result=draft(scheduleId,ref.revision);
  need(result&&same(result.ref,ref),'version_conflict');return result;
 }
 return {
  ...(rollbackEnabled&&{
   previewDisplayRollback(handle,input){
    const {schedule_id,definition_id,expected_revision,applied_draft_ref}=input;
    need(revision(expected_revision),'request');
    return mutation(handle,'previewDisplayRollback',input,()=>{
     const base=draft(schedule_id);need(base?.ref.revision===expected_revision,'version_conflict');
     const applied=checkedDraft(schedule_id,applied_draft_ref);
     const imported=diff(applied.body.diff_ref,schedule_id,definition_id).body;
     need(imported.format==='leafseamer.display-import-diff/1','version_conflict');
     const previous=applied.body.prior_ref?checkedDraft(schedule_id,applied.body.prior_ref).body.rows:[];
     const prior=rowsById(previous),written=rowsById(applied.body.rows),current=rowsById(base.body.rows);
     const changes=[];
     for(const index of applied.body.selected){
      const {logical_item_id,source_record_key}=imported.changes[index];
      const after=prior.get(logical_item_id)??null,before=current.get(logical_item_id)??null,expected=written.get(logical_item_id)??null;
      if(same(before,after))continue;
      const conflict=!same(before,expected);
      const kind=conflict?'conflict':after===null?'removed':before===null?'added':'changed';
      changes.push({kind,logical_item_id,source_record_key,before,after,...(conflict&&{expected})});
     }
     return saveDiff({format:'leafseamer.display-rollback-diff/1',scope,diff_id:randomUUID(),revision:'1',schedule_id,definition_id,
      source_ref:imported.source_ref,snapshot_ref:imported.snapshot_ref,base_draft_ref:base.ref,applied_draft_ref,changes});
    });
   },
   applyDisplayRollback(handle,input){
    checkSelection(input);
    return mutation(handle,'applyDisplayRollback',input,()=>{
     const {schedule_id,definition_id,expected_revision,diff_ref}=input,base=draft(schedule_id);
     const reviewed=diff(diff_ref,schedule_id,definition_id).body;
     need(reviewed.format==='leafseamer.display-rollback-diff/1'&&base?.ref.revision===expected_revision&&same(base.ref,reviewed.base_draft_ref),'version_conflict');
     const rows=rowsById(base.body.rows),added=new Set();
     for(const index of input.selected){
      const change=reviewed.changes[index];need(change,'request');
      need(change.kind!=='conflict','version_conflict');
      if(change.kind==='removed'){need(input.confirm_removals,'removal_confirmation');rows.delete(change.logical_item_id);}
      else{
       if(change.kind==='added')added.add(change.logical_item_id);
       rows.set(change.logical_item_id,change.after);
      }
     }
     const priorRef=checkedDraft(schedule_id,reviewed.applied_draft_ref).body.prior_ref;
     const previous=added.size&&priorRef?checkedDraft(schedule_id,priorRef).body.rows:[];
     return saveDraft(input,base,restoreOrder(rows,previous,added));
    });
   }
  }),
  getImportSourceStatus(handle,sourceId){
   need(id(sourceId),'request');
   return writer(()=>{
    const proof=authorize(handle,'readUnboundScheduleImport',null,null);
    const result=readSourceStatus(db,scope,sourceId);need(result,'missing');
    need(same(proof,authorize(handle,'readUnboundScheduleImport',null,null)),'authorization_changed');
    return result;
   });
  },
  previewDisplayImport(handle,input){
   const {schedule_id,definition_id,snapshot_ref,expected_revision}=input;
   need(id(snapshot_ref?.id)&&(expected_revision===null||revision(expected_revision)),'request');
   return mutation(handle,'previewDisplayImport',input,()=>{
    const base=draft(schedule_id);
    need((base?.ref.revision??null)===expected_revision,'version_conflict');
    const saved=readImport(db,scope,snapshot_ref.id);
    need(saved?.state==='validated'&&same(saved.snapshot_ref,snapshot_ref),'version_conflict');
    const source=saved.source_ref.id, previous=new Map();
    for(const row of base?.body.rows??[])if(row.source_id===source)previous.set(row.source_record_key,row);
    const changes=[];
    for(const row of saved.capture.rows){
     const key=row.source_record_key, old=previous.get(key), after=view(row), before=old?view(old):null;
     previous.delete(key);
     if(!same(before,after))changes.push({kind:old?'changed':'added',source_record_key:key,
      logical_item_id:old?.logical_item_id??digest([scope,schedule_id,source,key]),before,after});
    }
    for(const old of previous.values())changes.push({kind:'removed',source_record_key:old.source_record_key,
     logical_item_id:old.logical_item_id,before:view(old),after:null});
    const diff_id=randomUUID(),body={format:'leafseamer.display-import-diff/1',scope,diff_id,revision:'1',schedule_id,definition_id,
     source_ref:saved.source_ref,snapshot_ref,base_draft_ref:base?.ref??null,empty_source:saved.capture.row_count===0,changes};
    return saveDiff(body);
   });
  },
  applyDisplayImport(handle,input){
   const {schedule_id,definition_id,diff_ref,expected_revision,selected,confirm_removals}=input;
   checkSelection(input);
   return mutation(handle,'applyDisplayImport',input,bound=>{
    const reviewed=diff(diff_ref,schedule_id,definition_id).body,base=draft(schedule_id);
    need(reviewed.format==='leafseamer.display-import-diff/1'&&(base?.ref.revision??null)===expected_revision&&same(base?.ref??null,reviewed.base_draft_ref),'version_conflict');
    const rows=new Map((base?.body.rows??[]).map(row=>[row.logical_item_id,row]));
    for(const index of selected){
     const change=reviewed.changes[index];need(change,'request');
     if(change.kind==='removed'){need(confirm_removals,'removal_confirmation');rows.delete(change.logical_item_id);}
     else rows.set(change.logical_item_id,{mode:'display_only',logical_item_id:change.logical_item_id,source_id:reviewed.source_ref.id,
      source_record_key:change.source_record_key,import_id:reviewed.snapshot_ref.id,...change.after});
    }
    if(!bound)db.prepare('INSERT INTO schedule_identity VALUES(?,?)').run(schedule_id,definition_id);
    return saveDraft(input,base,[...rows.values()]);
   });
  },
  getDisplayDiff(handle,input){return read(handle,input,'getDisplayDiff',()=>diff(input.diff_ref,input.schedule_id,input.definition_id));},
  getDisplayDraft(handle,input){
   need(input.version===null||revision(input.version),'request');
   return read(handle,input,'getSchedule',()=>draft(input.schedule_id,input.version));
  }
 };
}
