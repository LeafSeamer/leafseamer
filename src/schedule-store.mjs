import {randomUUID} from 'node:crypto';
import {canonical,digest,same} from './runtime/auth-clock-value.mjs';
import {freeze} from './automation-expression.mjs';
import {readImport} from './schedule-import-original.mjs';
import {scheduleRolling} from './schedule-rolling.mjs';
import {generateRecurrences,validStepWindow} from './schedule-recurrence.mjs';
import {localMilliseconds,namedCalendarRef,openNamedCalendar} from './schedule-calendar.mjs';
import {scheduleDirectory} from './schedule-directory.mjs';
import {scheduleClockStore} from './schedule-clock.mjs';
import {displayDraftStore,readDisplayDraft} from './schedule-display-draft.mjs';

const need=(ok,code)=>{if(!ok)throw Object.assign(new Error('schedule_'+code),{code:'schedule_'+code});};
const fields=(value,names)=>value&&typeof value==='object'&&!Array.isArray(value)&&Object.keys(value).sort().join(',')===names;
const id=value=>typeof value==='string'&&/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$(?![\s\S])/.test(value);
const revision=value=>typeof value==='string'&&/^[1-9][0-9]{0,15}$(?![\s\S])/.test(value);
const nullableRevision=value=>value===null||revision(value);
const pad=value=>value.padStart(20,'0');
const ref=(id,revision,digest)=>({id,revision,digest});
const put=result=>need(result.changes===1,'storage');
const calendarProfile={format:'leafseamer.calendar-fixed-offset/1',calendar:'iso8601',time_scale:'posix-utc',precision:'milliseconds'};
const calendarRef=freeze(ref('calendar.fixed-offset','1',digest(calendarProfile)));
const windowIndex=item=>item.step_windows.map(({step_id,step_window_digest})=>({step_id,step_window_digest}));
const planDigest=body=>digest(body.format==='leafseamer.schedule-version/3'?
 {items:body.items,recurrence:body.recurrence,display_draft_ref:body.display_draft_ref??null,display_rows_digest:body.display_rows_digest??null}:body.format==='leafseamer.schedule-version/2'?
 {items:body.items,display_draft_ref:body.display_draft_ref,display_rows_digest:body.display_rows_digest}:body.items);

function displayView(version,draft){
 const {body}=version;
 need(draft&&same(body.display_draft_ref,draft.ref)&&body.definition_id===draft.body.definition_id&&
  body.display_row_count===draft.body.rows.length&&body.display_rows_digest===digest(draft.body.rows),'integrity');
 const result={scope:body.scope,schedule_id:body.schedule_id,definition_id:body.definition_id,version_ref:version.ref,
  display_draft_ref:draft.ref,rows:draft.body.rows};
 need(Buffer.byteLength(canonical({result}))<=16*1024*1024,'display_size');
 return result;
}

function original(text,checksum){
 const value=JSON.parse(text);
 need(canonical(value)===text&&digest(value)===checksum,'integrity');
 return value;
}
function resolveOffset(value){
 need(typeof value==='string'&&/^[+-](?:0[0-9]|1[0-4]):[0-5][0-9]$(?![\s\S])/.test(value)&&value!=='-00:00','offset');
 const minutes=Number(value.slice(1,3))*60+Number(value.slice(4));
 need(minutes<=14*60,'offset');
 return value[0]==='-'?-minutes:minutes;
}
function actionSteps(publication){
 const {program}=publication.program;
 const steps=program.kind==='rule'?program.groups.flatMap(group=>group.steps):
  program.transitions.flatMap(transition=>[...transition.exit,...transition.transition,...transition.enter]);
 return new Map(steps.filter(step=>step.kind==='action').map(step=>[step.step_id,step.action_binding_id]));
}
function timestamp(ms){
 const value=new Date(ms).toISOString();
 need(value.length===24,'utc_range');
 return value;
}

export function scheduleStore({db,service,activeImports,bootId,isOpen,authority,publications}){
 const scope=freeze({authority_service_id:service.service_id,database_instance_id:service.database_instance_id});
 const calendar=Number(service.schema_revision)>=56?openNamedCalendar():null;
 const seriesEnabled=Number(service.schema_revision)>=57;
 const supportsDisplayVersions=Number(service.schema_revision)>=51;
 const admissions=Number(service.schema_revision)>=38?db.prepare('SELECT body_jcs,body_digest FROM schedule_execution_admission WHERE occurrence_id=?').raw():null;
 const clock=Number(service.schema_revision)>=37?scheduleClockStore(db,scope,bootId,admissions&&((id)=>Boolean(admissions.get(id))),Number(service.schema_revision)>=58):null;
 const insertAdmission=admissions&&db.prepare('INSERT INTO schedule_execution_admission VALUES(?,?,?,?,?,?)');
 const rolling=Number(service.schema_revision)>=58?scheduleRolling({db,scope,calendar,clock,writer,readVersion,readActivation,
  materialize:materializeSeries,actionsFor(version){
   const {definition_id,definition_version,definition_artifact_ref}=version.body;
   const publication=publications.versionForRunInTransaction(definition_id,definition_version);
   need(same(publication.result.artifact_ref,definition_artifact_ref),'artifact');
   return actionSteps(publication);
  }}):null;
 function effectiveItems(version){return rolling?.enabled(version)?[...version.body.items,...rolling.pendingItems(version.ref)]:version.body.items;}
 function advanceClock(activation,version,sample,options){
  clock.advance(activation,{body:{items:effectiveItems(version)},ref:version.ref},sample,options);
 }
 let cursor='';
 function writer(work){need(isOpen()&&db.open&&!db.inTransaction,'writer');return db.transaction(work).immediate();}
 function authorize(authentication,operation_id,definition_id,context_id){
  const proof=authority.authorizeInTransaction({authentication,operation_id,definition_id,context_id,scope});
  need(proof&&same(proof.scope,scope)&&proof.request_epoch===service.request_epoch&&proof.operation_id===operation_id&&
   proof.definition_id===definition_id&&proof.context_id===context_id&&(context_id===null||proof.actor.principal_kind==='human'),'authorization');
  return proof;
 }
 function readVersion(scheduleId,version=null){
  const row=(version===null?db.prepare('SELECT version,body_jcs,body_digest FROM schedule_version WHERE schedule_id=? ORDER BY version DESC LIMIT 1').raw().get(scheduleId):
   db.prepare('SELECT version,body_jcs,body_digest FROM schedule_version WHERE schedule_id=? AND version=?').raw().get(scheduleId,pad(version)));
  if(!row)return null;
  const [column,text,checksum]=row,body=original(text,checksum);
  need((seriesEnabled&&body.format==='leafseamer.schedule-version/3'||body.format==='leafseamer.schedule-version/1'||supportsDisplayVersions&&body.format==='leafseamer.schedule-version/2')&&
   same(body.scope,scope)&&body.schedule_id===scheduleId&&body.version===String(BigInt(column))&&
   body.plan_digest===planDigest(body)&&same(body.calendar_profile_ref,(body.format==='leafseamer.schedule-version/3'||calendar&&body.items.some(item=>Object.hasOwn(item,'time_zone')))?namedCalendarRef:calendarRef),'integrity');
  return {ref:ref(scheduleId,body.version,checksum),body};
 }
 function readActivation(scheduleId,revision=null){
  const row=(revision===null?db.prepare('SELECT revision,body_jcs,body_digest FROM schedule_activation WHERE schedule_id=? ORDER BY revision DESC LIMIT 1').raw().get(scheduleId):
   db.prepare('SELECT revision,body_jcs,body_digest FROM schedule_activation WHERE schedule_id=? AND revision=?').raw().get(scheduleId,pad(revision)));
  if(!row)return null;
  const [column,text,checksum]=row,body=original(text,checksum),version=readVersion(scheduleId,body.schedule_version_ref.revision);
  need(body.format==='leafseamer.schedule-activation/1'&&same(body.scope,scope)&&body.schedule_id===scheduleId&&
   body.revision===String(BigInt(column))&&same(body.schedule_version_ref,version?.ref),'integrity');
  return {ref:ref(body.activation_id,body.revision,checksum),body};
 }
 function definition(scheduleId){return db.prepare('SELECT definition_id FROM schedule_identity WHERE schedule_id=?').pluck().get(scheduleId);}
 function next(value){
  const result=String(BigInt(value??'0')+1n);need(revision(result),'revision_exhausted');return result;
 }
 function occurrence(scheduleId,itemId,key,logical_key={authority_id:scope.authority_service_id,schedule_id:scheduleId,item_id:itemId,one_shot_key:key}){
  const logical_key_digest=digest(logical_key),existing=db.prepare('SELECT one_shot_key,occurrence_id,logical_key_digest FROM schedule_occurrence WHERE schedule_id=? AND item_id=?').raw().get(scheduleId,itemId);
  if(existing){
   need(existing[0]===key&&existing[2]===logical_key_digest,'occurrence_identity');
   return {occurrence_id:existing[1],logical_key_digest};
  }
  const occurrence_id=randomUUID();
  put(db.prepare('INSERT INTO schedule_occurrence VALUES(?,?,?,?,?)').run(scheduleId,itemId,key,occurrence_id,logical_key_digest));
  return {occurrence_id,logical_key_digest};
 }
 function resolveItem(item,actions,scheduleId){
  const named=calendar&&Object.hasOwn(item??{},'time_zone');
  const keys=named?'item_id,local_start,offset,one_shot_key,resolution_digest,steps,time_zone':'item_id,local_start,offset,one_shot_key,steps';
  need(fields(item,keys)&&id(item.item_id)&&id(item.one_shot_key)&&
   Array.isArray(item.steps)&&item.steps.length===actions.size,'item');
  let nominal,zoneFields;
  if(named){
   const resolved=calendar.resolve(item.local_start,item.time_zone);
   const choice=resolved.candidates.find(candidate=>candidate.offset===item.offset);
   need(choice&&choice.resolution_digest===item.resolution_digest,'calendar_selection');
   nominal=Date.parse(choice.nominal_utc);
   zoneFields={time_zone:item.time_zone,canonical_zone:resolved.canonical_zone,resolution_digest:choice.resolution_digest};
  }else nominal=localMilliseconds(item.local_start)-resolveOffset(item.offset)*60000;
  const windows=stepWindows(item.steps,actions,nominal);
  return {...occurrence(scheduleId,item.item_id,item.one_shot_key),item_id:item.item_id,one_shot_key:item.one_shot_key,
   local_start:item.local_start,offset:item.offset,...zoneFields,nominal_utc:timestamp(nominal),step_windows:windows};
 }
 function stepWindows(steps,actions,nominal){
  need(Array.isArray(steps)&&steps.length===actions.size,'step');
  const seen=new Set();
  return steps.map(step=>{
   need(fields(step,'latest_start_offset_ms,role,start_offset_ms,step_id')&&actions.has(step.step_id)&&!seen.has(step.step_id)&&
    ['prepare','on_air','follow_up'].includes(step.role),'step');
   seen.add(step.step_id);
   const {start_offset_ms,latest_start_offset_ms}=step;
   need(validStepWindow(step),'window');
   const start=nominal+start_offset_ms,end=nominal+latest_start_offset_ms;
   const body={step_window_id:randomUUID(),...step,action_binding_id:actions.get(step.step_id),
    not_before:timestamp(start),not_after:timestamp(end),
    window:{not_before_utc_ns:String(BigInt(start)*1000000n),not_after_utc_ns:String(BigInt(end)*1000000n)}};
   return {...body,step_window_digest:digest(body)};
  });
 }
 function prepareSeries(authentication,scheduleId,definitionId,expected,coverage,rules,context=null){
  need(id(scheduleId)&&id(definitionId)&&nullableRevision(expected),'request');
  const {base,cut,live}=writer(()=>{
   authorize(authentication,context?'publishSchedule':'getSchedule',definitionId,context);
   const bound=definition(scheduleId);need(!bound||bound===definitionId,'version_conflict');
   const version=expected===null?null:readVersion(scheduleId,expected);
   need(expected===null||version,'version_conflict');
   if(!context)need((readVersion(scheduleId)?.ref.revision??null)===expected,'version_conflict');
   const cut=rolling?.reviewCut(scheduleId)??null;
   return {base:version,cut,live:cut?rolling.reviewEntries(cut):[]};
  });
  const preview=generateRecurrences({scope,schedule_id:scheduleId,definition_id:definitionId,base,coverage,rules,calendar,rollingAllowed:Boolean(rolling),extraPrevious:live});
  if(cut){preview.body.rolling_cut=cut;preview.preview_digest=digest(preview.body);}
  return preview;
 }
 function materializeSeries(scheduleId,generation,actions){
  const ruleSteps=new Map();
  for(const rule of generation.rules){
   need(rule.steps.length===actions.size&&rule.steps.every(step=>actions.has(step.step_id)),'step');
   const zone=calendar.resolve(rule.anchor_date+'T00:00:00.000',rule.time_zone).canonical_zone;
   const prior=db.prepare('SELECT item_id,series_id,canonical_zone FROM schedule_series_identity WHERE schedule_id=? AND (item_id=? OR series_id=?)').all(scheduleId,rule.item_id,rule.series_id);
   if(prior.length)need(prior.length===1&&prior[0].item_id===rule.item_id&&prior[0].series_id===rule.series_id&&prior[0].canonical_zone===zone,'occurrence_identity');
   else{
    need(!db.prepare('SELECT 1 FROM schedule_occurrence WHERE schedule_id=? AND item_id=?').get(scheduleId,rule.item_id),'occurrence_identity');
    put(db.prepare('INSERT INTO schedule_series_identity VALUES(?,?,?,?)').run(scheduleId,rule.item_id,rule.series_id,zone));
   }
   ruleSteps.set(rule.item_id,rule.steps);
  }
  return generation.entries.filter(entry=>entry.state==='scheduled').map(entry=>{
   const {key,state,...resolved}=entry;
   // 内部主键前缀不属于人员可提交的 item_id，场次和历史仍共用同一个 occurrence_id 外键。
   const record=occurrence(scheduleId,'!'+entry.logical_key_digest,'',key);
   return {...resolved,...record,item_id:key.item_id,recurrence_key:key,step_windows:stepWindows(ruleSteps.get(key.item_id),actions,Date.parse(entry.nominal_utc))};
  });
 }
 function request(authentication,scheduleId,input,operation,definitionId,write){
  need(id(scheduleId)&&id(definitionId)&&fields(input.context,'context_id,idempotency_key')&&id(input.context.context_id)&&id(input.context.idempotency_key),'request');
  const {context:{context_id,idempotency_key},...body}=input;
  const proof=authorize(authentication,operation,definitionId,context_id);
  const key=digest({scope,request_epoch:proof.request_epoch,actor:proof.actor,operation,idempotency_key}),requestDigest=digest({schedule_id:scheduleId,request:body});
  const prior=db.prepare('SELECT request_digest,schedule_id,result_revision,result_digest FROM schedule_request WHERE request_key=?').raw().get(key);
  if(prior){
   need(prior[0]===requestDigest&&prior[1]===scheduleId,'request_conflict');
   const result=(operation==='publishSchedule'?readVersion:readActivation)(scheduleId,String(BigInt(prior[2])));
   need(result?.ref.digest===prior[3]&&same(proof,authorize(authentication,operation,definitionId,context_id)),'integrity');
   return freeze(result);
  }
  if(!write)return null;
  authority.assertRunCapacityInTransaction(proof);
  const result=write(proof),{revision:resultRevision,digest:resultDigest}=result.ref;
  put(db.prepare('INSERT INTO schedule_request VALUES(?,?,?,?,?,?,?)').run(key,context_id,operation,requestDigest,scheduleId,pad(resultRevision),resultDigest));
  need(same(proof,authorize(authentication,operation,definitionId,context_id)),'authorization_changed');
  return freeze(result);
 }
 function timeFor(source,sample){
  need(admissions&&db.inTransaction,'admission_transaction');
  const {schedule_id,occurrence_id,activation_ref}=source;
  need(!admissions.get(occurrence_id),'occurrence_claimed');
  const activation=readActivation(schedule_id);
  need(activation&&same(activation.ref,activation_ref),'activation_conflict');
  const version=readVersion(schedule_id,activation.body.schedule_version_ref.revision);
  if(rolling?.enabled(version))need(rolling.state(version,sample).status==='ready','admission_clock');
  const item=version.body.items.find(item=>item.occurrence_id===occurrence_id)??rolling?.lookup(version,occurrence_id);
  need(item,'admission_occurrence');
  return {activation,version,item,time:clock.admit(activation,item,sample)};
 }
 function openWindow(activation,item,sample){
  try{return clock.admit(activation,item,sample);}
  catch(error){if(['schedule_admission_window','schedule_admission_clock'].includes(error?.code))return null;throw error;}
 }
 function readActionScheduleInTransaction(execution,step){
  need(db.inTransaction&&execution.origin_kind==='schedule'&&same(execution.scope,scope),'admission_transaction');
  const claim=execution.admission_ref,row=admissions.get(claim.object_id);
  need(row&&row[1]===claim.digest,'admission_integrity');
  const admission=original(...row),{schedule_id,occurrence_id}=admission;
  const activated=readActivation(schedule_id,admission.activation_ref.revision),version=readVersion(schedule_id,admission.schedule_version_ref.revision);
  need(activated&&version&&admission.execution_id===execution.execution_id&&admission.run_id===execution.run_id&&
   same(admission.scope,scope)&&same(execution.artifact_ref,admission.artifact_ref)&&same(admission.artifact_ref,version.body.definition_artifact_ref)&&
   same(activated.ref,admission.activation_ref)&&same(activated.body.schedule_version_ref,version.ref)&&
   same(admission.schedule_version_ref,version.ref),'admission_integrity');
  const occurrence=version.body.items.find(item=>item.occurrence_id===occurrence_id)??rolling?.lookup(version,occurrence_id);
  const window=occurrence?.step_windows.find(window=>window.step_id===step.step_id);
  need(occurrence&&admission.occurrence_plan_digest===digest(occurrence)&&window&&
   window.action_binding_id===step.payload.binding.action_binding_ref.id,'admission_step_window');
  const window_index=windowIndex(occurrence);
  need(admission.step_window_index_digest===digest(window_index),'admission_integrity');
  return freeze({admission,step_window:window,window_index});
 }
 return Object.freeze({
  ...(rolling&&{getGeneration(authentication,{schedule_id,version,generation_id}){
   need(id(schedule_id)&&revision(version)&&id(generation_id),'request');
   return writer(()=>{
    const bound=definition(schedule_id);need(bound,'missing');
    const proof=authorize(authentication,'getSchedule',bound,null);
    const generation=rolling.generation(schedule_id,version,generation_id);need(generation,'missing');
    need(same(proof,authorize(authentication,'getSchedule',bound,null)),'authorization_changed');
    return freeze(generation);
   });
  }}),
  ...(seriesEnabled&&{previewRecurrences(authentication,{schedule_id,definition_id,expected_version,coverage,rules}){
   return prepareSeries(authentication,schedule_id,definition_id,expected_version,coverage,rules);
  }}),
  ...(calendar&&{resolveLocalTime(authentication,{definition_id,local_start,time_zone}){
   need(id(definition_id),'request');
   return writer(()=>{
    authorize(authentication,'getSchedule',definition_id,null);
    return calendar.resolve(local_start,time_zone);
   });
  }}),
  ...(Number(service.schema_revision)>=55&&{cancelImport(authentication,input){
   need(fields(input,'context,import_id,source_ref')&&id(input.import_id)&&fields(input.context,'context_id,idempotency_key')&&
    id(input.context.context_id)&&id(input.context.idempotency_key)&&fields(input.source_ref,'digest,id,revision,scope'),'request');
   const {import_id,source_ref,context:{context_id,idempotency_key}}=input;
   let controller;
   const result=writer(()=>{
    const operation='cancelScheduleImport',proof=authorize(authentication,operation,null,context_id);
    const key=digest({scope,request_epoch:proof.request_epoch,actor:proof.actor,operation,idempotency_key});
    const requestDigest=digest({import_id,source_ref});
    const prior=db.prepare('SELECT import_id,request_digest FROM schedule_import_cancellation WHERE request_key=?').get(key);
    if(prior)need(prior.import_id===import_id&&prior.request_digest===requestDigest,'request_conflict');
    const current=readImport(db,scope,import_id,{includeCapture:false});
    need(current,'missing');need(same(current.source_ref,source_ref),'request_conflict');
    if(prior){need(current.state==='cancelled','integrity');return current;}
    need(current.state==='fetching'&&activeImports.has(import_id),'import_terminal');
    authority.assertRunCapacityInTransaction(proof);
    put(db.prepare('INSERT INTO schedule_import_result VALUES(?,?,?,NULL,NULL)').run(import_id,new Date().toISOString(),'schedule_import_cancelled'));
    put(db.prepare('INSERT INTO schedule_import_cancellation VALUES(?,?,?,?,?)').run(key,import_id,context_id,requestDigest,canonical(proof)));
    need(same(proof,authorize(authentication,operation,null,context_id)),'authorization_changed');
    controller=activeImports.get(import_id);
    return readImport(db,scope,import_id,{includeCapture:false});
   });
   controller?.abort();
   return result;
  }}),
  ...(Number(service.schema_revision)>=54&&scheduleDirectory({db,scope,writer,authority})),
  ...(Number(service.schema_revision)>=50&&displayDraftStore({db,scope,writer,authorize,authority,rollbackEnabled:Number(service.schema_revision)>=53})),
  ...(supportsDisplayVersions&&{getDisplayVersion(authentication,scheduleId,version){
   need(id(scheduleId)&&nullableRevision(version),'request');
   return writer(()=>{
    const bound=definition(scheduleId);need(bound,'missing');
    const proof=authorize(authentication,'getSchedule',bound,null),published=readVersion(scheduleId,version);
    need(published?.body.display_draft_ref,'missing');
    const draft=readDisplayDraft(db,scope,scheduleId,published.body.display_draft_ref.revision);
    const result=displayView(published,draft);
    need(same(proof,authorize(authentication,'getSchedule',bound,null)),'authorization_changed');
    return freeze(result);
   });
  }}),
  ...(admissions&&{timeForAdmissionInTransaction(source,sample){return freeze(timeFor(source,sample).time);},
   readActionScheduleInTransaction,
   canStartActionInTransaction(execution,step,sample){
    const {admission,step_window}=readActionScheduleInTransaction(execution,step);
    return clock.canStartStep(admission,step_window,sample);
   },
   prepareAdmissionInTransaction(source,run,execution_id,steps,readClock){
   need(db.inTransaction&&typeof readClock==='function','admission_transaction');
   const {schedule_id,occurrence_id,activation_ref}=source;
   const {activation,version,item,time}=timeFor(source,readClock());
   need(same(run.scope,scope)&&run.definition_id===version.body.definition_id&&run.definition_version===version.body.definition_version&&
    same(run.artifact_ref,version.body.definition_artifact_ref),'admission_artifact');
   const byStep=new Map(item.step_windows.map(step=>[step.step_id,step]));
   const first=steps.find(({step})=>step.step_id===time.first_step_id);
   const actions=steps.filter(({step})=>step.kind==='action');
   need(first?.step.kind==='action'&&first.dependencies.length===0&&actions.every(({step,action})=>
    byStep.get(step.step_id)?.action_binding_id===action.action_binding_ref.id),'admission_steps');
   const body=freeze({format:'leafseamer.schedule-admission/1',scope,service_boot_id:bootId,occurrence_id,schedule_id,execution_id,
    logical_key_digest:item.logical_key_digest,occurrence_plan_digest:digest(item),step_window_index_digest:digest(windowIndex(item)),
    run_id:run.run_id,artifact_ref:run.artifact_ref,activation_ref:activation.ref,
    schedule_version_ref:version.ref,...time});
   const text=canonical(body),checksum=digest(body);
   need(Buffer.byteLength(text)<=8192,'admission_capacity');
   return Object.freeze({body,text,checksum,sealInTransaction(){
    const sample=readClock();
    if(rolling?.enabled(version))need(rolling.state(version,sample).status==='ready','admission_clock');
    const current=clock.admit(activation,item,sample);
    need(BigInt(current.clock.tick_ns)>=BigInt(body.clock.tick_ns)&&same(current.boundary_ref,body.boundary_ref)&&
     same(current.reference_binding,body.reference_binding),'admission_clock_changed');
    put(insertAdmission.run(occurrence_id,execution_id,schedule_id,pad(activation.ref.revision),text,checksum));
   }});
  }}),
  ...(clock&&{reconcileClock(readClock,isBusy=null,{collectDue=false}={}){
   need(typeof readClock==='function','clock_reader');
   const rows=writer(()=>db.prepare('SELECT DISTINCT schedule_id FROM schedule_activation WHERE schedule_id>? ORDER BY schedule_id COLLATE BINARY LIMIT 8').pluck().all(cursor));
   if(rolling)for(const id of rows){
    try{rolling.extend(id,readClock);}
    catch(error){
     if(!['schedule_capacity','schedule_calendar_range','schedule_generation_capacity'].includes(error?.code))throw error;
    }
   }
   const result=writer(()=>{
    const due=[];
    for(const id of rows){
     const activation=readActivation(id),version=readVersion(id,activation.body.schedule_version_ref.revision);
     const items=effectiveItems(version);if(!items.length)continue;
     const sample=readClock();
     const ready=!rolling?.enabled(version)||rolling.state(version,sample).status==='ready';
     clock.advance(activation,{ref:version.ref,body:{items}},sample,{coverageReady:ready});
     if(!ready)continue;
     const {definition_id,definition_version,definition_artifact_ref}=version.body;
     const busy=admissions&&sample&&isBusy?.(definition_id);
     if(admissions&&sample&&(busy||collectDue)){
      for(const item of items){
       if(admissions.get(item.occurrence_id))continue;
       const time=openWindow(activation,item,sample);
       if(!time)continue;
       if(busy)clock.blockBusy(activation,item,time);
       else due.push({schedule_id:id,occurrence_id:item.occurrence_id,activation_ref:activation.ref,
        definition_id,definition_version,definition_artifact_ref});
      }
     }
    }
    return {rows,due};
   });
   cursor=result.rows.length===8?result.rows.at(-1):'';
   return result.due;
  }}),
  publish(authentication,scheduleId,value){
   const input=structuredClone(value);
   const withDisplay=supportsDisplayVersions&&Object.hasOwn(input??{},'display_draft_ref');
   const keys=withDisplay?'context,definition_id,definition_version,display_draft_ref,expected_artifact_ref,expected_version,items':
    'context,definition_id,definition_version,expected_artifact_ref,expected_version,items';
   const recurring=seriesEnabled&&Object.hasOwn(input??{},'recurrence');
   need(fields(input,recurring?keys+',recurrence':keys)&&revision(input.definition_version)&&nullableRevision(input.expected_version)&&Array.isArray(input.items)&&
    (input.items.length>0||withDisplay||recurring)&&input.items.length<=256,'request');
   let generation;
   if(recurring){
    need(fields(input.recurrence,'coverage,preview_digest,rules')&&fields(input.context,'context_id,idempotency_key')&&id(input.context.context_id),'request');
    const replay=writer(()=>request(authentication,scheduleId,input,'publishSchedule',input.definition_id,null));
    if(replay)return replay;
    const preview=prepareSeries(authentication,scheduleId,input.definition_id,input.expected_version,input.recurrence.coverage,input.recurrence.rules,input.context.context_id);
    need(preview.preview_digest===input.recurrence.preview_digest,'version_conflict');
    generation=preview.body;
   }
   return writer(()=>request(authentication,scheduleId,input,'publishSchedule',input.definition_id,proof=>{
    const prior=readVersion(scheduleId),bound=definition(scheduleId);
    need((prior?.body.version??null)===input.expected_version&&(!bound||bound===input.definition_id),'version_conflict');
    const publication=publications.versionForRunInTransaction(input.definition_id,input.definition_version),artifact=publication.result.artifact_ref;
    need(same(artifact,input.expected_artifact_ref),'artifact');
    const draft=withDisplay?readDisplayDraft(db,scope,scheduleId):null;
    if(withDisplay)need(draft&&draft.body.definition_id===input.definition_id&&same(draft.ref,input.display_draft_ref),'version_conflict');
    else need(!prior?.body.display_draft_ref,'version_conflict');
    need(!prior?.body.recurrence||generation,'version_conflict');
    if(rolling){
     const cut=rolling.reviewCut(scheduleId);
     need(same(cut,generation?.rolling_cut??null)&&(!cut||generation.coverage.through_date>=cut.covered_through),'version_conflict');
    }
    if(generation&&prior?.body.recurrence){
     const floor=prior.body.recurrence.coverage;
     need(generation.coverage.from_date>=floor.from_date&&generation.coverage.through_date>=floor.through_date,'version_conflict');
    }
    const itemIds=[...input.items.map(item=>item?.item_id),...(generation?.rules??[]).map(rule=>rule.item_id)];
    if(draft){
     const displayIds=new Set(draft.body.rows.map(row=>row.logical_item_id));
     need(itemIds.every(item=>!displayIds.has(item)),'item');
    }
    const actions=itemIds.length?actionSteps(publication):new Map();
    const count=input.items.length+(generation?.entries.filter(e=>e.state==='scheduled').length??0);
    need((!itemIds.length||actions.size>0)&&actions.size<=256&&count<=256&&actions.size*count<=2048&&
     itemIds.every(id)&&new Set(itemIds).size===itemIds.length,'capacity');
    if(!bound)put(db.prepare('INSERT INTO schedule_identity VALUES(?,?)').run(scheduleId,input.definition_id));
    if(seriesEnabled)for(const item of input.items)need(!db.prepare('SELECT 1 FROM schedule_series_identity WHERE schedule_id=? AND item_id=?').get(scheduleId,item.item_id),'occurrence_identity');
    const items=input.items.map(item=>resolveItem(item,actions,scheduleId)),version=next(prior?.body.version);
    if(generation)items.push(...materializeSeries(scheduleId,generation,actions));
    const body={format:generation?'leafseamer.schedule-version/3':draft?'leafseamer.schedule-version/2':'leafseamer.schedule-version/1',scope,schedule_id:scheduleId,version,definition_id:input.definition_id,
     definition_version:input.definition_version,definition_artifact_ref:artifact,calendar_profile_ref:generation||items.some(item=>Object.hasOwn(item,'time_zone'))?namedCalendarRef:calendarRef,items,authorization:proof};
    if(generation)body.recurrence=generation;
    if(draft)Object.assign(body,{display_draft_ref:draft.ref,display_row_count:draft.body.rows.length,display_rows_digest:digest(draft.body.rows)});
    body.plan_digest=planDigest(body);
    const text=canonical(body),checksum=digest(body);
    need(Buffer.byteLength(text)<=1048576,'capacity');
    const result={body,ref:ref(scheduleId,version,checksum)};
    if(draft)displayView(result,draft);
    put(db.prepare('INSERT INTO schedule_version VALUES(?,?,?,?,?,?)').run(scheduleId,pad(version),input.definition_id,input.definition_version,text,checksum));
    return result;
   }));
  },
  activate(authentication,scheduleId,value,readClock=null){
   const input=structuredClone(value);
   need(fields(input,'context,expected_revision,schedule_version_ref')&&nullableRevision(input.expected_revision)&&id(scheduleId)&&
    fields(input.schedule_version_ref,'digest,id,revision')&&input.schedule_version_ref.id===scheduleId&&revision(input.schedule_version_ref.revision),'request');
   return writer(()=>request(authentication,scheduleId,input,'activateSchedule',definition(scheduleId),proof=>{
    const version=readVersion(scheduleId,input.schedule_version_ref.revision),prior=readActivation(scheduleId);
    need((prior?.body.revision??null)===input.expected_revision,'activation_conflict');
    need(version&&same(version.ref,input.schedule_version_ref),'version');
    if(rolling&&prior&&!same(prior.body.schedule_version_ref,version.ref)){
     const cut=rolling.reviewCut(scheduleId);
     need(!cut||same(cut,version.body.recurrence?.rolling_cut),'activation_conflict');
    }
    const sample=clock&&readClock?readClock():null;
    if(clock&&prior)advanceClock(prior,readVersion(scheduleId,prior.body.schedule_version_ref.revision),sample,{replacing:true});
    const body={format:'leafseamer.schedule-activation/1',scope,activation_id:randomUUID(),schedule_id:scheduleId,revision:next(prior?.body.revision),
     schedule_version_ref:version.ref,prior_ref:prior?.ref??null,authorization:proof};
    const checksum=digest(body);
    put(db.prepare('INSERT INTO schedule_activation VALUES(?,?,?,?,?)').run(scheduleId,pad(body.revision),pad(version.ref.revision),canonical(body),checksum));
    const activation={body,ref:ref(body.activation_id,body.revision,checksum)};
    if(clock&&sample)advanceClock(activation,version,sample,{coverageReady:!rolling?.enabled(version)||rolling.state(version,sample).status==='ready'});
    return activation;
   }));
  },
  get(authentication,scheduleId,version=null,{readClock,inspect}={}){
   need(id(scheduleId)&&nullableRevision(version),'request');
   return writer(()=>{
    const bound=definition(scheduleId);need(bound,'missing');
    const proof=authorize(authentication,'getSchedule',bound,null);
    const result={version:readVersion(scheduleId,version),activation:readActivation(scheduleId)};
    need(result.version,'missing');
    const canInspect=admissions&&readClock&&inspect&&same(result.activation?.body.schedule_version_ref,result.version.ref);
    let sample;
    if(rolling?.enabled(result.version)){
     const {latest,evidence,...progress}=rolling.state(result.version,readClock?.());
     result.rolling={...progress,latest_generation_id:latest?.generation_id??null};
    }
    if(clock)result.occurrences=effectiveItems(result.version).map(item=>{
     const {occurrence_id}=item;
     const row=admissions?.get(occurrence_id);
     if(row)return {occurrence_id,state:'accepted',admission:original(...row)};
     const status={occurrence_id,...clock.status(occurrence_id)};
     if(!canInspect||result.rolling&&result.rolling.status!=='ready'||status.state!=='tracking')return status;
     if(sample===undefined)sample=readClock()??null;
     const time=sample&&openWindow(result.activation,item,sample);
     if(!time)return status;
     const {definition_id,definition_version,definition_artifact_ref}=result.version.body;
     const qualification=inspect({definition_id,definition_version,definition_artifact_ref,first_step_id:time.first_step_id});
     return {...status,qualification:{first_step_id:time.first_step_id,observed_tick_ns:time.clock.tick_ns,
      ...qualification}};
    });
    need(same(proof,authorize(authentication,'getSchedule',bound,null)),'authorization_changed');
    return freeze(result);
   });
  }
 });
}
