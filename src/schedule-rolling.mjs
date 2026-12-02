import {randomUUID} from 'node:crypto';
import {canonical,digest,same} from './runtime/auth-clock-value.mjs';
import {generateRecurrences} from './schedule-recurrence.mjs';

const day=86400000;
const addDays=(value,count)=>new Date(Date.parse(value+'T00:00:00Z')+count*day).toISOString().slice(0,10);
function utcDate(ns){
 const ms=Number(BigInt(ns)/1000000n);
 need(Number.isSafeInteger(ms)&&Math.abs(ms)<8640000000000000-day*32,'schedule_calendar_range');
 return new Date(ms).toISOString().slice(0,10);
}
const min=(a,b)=>a<b?a:b;
const max=(a,b)=>a>b?a:b;
const enabled=version=>Boolean(version?.body.recurrence?.coverage.rolling_days);
const need=(ok,code)=>{if(!ok)throw Object.assign(new Error(code),{code});};
function original(row){
 if(!row)return null;
 const body=JSON.parse(row.body_jcs);
 need(digest(body)===row.body_digest,'schedule_generation_integrity');
 return body;
}

export function scheduleRolling({db,scope,calendar,clock,writer,readVersion,readActivation,materialize,actionsFor}){
 const head=db.prepare('SELECT generation_id,through_date FROM schedule_generation WHERE schedule_id=? AND version=? ORDER BY through_date DESC LIMIT 1');
 const find=db.prepare('SELECT body_jcs,body_digest FROM schedule_generation_item WHERE schedule_id=? AND version=? AND occurrence_id=?');
 const pending=db.prepare(`SELECT i.body_jcs,i.body_digest FROM schedule_generation_pending p JOIN schedule_generation_item i
  USING(schedule_id,version,occurrence_id) WHERE p.schedule_id=? AND p.version=? ORDER BY i.rowid LIMIT 257`);
 const byId=db.prepare('SELECT body_jcs,body_digest FROM schedule_generation WHERE schedule_id=? AND version=? AND generation_id=?');
 const miss=db.prepare('INSERT INTO schedule_generation_missed VALUES(?,?,?,?,?,?,?)');
 const insert=db.prepare('INSERT INTO schedule_generation VALUES(?,?,?,?,?,?,?)');
 const insertItem=db.prepare('INSERT INTO schedule_generation_item VALUES(?,?,?,?,?,?)');
 function state(version,sample){
  const {schedule_id,version:revision,recurrence}=version.body;
  const latest=head.get(schedule_id,revision)??null;
  const through=latest?.through_date??recurrence.coverage.through_date;
  const evidence=clock.coverageTime(sample);
  const end=recurrence.rules.reduce((value,rule)=>max(value,rule.end_date??'2099-12-31'),through);
  if(!evidence)return {status:'awaiting_reference',covered_through:through,latest};
  const today=utcDate(evidence.upper_utc_ns);
  // 两日包含跨时区的最早 UTC 以及最多提前一日的准备步骤。
  const required=min(end,addDays(today,2)),target=min(end,addDays(today,recurrence.coverage.rolling_days));
  return {status:through>=required?'ready':'insufficient_coverage',covered_through:through,latest,today,required,target,evidence};
 }
 function pendingItems(ref){
  const rows=pending.all(ref.id,ref.revision);
  need(rows.length<=256,'schedule_generation_capacity');
  return rows.map(original);
 }
 function extend(scheduleId,readClock){
  const source=writer(()=>{
   const activation=readActivation(scheduleId);
   if(!activation)return null;
   const version=readVersion(scheduleId,activation.body.schedule_version_ref.revision);
   if(!enabled(version))return null;
   const progress=state(version,readClock());
   if(!progress.target||progress.covered_through>=progress.target)return null;
   return {activation,version,progress};
  });
  if(!source)return;
  const {version,activation,progress}=source,{recurrence,definition_id}=version.body;
  const from_date=addDays(progress.covered_through,1);
  // 即使按最迟偏移和最大步骤窗口计算，这些未生成日期也已全部过去。
  const past=addDays(utcDate(progress.evidence.lower_utc_ns),-3);
  const historical=from_date<=past;
  const through_date=historical?min(past,progress.target):from_date;
  const coverage={from_date,through_date};
  const generation=historical?null:generateRecurrences({calendar,scope,schedule_id:scheduleId,definition_id,
   base:null,coverage,rules:recurrence.rules}).body;
  writer(()=>{
   const current=readActivation(scheduleId);
   if(!same(current?.ref,activation.ref))return;
   const sample=readClock(),fresh=state(version,sample);
   if(!fresh.target||fresh.today!==progress.today||fresh.covered_through!==progress.covered_through)return;
   if(historical&&through_date>addDays(utcDate(fresh.evidence.lower_utc_ns),-3))return;
   const existing=pendingItems(version.ref);
   const added=generation?.entries.filter(e=>e.state==='scheduled').length??0;
   const actions=generation?actionsFor(version):null;
   if(existing.length+added>256||existing.reduce((n,i)=>n+i.step_windows.length,0)+added*(actions?.size??0)>2048)return;
   const id=randomUUID(),items=generation?materialize(scheduleId,generation,actions).map(item=>({...item,generation_id:id})):[];
   const body={format:'leafseamer.schedule-generation/1',generation_id:id,scope,schedule_version_ref:version.ref,
    activation_ref:activation.ref,calendar_profile_ref:version.body.calendar_profile_ref,prior_generation_id:fresh.latest?.generation_id??null,
    rule_digest:digest(recurrence.rules),from_date,through_date,state:historical?'missed_range':'generated',clock:fresh.evidence,
    entries:generation?.entries??[],collisions:generation?.collisions??[],item_refs:items.map(item=>({id:item.occurrence_id,digest:digest(item)}))};
   insert.run(id,scheduleId,version.ref.revision,from_date,through_date,canonical(body),digest(body));
   if(historical)for(const rule of recurrence.rules)for(const slot of rule.slots)
    miss.run(id,scheduleId,rule.item_id,rule.series_id,slot.slot_id,from_date,through_date);
   for(const [index,item] of items.entries())insertItem.run(id,scheduleId,version.ref.revision,item.occurrence_id,canonical(item),body.item_refs[index].digest);
   clock.advance(activation,{ref:version.ref,body:{items}},sample,{coverageReady:through_date>=fresh.required});
  });
 }
 function reviewCut(scheduleId){
  const activation=readActivation(scheduleId);
  if(!activation)return null;
  const version=readVersion(scheduleId,activation.body.schedule_version_ref.revision);
  if(!enabled(version))return null;
  const latest=head.get(scheduleId,version.ref.revision);
  return {activation_ref:activation.ref,version_ref:version.ref,generation_id:latest?.generation_id??null,
   covered_through:latest?.through_date??version.body.recurrence.coverage.through_date};
 }
 return {enabled,state,extend,pendingItems,reviewCut,reviewEntries(cut){
  return pendingItems(cut.version_ref).map(item=>{
   const {recurrence_key:key,item_id,occurrence_id,generation_id,step_windows,...entry}=item;
   return {...entry,key,state:'scheduled'};
  });
 },generation(scheduleId,revision,id){
  const body=original(byId.get(scheduleId,revision,id));if(!body)return null;
  return {body,items:body.item_refs.map(ref=>{
   const row=find.get(scheduleId,revision,ref.id);need(row?.body_digest===ref.digest,'schedule_generation_integrity');return original(row);
  })};
 },lookup(version,id){return original(find.get(version.ref.id,version.ref.revision,id));}};
}
