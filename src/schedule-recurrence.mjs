import {digest} from './runtime/auth-clock-value.mjs';
import {localMilliseconds,namedCalendarRef} from './schedule-calendar.mjs';

const dayMs=86400000;
const requireValue=(ok,code='schedule_recurrence')=>{if(!ok)throw Object.assign(new Error(code),{code});};
const shape=(value,keys)=>value&&typeof value==='object'&&!Array.isArray(value)&&Object.keys(value).sort().join(',')===keys;
const integer=(v,min,max)=>Number.isSafeInteger(v)&&v>=min&&v<=max;
const identifier=v=>typeof v==='string'&&/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$(?![\s\S])/.test(v);
const unique=(values)=>new Set(values).size===values.length;
const isoDay=d=>d.getUTCDay()||7;
function dateMs(text){
 requireValue(typeof text==='string'&&text.length===10&&text>='1970-01-01'&&text<='2099-12-31');
 return localMilliseconds(text+'T00:00:00.000');
}

export function validStepWindow(step){
 return shape(step,'latest_start_offset_ms,role,start_offset_ms,step_id')&&['prepare','on_air','follow_up'].includes(step.role)&&
  integer(step.start_offset_ms,-86400000,86400000)&&integer(step.latest_start_offset_ms,-86400000,86400000)&&
  step.start_offset_ms<step.latest_start_offset_ms&&(step.role==='prepare'?step.start_offset_ms<0:step.start_offset_ms>=0);
}

function matchesPattern(pattern,interval,anchor){
 const start=new Date(anchor);
 switch(pattern?.frequency){
  case 'daily':
   requireValue(shape(pattern,'frequency'));
   return d=>(d.getTime()-anchor)/dayMs%interval===0;
  case 'weekly':{
   const days=pattern.weekdays;
   requireValue(shape(pattern,'frequency,weekdays')&&Array.isArray(days)&&days.length>=1&&days.length<=7&&unique(days)&&days.every(v=>integer(v,1,7)));
   const monday=anchor-(isoDay(start)-1)*dayMs;
   return d=>Math.floor((d.getTime()-monday)/(7*dayMs))%interval===0&&days.includes(isoDay(d));
  }
  case 'monthly':{
   const numbered=shape(pattern,'day,frequency')&&integer(pattern.day,1,31);
   requireValue(numbered||shape(pattern,'frequency,ordinal,weekday')&&(integer(pattern.ordinal,1,5)||pattern.ordinal===-1)&&integer(pattern.weekday,1,7));
   return d=>{
    const months=(d.getUTCFullYear()-start.getUTCFullYear())*12+d.getUTCMonth()-start.getUTCMonth();
    if(months%interval)return false;
    if(numbered)return d.getUTCDate()===pattern.day;
    const ordinal=pattern.ordinal===-1?new Date(d.getTime()+7*dayMs).getUTCMonth()!==d.getUTCMonth():Math.ceil(d.getUTCDate()/7)===pattern.ordinal;
    return isoDay(d)===pattern.weekday&&ordinal;
   };
  }
  case 'yearly':
   requireValue(shape(pattern,'day,frequency,month')&&integer(pattern.month,1,12)&&integer(pattern.day,1,new Date(Date.UTC(2000,pattern.month,0)).getUTCDate()));
   return d=>(d.getUTCFullYear()-start.getUTCFullYear())%interval===0&&d.getUTCMonth()+1===pattern.month&&d.getUTCDate()===pattern.day;
  default:requireValue(false);
 }
}

export function generateRecurrences({scope,schedule_id,definition_id,base,coverage,rules,calendar,rollingAllowed=false,extraPrevious=[]}){
 const rolling=rollingAllowed&&shape(coverage,'from_date,rolling_days,through_date')&&integer(coverage.rolling_days,3,30);
 requireValue((shape(coverage,'from_date,through_date')||rolling)&&Array.isArray(rules)&&rules.length<=32&&(!rolling||rules.length>0));
 const from=dateMs(coverage.from_date),through=dateMs(coverage.through_date);
 requireValue(through>=from&&through-from<366*dayMs,'schedule_recurrence_horizon');
 const entries=[],items=new Set(),seriesIds=new Set();
 for(const rule of rules){
  requireValue(shape(rule,'anchor_date,end_date,exception_dates,interval,item_id,overlap,pattern,series_id,slots,steps,time_zone')&&
   identifier(rule.item_id)&&identifier(rule.series_id)&&!items.has(rule.item_id)&&!seriesIds.has(rule.series_id)&&
   integer(rule.interval,1,65535)&&['earlier','later'].includes(rule.overlap)&&Array.isArray(rule.slots)&&rule.slots.length>=1&&rule.slots.length<=16&&
   Array.isArray(rule.steps)&&rule.steps.length>=1&&rule.steps.length<=256&&Array.isArray(rule.exception_dates)&&rule.exception_dates.length<=366&&unique(rule.exception_dates));
  const anchor=dateMs(rule.anchor_date),end=rule.end_date===null?through:dateMs(rule.end_date);
  requireValue(rule.end_date===null||end>=anchor);
  const matches=matchesPattern(rule.pattern,rule.interval,anchor);
  for(const text of rule.exception_dates)dateMs(text);
  const exceptions=new Set(rule.exception_dates),steps_digest=digest(rule.steps);
  const stepIds=new Set();
  for(const step of rule.steps){
   requireValue(validStepWindow(step)&&identifier(step.step_id)&&!stepIds.has(step.step_id));
   stepIds.add(step.step_id);
  }
  for(const slot of rule.slots){
   requireValue(shape(slot,'local_time,slot_id')&&identifier(slot.slot_id)&&typeof slot.local_time==='string');
   calendar.resolve(rule.anchor_date+'T'+slot.local_time,rule.time_zone);
  }
  requireValue(unique(rule.slots.map(slot=>slot.slot_id)));
  items.add(rule.item_id);seriesIds.add(rule.series_id);
  for(let tick=Math.max(from,anchor);tick<=Math.min(through,end);tick+=dayMs){
   const d=new Date(tick);if(!matches(d))continue;
   const original_local_date=d.toISOString().slice(0,10);
   for(const {slot_id,local_time} of rule.slots){
    requireValue(entries.length<256,'schedule_capacity');
    const key={authority_id:scope.authority_service_id,schedule_id,item_id:rule.item_id,series_id:rule.series_id,slot_id,original_local_date};
    const local_start=original_local_date+'T'+local_time;
    const entry={key,logical_key_digest:digest(key),local_start,time_zone:rule.time_zone,steps_digest};
    const resolved=calendar.resolve(local_start,rule.time_zone);
    if(exceptions.has(original_local_date))entries.push({...entry,state:'exception'});
    else if(resolved.state==='gap')entries.push({...entry,state:'gap'});
    else{
     const chosen=rule.overlap==='earlier'?resolved.candidates[0]:resolved.candidates.at(-1);
     entries.push({...entry,state:'scheduled',canonical_zone:resolved.canonical_zone,...chosen});
    }
   }
  }
 }
 const previous=new Map([...(base?.body.recurrence?.entries??[]),...extraPrevious].map(e=>[e.logical_key_digest,e]));
 const changes={added:[],removed:[],changed:[],retained:[]},previous_entries=[],times=new Map();
 for(const entry of entries){
  const key=entry.logical_key_digest,old=previous.get(key);
  if(!old)changes.added.push(key);
  else if(digest(entry)!==digest(old)){changes.changed.push(key);previous_entries.push(old);}
  else changes.retained.push(key);
  previous.delete(key);
  if(entry.state==='scheduled'){
   if(!times.has(entry.nominal_utc))times.set(entry.nominal_utc,[]);
   times.get(entry.nominal_utc).push(key);
  }
 }
 changes.removed=[...previous.keys()];previous_entries.push(...previous.values());
 const collisions=[...times].filter(([,keys])=>keys.length>1).map(([nominal_utc,logical_keys])=>({nominal_utc,logical_keys}));
 const body={format:'leafseamer.schedule-recurrence/1',scope,schedule_id,definition_id,base_version_ref:base?.ref??null,
  calendar_profile_ref:namedCalendarRef,coverage,rules,entries,changes,previous_entries,collisions};
 return {body,preview_digest:digest(body)};
}
