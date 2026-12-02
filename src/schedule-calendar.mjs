import {createHash} from 'node:crypto';
import {readFileSync} from 'node:fs';
import {digest} from './runtime/auth-clock-value.mjs';

const artifactSha256='dd9798c4ea83331a75a0a407c80e5fe856a160a16021d5c454d4db7080fe8fad';
const profile=Object.freeze({format:'leafseamer.one-shot-calendar/1',calendar:'iso8601',time_scale:'posix-utc',precision:'milliseconds',
 tzdb_release:'2026f',tzdb_artifact_sha256:artifactSha256,first_local_year:1970,last_local_year:2099,
 gap:'reject',overlap:'explicit_offset',resolver:'utc-offset-intervals/1'});
export const namedCalendarRef=Object.freeze({id:'calendar.iana-2026f',revision:'1',digest:digest(profile)});
const fail=code=>{throw Object.assign(new Error(code),{code});};
let database;

export function localMilliseconds(value){
 if(typeof value!=='string'||!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}$(?![\s\S])/.test(value))fail('schedule_local_time');
 const ms=Date.parse(value+'Z');
 if(!Number.isSafeInteger(ms)||new Date(ms).toISOString()!==value+'Z')fail('schedule_local_time');
 return ms;
}

function offsetText(seconds){
 const n=Math.abs(seconds),two=value=>String(value).padStart(2,'0');
 return (seconds<0?'-':'+')+two(Math.floor(n/3600))+':'+two(Math.floor(n/60)%60)+(n%60?':'+two(n%60):'');
}

// 首项是区间初始偏移，其后是严格递增的 UTC 秒与转换后偏移对。
function offsetAt(intervals,ms){
 let low=0,high=(intervals.length-1)/2;
 while(low<high){
  const mid=Math.ceil((low+high)/2);
  if(intervals[2*mid-1]*1000<=ms)low=mid;
  else high=mid-1;
 }
 return intervals[2*low];
}

export function openNamedCalendar(){
 if(database)return database;
 const bytes=readFileSync(new URL('./schedule-zones-2026f.json',import.meta.url));
 if(createHash('sha256').update(bytes).digest('hex')!==artifactSha256)fail('schedule_calendar_artifact');
 const {zones,aliases}=JSON.parse(bytes);
 const offsets=new Map(Object.entries(zones).map(([zone,intervals])=>[zone,new Set(intervals.filter((_,i)=>i%2===0))]));
 database=Object.freeze({resolve(local_start,time_zone){
  const wall=localMilliseconds(local_start),year=Number(local_start.slice(0,4));
  if(year<profile.first_local_year||year>profile.last_local_year)fail('schedule_calendar_range');
  if(typeof time_zone!=='string'||time_zone.length>128)fail('schedule_time_zone');
  const canonical_zone=Object.hasOwn(aliases,time_zone)?aliases[time_zone]:time_zone;
  if(!Object.hasOwn(zones,canonical_zone))fail('schedule_time_zone');
  const basis={calendar_profile_ref:namedCalendarRef,local_start,time_zone,canonical_zone},candidates=[];
  for(const seconds of offsets.get(canonical_zone)){
   const utc=wall-seconds*1000;
   if(offsetAt(zones[canonical_zone],utc)!==seconds)continue;
   const candidate={offset:offsetText(seconds),nominal_utc:new Date(utc).toISOString()};
   candidates.push({...candidate,resolution_digest:digest({...basis,...candidate})});
  }
  candidates.sort((a,b)=>a.nominal_utc<b.nominal_utc?-1:1);
  return {...basis,profile,state:candidates.length===0?'gap':candidates.length===1?'unique':'overlap',candidates};
 }});
 return database;
}
