import {randomBytes} from 'node:crypto';
import {canonical,same} from './runtime/auth-clock-value.mjs';
import {contractSelection as selection} from './sdk/index.mjs';

const token=()=>randomBytes(32).toString('base64url');
const fail=code=>{throw Object.assign(new Error(code),{code});};
const cap=1024*1024;
const ttl=60000000000n;
const id=value=>typeof value==='string'&&/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$(?![\s\S])/.test(value);
const ref=(scope,id,revision,digest)=>({scope,id,revision:String(revision),digest});

export function scheduleDirectory({db,scope,writer,authority}){
 const queries=new Map(),cursors=new Map(),deliveries=new WeakMap();
 const cut=db.prepare('SELECT coalesce(max(ordinal),0) FROM schedule_catalog_entry').safeIntegers().pluck();
 const scan=db.prepare("SELECT ordinal,object_id FROM schedule_catalog_entry WHERE kind=? AND revision='1' AND ordinal>? AND ordinal<=? ORDER BY ordinal LIMIT 1001").safeIntegers();
 const head=db.prepare('SELECT revision FROM schedule_catalog_entry WHERE kind=? AND object_id=? AND ordinal<=? ORDER BY ordinal DESC LIMIT 1').pluck();
 const definition=db.prepare('SELECT definition_id FROM schedule_identity WHERE schedule_id=?').pluck();
 const draftDigest=db.prepare('SELECT body_digest FROM schedule_display_draft WHERE schedule_id=? AND revision=?').pluck();
 const versionDigest=db.prepare('SELECT body_digest FROM schedule_version WHERE schedule_id=? AND version=?').pluck();
 const activation=db.prepare("SELECT json_extract(body_jcs,'$.activation_id') AS id,body_digest FROM schedule_activation WHERE schedule_id=? AND revision=?");
 const sources=db.prepare(`SELECT d.source_id,d.source_revision,s.public_digest FROM schedule_catalog_draft_source d
  JOIN schedule_import_source s ON s.source_id=d.source_id AND s.revision=d.source_revision
  WHERE d.schedule_id=? AND d.draft_revision=? ORDER BY d.source_id,d.source_revision`);
 const source=db.prepare('SELECT public_json,public_digest FROM schedule_import_source WHERE source_id=? AND revision=?');
 function scheduleItem(key,q,access){
  const definition_id=definition.get(key);
  if(access.visible.kind!=='all'&&!access.visible.definition_ids.includes(definition_id))return null;
  const version=head.get('version',key,q.cut),active=head.get('activation',key,q.cut);
  const state=active?'active':version?'published':'draft_only';
  if(q.filter.state&&q.filter.state!==state)return null;
  const draft=head.get('draft',key,q.cut);
  const source_refs=draft?sources.all(key,draft).map(s=>ref(scope,s.source_id,s.source_revision,s.public_digest)):[];
  if(q.filter.source_id&&!source_refs.some(r=>r.id===q.filter.source_id))return null;
  const a=active&&activation.get(key,active);
  return {schedule_id:key,definition_id,state,display_name:key,source_refs,
   draft_ref:draft?ref(scope,key,draft,draftDigest.get(key,draft)):null,
   published_version_ref:version?ref(scope,key,BigInt(version),versionDigest.get(key,version)):null,
   activation_ref:a?ref(scope,a.id,BigInt(active),a.body_digest):null};
 }
 function sourceItem(key,q){
  const revision=head.get('source',key,q.cut),record=source.get(key,revision),body=JSON.parse(record.public_json);
  const kind=body.format==='leafseamer.sheets-display-source/1'?'sheets':'postgres';
  if(q.filter.kind&&q.filter.kind!==kind)return null;
  return {source_ref:ref(scope,key,revision,record.public_digest),kind,mapping:body.mapping,source_timezone:body.timezone??null,
   last_import_id:head.get('import',key,q.cut)??null};
 }
 function start(kind,input,access,now){
  const allowed=kind==='sources'?['page_size','kind']:['page_size','state','source_id'];
  if(Object.keys(input).some(k=>!allowed.includes(k))||
   ('page_size' in input&&(!Number.isInteger(input.page_size)||input.page_size<1||input.page_size>100))||
   ('state' in input&&!['draft_only','published','active','retired'].includes(input.state))||
   ('source_id' in input&&!id(input.source_id))||('kind' in input&&!['sheets','postgres'].includes(input.kind)))fail('schedule_request');
  const {page_size=50,...filter}=input;
  if(queries.size>=64||[...queries.values()].filter(q=>q.actor===access.actor).length>=8)fail('schedule_capacity');
  return {kind,cut:cut.get(),actor:access.actor,binding:access.binding,id:token(),deadline:now+ttl,size:page_size,filter,issued:new Map()};
 }
 function sweep(now){
  for(const q of queries.values())if(now>=q.deadline){
   queries.delete(q.id);
   for(const key of q.issued.values())cursors.delete(key);
  }
 }
 function page(handle,kind,input){
  if(!input||typeof input!=='object'||Array.isArray(input))fail('schedule_request');
  return writer(()=>{
   const access=authority.directoryAccess(handle,kind),now=process.hrtime.bigint();
   let q,after=0n,index=0;
   if('cursor' in input){
    if(Object.keys(input).length!==1||typeof input.cursor!=='string'||!/^[A-Za-z0-9_-]{43}$(?![\s\S])/.test(input.cursor))fail('schedule_request');
    const position=cursors.get(input.cursor);
    if(!position||position.q.kind!==kind||position.q.binding!==access.binding)fail('directory_query_invalidated');
    ({q,after,index}=position);
    if(now>=q.deadline){sweep(now);fail('directory_query_expired');}
   }
   sweep(now);
   q??=start(kind,input,access,now);
   const keys=scan.all(kind==='sources'?'source':'schedule',after,q.cut);
   const result={selection,...scope,query_id:q.id,catalog_cut:String(q.cut),page_index:String(index),items:[],
    next_cursor:null,end_of_scan:true,coverage:{kind:'retained_authorized',retention_generation:'1',history_incomplete:false}};
   // 预留下一游标和结束标记的实际编码空间，逐个加入完整对象。
   let bytes=Buffer.byteLength(canonical({result:{...result,next_cursor:'x'.repeat(43),end_of_scan:false}}));
   let scanned=0;
   for(const key of keys){
    if(scanned===1000||result.items.length===q.size)break;
    const item=kind==='sources'?sourceItem(key.object_id,q):scheduleItem(key.object_id,q,access);
    if(item){
     const extra=Buffer.byteLength(canonical(item))+(result.items.length?1:0);
     if(bytes+extra>cap){
      if(!result.items.length)fail('schedule_display_size');
      break;
     }
     result.items.push(item);bytes+=extra;
    }
    after=key.ordinal;scanned++;
   }
   if(!same(access,authority.directoryAccess(handle,kind)))fail('directory_query_invalidated');
   if(process.hrtime.bigint()>=q.deadline)fail('directory_query_expired');
   if(scanned<keys.length){
    const position=String(after);
    if(!q.issued.has(position)){
     const key=token();q.issued.set(position,key);cursors.set(key,{q,after,index:index+1});queries.set(q.id,q);
    }
    result.end_of_scan=false;result.next_cursor=q.issued.get(position);
   }
   deliveries.set(result,{access,q});
   return result;
  });
 }
 return {listSchedules:(handle,input)=>page(handle,'schedules',input),listScheduleSources:(handle,input)=>page(handle,'sources',input),
  confirmDirectoryPage(handle,result){
   const delivery=deliveries.get(result);
   writer(()=>{
    if(!delivery||!same(delivery.access,authority.directoryAccess(handle,delivery.q.kind)))fail('directory_query_invalidated');
    if(process.hrtime.bigint()>=delivery.q.deadline)fail('directory_query_expired');
   });
  }};
}
