import assert from 'node:assert/strict';
import {randomUUID as id} from 'node:crypto';
import https from 'node:https';
import path from 'node:path';
import Database from 'better-sqlite3';
import {peerCertificates} from '../../leafseamer-controller/test/fixtures/peer-certificates.mjs';
import {canonical,digest} from '../dist/runtime/auth-clock-value.mjs';
import {startAuthenticationClock} from '../dist/runtime/auth-clock.mjs';
import {contractSelection} from '../dist/sdk/index.mjs';
import {openStorage} from '../dist/storage.mjs';
import {startDraftHttp} from '../dist/draft-http.mjs';
import {fixture as clockFixture} from './auth-clock-fixture.mjs';
import {seedLocalPermission} from './local-authorization-fixture.mjs';
import {source} from './automation-program-fixture.mjs';

export async function reviewImportedRows(directory,identity,{first,changed,empty,foreign}){
 const issuer={service_id:id(),issuer_id:id(),issuer_epoch:id()},principal=id();
 const permissions=['request.create','definition.edit','schedule.read','schedule.edit','schedule.import'];
 seedLocalPermission(directory,identity,issuer,principal,permissions);
 const store=openStorage(directory);
 const f=clockFixture(store.authenticationClock.scope,null,{sampleWindowPolicy:'authentication-clock-sample/2'});
 const clock=startAuthenticationClock(f.source,store.authenticationClock,f.provider,{schedule:false});
 let app;
 try{
  const session=id(),stamp=ns=>new Date(Number(ns/1000000n)).toISOString(),now=clock.current();
  const handle={issuer_service_id:issuer.service_id,token_binding_digest:digest(id()),snapshot:{...issuer,
   snapshot_id:id(),issuer_revision:'1',audience:identity.service_id,principal_id:principal,principal_kind:'human',
   session_id:session,session_revision:'1',credential_id:id(),subject_revision:'1',policy_revision:'1',
   scope_digest:digest(principal),permissions,state:'active'},recent_authentication:{session_id:session,session_revision:'1',
   not_before:stamp(BigInt(now.lower_ns)-1000000000n),expires_at:stamp(BigInt(now.upper_ns)+60000000000n)}};
  const full='v1.'+id()+'.'+'A'.repeat(43),restricted='v1.'+id()+'.'+'B'.repeat(43);
  const limited={...handle,snapshot:{...handle.snapshot,permissions:permissions.filter(p=>p!=='schedule.import')}};
  const receiver={async prepare({token}){
   if(token===full)return handle;
   if(token===restricted)return limited;
   throw Object.assign(new Error('http_token'),{code:'http_token'});
  },currentInTransaction:h=>h};
  const auth=store.bindLocalAuthorization({clock,receiver,issuer});
  const context=auth.createRequestContext(handle,{audience:identity.service_id,selection:contractSelection,
   operations:['createDefinition'],ttl_ms:60000,max_unique_requests:1});
  f.source.advance(1000000n);
  const definition=store.drafts.create(handle,{context:{context_id:context.context_id,idempotency_key:id()},
   content:{program:source().program,selections:[],policy_ref:{kind:'policy',scope:first.scope,object_id:'policy',revision:'1',digest:digest({})}},
   metadata:{name:'排期导入',description:'',layout:{}}});
  const certs=peerCertificates(), schedule_id=id(), target={schedule_id,definition_id:definition.definition_id};
  app=await startDraftHttp({cert:certs.leaves[0].cert,key:certs.leaves[0].key,bindingId:id(),service:store.identity,
   bootId:store.serviceBootId,receiver,authorization:auth,drafts:store.drafts,localSchedules:store.schedules});
  async function post(operation,request,status=200,token=full){
   const bytes=Buffer.from(canonical({operation,request}));
   const reply=await new Promise((resolve,reject)=>{
    const req=https.request(new URL('/auth/local-schedules/v1',app.origin),{method:'POST',ca:certs.ca,agent:false,
     headers:{Authorization:'Bearer '+token,'Content-Type':'application/json','Content-Length':bytes.length}},res=>{
     const parts=[];res.on('data',b=>parts.push(b));res.on('end',()=>resolve({status:res.statusCode,text:Buffer.concat(parts).toString()}));
    });
    req.on('error',reject);req.end(bytes);
   });
   assert.equal(reply.status,status,reply.text);
   return JSON.parse(reply.text).result;
  }
  async function newContext(operation_id,token=full){
   const issued=await post('create-context',{operation_id,ttl_ms:60000,max_unique_requests:16},200,token);
   f.source.advance(1000000n);
   return issued.context_id;
  }
  const pc=await newContext('previewDisplayImport'),ac=await newContext('applyDisplayImport');
  const previewInput=(ref,rev,c=pc)=>({...target,snapshot_ref:ref,expected_revision:rev,context:{context_id:c,idempotency_key:id()}});
  const preview=(capture,rev)=>post('preview-display-import',previewInput(capture.snapshot_ref,rev));
  const applyInput=(diff,rev,selected,confirm_removals=false)=>({...target,diff_ref:diff.ref,expected_revision:rev,selected,
   confirm_removals,context:{context_id:ac,idempotency_key:id()}});
  const limitedContext=await newContext('previewDisplayImport',restricted);
  await post('preview-display-import',previewInput(first.snapshot_ref,null,limitedContext),403,restricted);
  const initial=await preview(first,null),alternate=await preview(foreign,null);
  assert.deepEqual(initial.body.changes.map(c=>c.kind),['added','added']);
  assert.deepEqual(await post('get-display-diff',{...target,diff_ref:initial.ref}),initial);
  await post('apply-display-import',applyInput({...initial,ref:{...initial.ref,digest:digest('other')}},null,[0]),409);
  await post('apply-display-import',applyInput(initial,null,[2]),422);
  const commit=applyInput(initial,null,[0,1]),v1=await post('apply-display-import',commit);
  assert.equal(v1.ref.revision,'1');
  await post('apply-display-import',applyInput(alternate,null,[0]),409);
  const another=await preview(foreign,'1');
  const v2=await post('apply-display-import',applyInput(another,'1',[0]));
  assert.equal(v2.body.rows.length,3);
  const edits=await preview(changed,'2');
  assert.deepEqual(edits.body.changes.map(c=>[c.kind,c.source_record_key]),[['changed','a'],['added','c'],['removed','b']]);
  const partial=await post('apply-display-import',applyInput(edits,'2',[0]));
  assert.equal(partial.body.rows[0].logical_item_id,v1.body.rows[0].logical_item_id);
  assert.equal(partial.body.rows[0].title,'新版');
  assert.equal(partial.body.rows[1].title,v1.body.rows[1].title);
  assert.deepEqual(await post('apply-display-import',commit),v1);
  await post('apply-display-import',{...commit,selected:[0]},409);
  const removal=await preview(empty,'3');
  assert.equal(removal.body.empty_source,true);
  assert.equal(removal.body.changes.length,2);
  await post('apply-display-import',applyInput(removal,'3',[0,1]),422);
  const v4=await post('apply-display-import',applyInput(removal,'3',[0,1],true));
  assert.deepEqual(v4.body.rows,[v2.body.rows[2]]);
  assert.deepEqual(await post('get-display-draft',{...target,version:null}),v4);
  assert.deepEqual(await post('get-display-draft',{...target,version:'1'}),v1);
  const restore=await preview(first,'4');
  assert.deepEqual(restore.body.changes.map(c=>c.logical_item_id),v1.body.rows.map(r=>r.logical_item_id));
 }finally{await app?.close();clock.stop();store.close();}
 const db=new Database(path.join(directory,'seamer.sqlite'),{readonly:true});
 try{
  for(const table of ['schedule_version','schedule_activation','schedule_occurrence','schedule_execution_admission'])
   assert.equal(db.prepare('SELECT count(*) FROM '+table).pluck().get(),0,table);
  assert.equal(db.prepare('SELECT count(*) FROM schedule_display_draft').pluck().get(),4);
 }finally{db.close();}
}
