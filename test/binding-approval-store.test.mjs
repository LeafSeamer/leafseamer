import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {fileURLToPath,pathToFileURL} from 'node:url';
const packageRoot=process.env.LEAFSEAMER_PACKAGE_UNDER_TEST??fileURLToPath(new URL('../',import.meta.url));assert.ok(path.isAbsolute(packageRoot));
const load=name=>import(pathToFileURL(path.join(packageRoot,'dist',name)));
import Database from 'better-sqlite3';
const {initializeStorage,migrateStorage,openStorage}=await load('storage.mjs');
const {bindingApprovalStore}=await load('binding-approval-store.mjs');
import {source,digest} from './automation-program-fixture.mjs';
const id=()=>crypto.randomUUID(),tables=['binding_approval_revision','binding_approval_head','binding_approval_operation','binding_approval_outbox'];
function fixture(t,revision='3'){
 const dir=fs.mkdtempSync(path.join(os.tmpdir(),'leafseamer-binding-approval-'));initializeStorage(dir);const service=migrateStorage(dir,revision),scope={authority_service_id:service.service_id,database_instance_id:service.database_instance_id};
 const actor={issuer_id:id(),issuer_epoch:id(),principal_id:id(),principal_kind:'human'},authority={authorizeInTransaction({operation_id,definition_id,context_id}){return {scope,actor,context_id,request_epoch:service.request_epoch,operation_id,definition_id,authorization_digest:digest('synthetic-authority')};}};
 const store=openStorage(dir,{draftAuthority:authority});const draft=store.drafts.create(null,{context:{context_id:'context',idempotency_key:'create'},content:{program:source().program,selections:[],policy_ref:{kind:'policy',scope,object_id:'policy',revision:'1',digest:digest({})}},metadata:{name:'绑定批准事务',description:'',layout:{}}});store.close();
 let db,api;const state={onAuthority:null,onSource:null,onPrepare:null,prepared:0,released:0,paired:true,event:null,eventReleased:0},bundle={registration_ref:{id:'synthetic-registration'},bindings:[]},prepared={pairing_ref:{id:id(),revision:'4',digest:digest('pairing')},request:{scope:{synthetic:true}},reply:{bundle},bundle_digest:digest(bundle)};
 const proof=definition_id=>{state.onAuthority?.();return {scope,actor,definition_id,authorization_digest:digest('synthetic-current-authority')};};
 function open(){db=new Database(path.join(dir,'seamer.sqlite'));db.pragma('foreign_keys=ON');db.pragma('recursive_triggers=ON');api=bindingApprovalStore({db,service,isOpen:()=>db.open,
  authority:{bindingApprovalInTransaction(_handle,definition_id){return proof(definition_id);},bindingApprovalLookupInTransaction(_handle,definition_id){return proof(definition_id);}},
  receiver:{async prepare(request){assert.equal(db.inTransaction,false);state.prepared++;await state.onPrepare?.(request);return {};},release(){state.released++;},currentInTransaction(){state.onSource?.();return structuredClone(prepared);}},
  eventReceiver:{async prepare(){assert.equal(db.inTransaction,false);if(!state.event)throw Error('event_offline');return {};},
   release(){state.eventReleased++;},currentInTransaction(){assert.ok(db.inTransaction);return structuredClone(state.event);}},
  pairings:{requireActivatedInTransaction(){assert.equal(state.paired,true,'pairing_revoked');}}});}
 open();t.after(()=>{if(db.open)db.close();assert.equal(path.dirname(path.resolve(dir)),path.resolve(os.tmpdir()));fs.rmSync(dir,{recursive:true,force:true,maxRetries:5,retryDelay:50});});
 const request={request_id:id(),approval_id:id(),definition_id:draft.definition_id,expected_bundle_digest:prepared.bundle_digest};
 return {get db(){return db;},get api(){return api;},reopen(){db.close();open();},state,prepared,actor,request,query:{binding_id:id(),scope:{synthetic:true},device_id:id(),expected_registration_ref:null},counts:()=>tables.map(name=>db.prepare('SELECT count(*) FROM '+name).pluck().get())};
}
test('隔离 Cut 发布只接受本次登记中的静态场景引用，覆盖规则及状态机',t=>{
 const f=fixture(t,'11'),collection=id(),model=source(),action=model.action_bindings[0],bundle=f.prepared.reply.bundle;
 const scene_refs=['A','B'].map(name=>({collection_ref:collection,collection_generation:'1',catalog_revision:'1',
  binding_revision:'2',scene_id:'scene_'+digest(name).slice(7)}));
 Object.assign(action,{capability_id:'obs.program_scene.set',parameter_slots:[]});
 bundle.registration={registration_id:'source-'+collection,capability_id:action.capability_id,device_id:action.device_id,
  qualification:{qualification:'fixed_obs_cut_catalog/1'},parameter_scope:'all_allowed_parameters',scene_refs};
 const selection={binding_id:action.binding_id,kind:'action',content_ref:{id:action.binding_id,revision:'1',digest:digest(action)}};
 Object.assign(bundle,{bindings:[{...selection,value:action}],schemas:[{binding_id:action.binding_id,schema_ref:action.parameter_schema_ref}],
  alias_table:{entries:[]}});
 f.request.expected_bundle_digest=f.prepared.bundle_digest=digest(bundle);
 f.api.approve(null,null,f.request);
 const draft={definition_id:f.request.definition_id,selection_digest:digest([selection]),
  content:{selections:[selection],program:model.program,policy_ref:model.policy_ref}};
 const prepare=()=>f.api.preparePublication(draft,{assertCurrentInTransaction:()=>true});
 const steps=model.program.groups[0].steps;
 steps.forEach((step,i)=>{step.parameters={scene_ref:scene_refs[i]};});
 assert.equal(prepare().snapshot.bindings.length,1);
 const denied={code:'binding_approval_publication_scene'};
 steps[1].parameters.scene_ref={...scene_refs[1],collection_ref:id()};
 assert.throws(prepare,denied);
 draft.content.program={kind:'state_machine',transitions:[{exit:[],transition:[],enter:steps}]};
 assert.throws(prepare,denied);
 steps[1].parameters.scene_ref=scene_refs[1];
 assert.equal(prepare().snapshot.bindings.length,1);
 steps[0].parameter_bindings.push({target_pointer:'/scene_ref/scene_id',value:{kind:'literal',value:scene_refs[1].scene_id}});
 assert.throws(prepare,denied);
});
test('绑定批准、精确重放、撤销和通知持久原子保存，重开库不复活',t=>{
 const f=fixture(t),approved=f.api.approve(null,null,f.request),ref={id:approved.approval_id,revision:'1',digest:digest(approved)};
 assert.deepEqual(f.counts(),[1,1,1,1]);assert.deepEqual(f.api.approve(null,null,f.request),approved);assert.deepEqual(f.api.check(null,ref,f.request.definition_id,null),approved);
 assert.throws(()=>f.api.approve(null,null,{...f.request,expected_bundle_digest:digest('other')}),{code:'binding_approval_conflict'});
 f.reopen();assert.deepEqual(f.api.get(null,approved.approval_id),approved);f.state.paired=false;assert.throws(()=>f.api.check(null,ref,f.request.definition_id,null),/pairing_revoked/);f.state.paired=true;
 const request={request_id:id(),approval_id:approved.approval_id,expected_revision:'1'},revoked=f.api.revoke(null,request);assert.equal(revoked.state,'revoked');assert.deepEqual(f.api.revoke(null,request),revoked);assert.deepEqual(f.counts(),[2,1,2,2]);
 f.reopen();assert.throws(()=>f.api.check(null,ref,f.request.definition_id,null),{code:'binding_approval_not_current'});assert.deepEqual(f.api.approve(null,null,f.request),approved);
 assert.deepEqual(f.db.prepare('PRAGMA foreign_key_check').raw().all(),[]);assert.throws(()=>f.db.exec('DELETE FROM binding_approval_revision'));
});
for(const table of tables)test('批准写入被忽略时全部回滚：'+table,t=>{
 const f=fixture(t);f.db.exec('CREATE TRIGGER test_ignore BEFORE INSERT ON '+table+" BEGIN SELECT RAISE(IGNORE); END;");
 assert.throws(()=>f.api.approve(null,null,f.request),{code:'binding_approval_storage'});assert.deepEqual(f.counts(),[0,0,0,0]);
});
test('末尾身份或来源变化回滚，服务主体拒绝批准',t=>{
 const f=fixture(t);f.actor.principal_kind='service';assert.throws(()=>f.api.approve(null,null,f.request),{code:'binding_approval_authority'});f.actor.principal_kind='human';
 let reads=0;f.state.onAuthority=()=>{if(++reads===2)f.actor.principal_id=id();};assert.throws(()=>f.api.approve(null,null,f.request),{code:'binding_approval_authority_changed'});assert.deepEqual(f.counts(),[0,0,0,0]);f.state.onAuthority=null;
 reads=0;f.state.onSource=()=>{if(++reads===2)f.prepared.bundle_digest=digest('changed');};assert.throws(()=>f.api.approve(null,null,f.request),{code:'binding_approval_source_changed'});assert.deepEqual(f.counts(),[0,0,0,0]);
});
test('撤销head写入失败保留旧批准且不产生半条通知',t=>{
 const f=fixture(t),approved=f.api.approve(null,null,f.request);f.db.exec("CREATE TRIGGER test_ignore BEFORE UPDATE ON binding_approval_head BEGIN SELECT RAISE(IGNORE); END;");
 assert.throws(()=>f.api.revoke(null,{request_id:id(),approval_id:approved.approval_id,expected_revision:'1'}),{code:'binding_approval_storage'});assert.deepEqual(f.counts(),[1,1,1,1]);assert.deepEqual(f.api.get(null,approved.approval_id),approved);
});
test('人员查看候选后批准重新读取，读取期间无writer锁且不向调用方交付句柄',async t=>{
 const f=fixture(t),candidate=await f.api.candidate(null,f.request.definition_id,f.query);
 assert.deepEqual(candidate,{definition_id:f.request.definition_id,bundle_digest:f.prepared.bundle_digest,bundle:f.prepared.reply.bundle});assert.equal(f.state.released,1);assert.deepEqual(f.counts(),[0,0,0,0]);
 const approved=await f.api.approveCurrent(null,f.query,f.request);assert.deepEqual(approved.bundle,candidate.bundle);assert.equal(f.state.prepared,2);assert.equal(f.state.released,2);assert.deepEqual(f.counts(),[1,1,1,1]);
});
test('候选读取后来源改变拒绝批准，并释放内部句柄',async t=>{
 const f=fixture(t);await f.api.candidate(null,f.request.definition_id,f.query);f.prepared.bundle_digest=digest('new-registration');
 await assert.rejects(f.api.approveCurrent(null,f.query,f.request),{code:'binding_approval_source_changed'});assert.deepEqual(f.counts(),[0,0,0,0]);assert.equal(f.state.released,2);
});
test('远端读取前核权限，读取中权限改变拒绝提交',async t=>{
 const f=fixture(t);f.state.onAuthority=()=>{throw new Error('denied');};
 await assert.rejects(f.api.candidate(null,f.request.definition_id,f.query),/denied/);await assert.rejects(f.api.approveCurrent(null,f.query,f.request),/denied/);assert.equal(f.state.prepared,0);
 f.state.onAuthority=null;f.state.onPrepare=()=>{f.actor.principal_id=id();};
 await assert.rejects(f.api.candidate(null,f.request.definition_id,f.query),{code:'binding_approval_authority_changed'});
 await assert.rejects(f.api.approveCurrent(null,f.query,f.request),{code:'binding_approval_authority_changed'});assert.deepEqual(f.counts(),[0,0,0,0]);assert.equal(f.state.released,2);
});
test('已提交批准在来源离线时精确重放，撤销后查原仍返回原批准版本',async t=>{
 const f=fixture(t),approved=await f.api.approveCurrent(null,f.query,f.request),query={request_id:f.request.request_id,request_digest:digest(f.request),definition_id:f.request.definition_id};
 f.state.onPrepare=()=>{throw new Error('offline');};assert.deepEqual(await f.api.approveCurrent(null,f.query,f.request),approved);assert.equal(f.state.prepared,1);
 f.api.revoke(null,{request_id:id(),approval_id:approved.approval_id,expected_revision:'1'});f.reopen();assert.equal(f.api.get(null,approved.approval_id).state,'revoked');assert.deepEqual(f.api.lookup(null,query),{...query,result:approved});
 assert.throws(()=>f.api.lookup(null,{...query,request_digest:digest('other')}),{code:'binding_approval_conflict'});
 f.actor.principal_id=id();assert.equal(f.api.lookup(null,query).result,null);assert.equal(f.api.lookup(null,{...query,request_id:id()}).result,null);
});
test('异步调用固定原请求，失败读取不写入批准',async t=>{
 const f=fixture(t),original=structuredClone(f.request),query=structuredClone(f.query);
 f.state.onPrepare=received=>{assert.deepEqual(received,query);f.request.approval_id=id();f.query.device_id=id();};
 const approved=await f.api.approveCurrent(null,f.query,f.request);assert.equal(approved.approval_id,original.approval_id);
 const before=f.counts();f.state.onPrepare=()=>{throw new Error('offline');};await assert.rejects(f.api.approveCurrent(null,f.query,{...original,request_id:id(),approval_id:id()}),/offline/);assert.deepEqual(f.counts(),before);
});
test('事件候选要求同一设备会话并清理两个来源句柄，读取不写批准',async t=>{
 const f=fixture(t),request={...f.query,expected_source_ref:null};
 const scope={authority_service_id:id(),database_instance_id:id()};
 f.prepared.reply.bundle.registration={scope,device_id:f.query.device_id,device_session_id:id()};
 const candidate=()=>f.api.eventCandidate(null,f.request.definition_id,request);
 await assert.rejects(candidate(),/event_offline/);
 assert.equal(f.state.released,1);assert.equal(f.state.eventReleased,0);
 f.state.event={pairing_ref:f.prepared.pairing_ref,request:f.prepared.request,source_ref:{scope},reply:{bundle:{fault:null,
  registration:{binding_ref:{target:{kind:'device',device_id:f.query.device_id}},qualification:{device_id:f.query.device_id,device_session_id:id()}}}}};
 await assert.rejects(candidate(),{code:'binding_approval_event_source_changed'});
 assert.equal(f.state.released,2);assert.equal(f.state.eventReleased,1);assert.deepEqual(f.counts(),[0,0,0,0]);
});
