import test from 'node:test';
import assert from 'node:assert/strict';
import {manageSourceSubscriptions} from '../dist/managed-source-subscription.mjs';

function fixture(t){
 const request={request_id:'request',consumer_id:'slot',scope:{scope_id:'scope'}};
 const view={owner:{consumer_id:'slot'},scope:request.scope,purpose:'canonical_trigger',binding:{subscription_id:'subscription'},state:'building'};
 const stages=[],handle={},receipt={apply_id:'application'};
 let generation=0;
 const open=()=>({attached:{binding:{connection_generation:String(++generation)}},closed:false,close(){this.closed=true;stages.push('close');}});
 let connection,checks=0;
 const state={denied:false};
 const manager=manageSourceSubscriptions({bindingId:'binding',client:{
  async create(bindingId,body){assert.equal(bindingId,'binding');assert.deepEqual(body,{...request,purpose:'canonical_trigger'});return {view};},
  async attach(){return connection=open();},isClosed:entry=>entry.closed
 },receiver:{
  async prepare(){stages.push('prepare');return handle;},release(value){assert.equal(value,handle);stages.push('release');}
 },ingest:{apply(value){assert.equal(value,handle);stages.push('apply');return receipt;},find(){stages.push('find');return receipt;}},
 confirmation:{
  async send(_binding,channel,value,check){assert.equal(channel,connection);assert.equal(value,handle);check();stages.push('send');},
  async resume(_binding,id,{assertCurrent,replace_existing,expectedGeneration}){
   assert.equal(id,receipt.apply_id);
   if(replace_existing)assert.equal(expectedGeneration,String(generation));
   await state.beforeResume?.();
   assertCurrent();stages.push('resume');return connection=open();
  },
  async query(){return {state:'confirmed',transport_ready:true};}
 }});
 t.after(()=>manager.close());
 const authorize=async()=>{
  ++checks;
  return ()=>{if(state.denied||checks===2&&state.denyAdoption)throw Error('management_denied');};
 };
 const replacement={consumer_id:'slot',subscription_id:'subscription',apply_id:'application',expected_connection_generation:'1'};
 return {request,view,stages,state,connect:()=>manager.connect(request,authorize),
  reconnect:(changes={})=>manager.reconnect({...replacement,...changes},authorize),disconnect:()=>connection.close()};
}

test('管理入口等待快照、先持久采用再确认；重投复用连接，断连用同一持久回执恢复',async t=>{
 const f=fixture(t);
 assert.deepEqual(await f.connect(),{state:'building',subscription_id:'subscription',apply_id:null,transport_ready:false});
 f.view.state='snapshot_ready';
 assert.deepEqual(await f.connect(),{state:'pending',subscription_id:'subscription',apply_id:'application',transport_ready:false,connection_generation:'1'});
 assert.deepEqual(f.stages,['prepare','apply','send','release']);
 assert.deepEqual(await f.connect(),{state:'confirmed',subscription_id:'subscription',apply_id:'application',transport_ready:true,connection_generation:'1'});
 f.disconnect();f.view.state='live';
 assert.equal((await f.connect()).state,'pending');
 assert.deepEqual(f.stages,['prepare','apply','send','release','close','find','resume']);
});

test('显式换代核对订阅、回执、当前代际与人员权限，同槽并发和旧请求重投均受限',async t=>{
 const f=fixture(t);
 f.view.state='snapshot_ready';await f.connect();
 for(const mismatch of [{apply_id:'other'},{subscription_id:'other'},{consumer_id:'other'},{expected_connection_generation:'0'}])
  await assert.rejects(f.reconnect(mismatch),{code:'managed_subscription_conflict'});
 const entered=Promise.withResolvers(),release=Promise.withResolvers();
 f.state.beforeResume=()=>{entered.resolve();return release.promise;};
 const replacing=f.reconnect();await entered.promise;
 await assert.rejects(f.reconnect(),{code:'managed_subscription_busy'});
 f.state.denied=true;release.resolve();await assert.rejects(replacing,/management_denied/);
 f.state.denied=false;
 assert.equal((await f.connect()).connection_generation,'1');
 assert.deepEqual(await f.reconnect(),{state:'pending',subscription_id:'subscription',apply_id:'application',transport_ready:false,connection_generation:'2'});
 await assert.rejects(f.reconnect(),{code:'managed_subscription_conflict'});
 assert.equal((await f.connect()).connection_generation,'2');
 assert.deepEqual(f.stages,['prepare','apply','send','release','resume','close']);
});

test('下载完成后管理员失权时释放暂存和连接，避免落库和发送确认',async t=>{
 const f=fixture(t);f.view.state='snapshot_ready';f.state.denyAdoption=true;
 await assert.rejects(f.connect(),/management_denied/);
 assert.deepEqual(f.stages,['prepare','release','close']);
});
