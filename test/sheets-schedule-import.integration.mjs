import assert from 'node:assert/strict';
import {execFile,spawn} from 'node:child_process';
import {createHash,randomUUID} from 'node:crypto';
import {once} from 'node:events';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import {createInterface} from 'node:readline';
import test from 'node:test';
import {fileURLToPath,pathToFileURL} from 'node:url';
import {promisify} from 'node:util';
import {reviewImportedRows} from './display-import-review.mjs';

test('安装命令将 Sheets 单次响应持久化并经人员审阅发布展示排期',async t=>{
 const dir=fs.mkdtempSync(path.join(os.tmpdir(),'seamer-sheets-'));
 t.after(()=>fs.rmSync(dir,{recursive:true,force:true,maxRetries:3}));
 const profile=path.join(dir,'source.json'),tokenFile=path.join(dir,'token'),transport=path.join(dir,'transport.mjs');
 const cli=fileURLToPath(new URL('../dist/cli.mjs',import.meta.url)),db=path.join(dir,'db');
 let token=randomUUID(),requests=0,status=200,payload,holdRequest=null;
 const server=http.createServer((req,res)=>{
  requests++;
  const url=new URL(req.url,'http://localhost');
  assert.equal(req.method,'GET');assert.equal(req.headers.authorization,'Bearer '+token);
  assert.equal(url.pathname,'/v4/spreadsheets/schedule_example/values:batchGet');
  assert.deepEqual(Object.fromEntries(url.searchParams),{ranges:"'節目''表'!A1:C100",majorDimension:'ROWS',
   valueRenderOption:'UNFORMATTED_VALUE',dateTimeRenderOption:'SERIAL_NUMBER'});
  if(holdRequest){holdRequest(res);return;}
  res.writeHead(status,status===302?{location:'/unexpected'}:{'Content-Type':'application/json'});res.end(payload);
 });
 server.listen(0,'127.0.0.1');await once(server,'listening');t.after(()=>new Promise(resolve=>server.close(resolve)));
 // 将固定的 Google 端点映射到本次隔离 HTTP 夹具，生产配置没有端点覆盖入口。
 fs.writeFileSync(transport,`const send=globalThis.fetch;globalThis.fetch=(url,options)=>{
  if(url.origin!=='https://sheets.googleapis.com')throw new Error('unexpected_origin');
  return send(new URL(url.pathname+url.search,'http://127.0.0.1:${server.address().port}'),options);
 };`);
 async function run(args,exit=0,directory=db){
  const result=await promisify(execFile)(process.execPath,['--import',pathToFileURL(transport).href,cli,...args,'--data-dir',directory],
   {timeout:20000,maxBuffer:24*1024*1024}).then(value=>({...value,code:0}),error=>error);
  assert.equal(result.code,exit,result.stderr);assert.ok(!(result.stdout+result.stderr).includes(token));
  return JSON.parse(result.stdout||result.stderr);
 }
 const identity=await run(['init-storage','--to-revision','current']);
 const source={format:'leafseamer.sheets-display-source/1',source_id:randomUUID(),revision:1,seamer_id:identity.service_id,
  database_instance_id:identity.database_instance_id,spreadsheet_id:'schedule_example',sheet_name:"節目'表",last_row:100,
  timezone:'Asia/Tokyo',token_file:tokenFile};
 fs.writeFileSync(profile,JSON.stringify(source));fs.writeFileSync(tokenFile,token,{mode:0o600});
 const load=(id=randomUUID(),exit=0,command='import-sheets-schedule')=>run([command,'--import-id',id,'--source-profile',profile],exit);
 const header=['title','source_record_key','display_time'];
 const setRows=rows=>{payload=JSON.stringify({spreadsheetId:source.spreadsheet_id,valueRanges:[{
  range:"'節目''表'!A1:C100",majorDimension:'ROWS',values:[header,...rows]}]});};
 const legacy=db+'-legacy',older=await run(['init-storage','--to-revision','51'],0,legacy);
 const legacyProfile=path.join(dir,'legacy.json');
 fs.writeFileSync(legacyProfile,JSON.stringify({...source,seamer_id:older.service_id,database_instance_id:older.database_instance_id}));
 assert.equal((await run(['import-sheets-schedule','--import-id',randomUUID(),'--source-profile',legacyProfile],1,legacy)).error,'schedule_import_migration_required');
 setRows([['首场','a','09:30'],['第二场','b']]);
 const first=await load();assert.equal(first.capture.coherence,'single_response');
 assert.equal(Buffer.from(first.capture.response_base64,'base64').toString(),payload);
 assert.equal(first.capture.response_sha256,createHash('sha256').update(payload).digest('hex'));
 assert.deepEqual(first.capture.rows.map(row=>row.display_time),['09:30',null]);
 assert.deepEqual(await run(['get-schedule-import','--import-id',first.import_id]),first);
 setRows([['新版','a','14:00'],['新场','c']]);
 token=randomUUID();fs.writeFileSync(tokenFile,token);
 const changed=await load();assert.deepEqual(await load(first.import_id),first);assert.equal(requests,2);
 setRows([]);const empty=await load();assert.equal(empty.capture.row_count,0);
 setRows([['第一场','a'],['重复','a']]);const bad=await load(randomUUID(),1);
 assert.equal(bad.reason,'schedule_capture_duplicate_key_3');assert.equal(bad.snapshot_ref,null);
 setRows([['日期序列','a',45000]]);assert.equal((await load(randomUUID(),1)).reason,'schedule_capture_row_2');
 setRows([]);payload=payload.replace('C100','C99');assert.equal((await load(randomUUID(),1)).reason,'schedule_capture_incomplete');
 const count=requests;status=302;assert.equal((await load(randomUUID(),1)).reason,'schedule_capture_unavailable');
 assert.equal(requests,count+1);status=200;
 payload=' '.repeat(8*1024*1024+1);assert.equal((await load(randomUUID(),1)).reason,'schedule_capture_size');
 assert.deepEqual(await run(['get-schedule-import','--import-id',bad.import_id]),bad);
 fs.writeFileSync(profile,JSON.stringify({format:'leafseamer.postgres-display-source/1',source_id:source.source_id,
  seamer_id:identity.service_id,database_instance_id:identity.database_instance_id,revision:2,
  psql:path.join(dir,'psql'),service_file:path.join(dir,'pg.conf'),service:'schedule'}));
 assert.equal((await load(randomUUID(),1,'import-postgres-schedule')).error,'schedule_import_source_conflict');
 fs.writeFileSync(profile,JSON.stringify({...source,source_id:randomUUID()}));setRows([['其他来源','a']]);
 const pollFile=path.join(dir,'poll.json');
 fs.writeFileSync(pollFile,JSON.stringify({format:'leafseamer.schedule-polling/1',seamer_id:identity.service_id,
  database_instance_id:identity.database_instance_id,interval_seconds:60,sources:[{provider:'sheets',profile_file:profile}]}));
 const launch=()=>spawn(process.execPath,['--import',pathToFileURL(transport).href,cli,'start','--data-dir',db,'--schedule-poll-profile',pollFile],
  {stdio:['ignore','pipe','pipe'],windowsHide:true,timeout:85000});
 const child=launch();
 let diagnostic='';
 child.stderr.on('data',part=>{diagnostic+=part;});
 const done=once(child,'close'),lines=createInterface({input:child.stdout})[Symbol.asyncIterator]();
 async function nextEvent(){
  const line=await lines.next();assert.ok(!line.done,diagnostic||'service exited');return JSON.parse(line.value);
 }
 let ok,failed;
 try{
  const listening=await nextEvent();assert.equal(listening.event,'listening');
  ok=await nextEvent();assert.equal(ok.event,'schedule_source_poll');assert.equal(ok.state,'validated');
  assert.equal((await fetch('http://127.0.0.1:'+listening.port+'/health/live')).status,200);
  assert.equal((await run(['identity-status'],1)).error,'database_in_use');
  status=503;
  failed=await nextEvent();assert.equal(failed.state,'failed');assert.equal(failed.reason,'schedule_capture_unavailable');
  assert.equal(failed.source_id,ok.source_id);assert.notEqual(failed.import_id,ok.import_id);
  assert.equal(failed.snapshot_ref,null);
 }finally{child.kill();await done;}
 const foreign=await run(['get-schedule-import','--import-id',ok.import_id]);
 assert.deepEqual(foreign.snapshot_ref,ok.snapshot_ref);
 const interrupted=new Promise(resolve=>{holdRequest=resolve;});
 const restarted=launch(),exited=once(restarted,'close');
 try{
  await Promise.race([interrupted,exited.then(()=>{throw new Error('采集开始前进程已退出');})]);
 }finally{restarted.kill('SIGKILL');await exited;}
 // 此处直接打开服务存储，验证普通服务启动恢复中断请求。
 const cancelled=await reviewImportedRows(db,identity,{first,empty,changed,foreign,interrupted:true,
  async exerciseCancellation(check){
   const send=globalThis.fetch;
   const connected=Promise.withResolvers(),disconnected=Promise.withResolvers();
   holdRequest=res=>{res.once('close',()=>disconnected.resolve());connected.resolve();};
   globalThis.fetch=(url,options)=>{
    assert.equal(url.origin,'https://sheets.googleapis.com');
    return send(new URL(url.pathname+url.search,'http://127.0.0.1:'+server.address().port),options);
   };
   const signal=AbortSignal.timeout(5000);
   const deadline=new Promise((_,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}));
   try{
    await check(pollFile,()=>Promise.race([connected.promise,deadline]));
    await Promise.race([disconnected.promise,deadline]);
   }finally{globalThis.fetch=send;holdRequest=null;}
  }});
 assert.deepEqual(await run(['get-schedule-import','--import-id',cancelled.import_id]),{...cancelled,capture:null});
});
