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
import {publicationMaterial} from './automation-publication-fixture.mjs';

export async function reviewImportedRows(directory,identity,{first,changed,empty,foreign,interrupted=false,exerciseCancellation}){
 const issuer={service_id:id(),issuer_id:id(),issuer_epoch:id()},principal=id();
 const permissions=['request.create','definition.edit','definition.publish','schedule.read','schedule.edit','schedule.import','schedule.source.manage','schedule.publish','schedule.activate'];
 seedLocalPermission(directory,identity,issuer,principal,permissions);
 const material=publicationMaterial(first.scope);
 const store=openStorage(directory,{publicationSource:{async resolve(){return structuredClone(material.snapshot);},
  assertCurrentInTransaction(){return digest(material.snapshot);}}});
 const f=clockFixture(store.authenticationClock.scope,null,{sampleWindowPolicy:'authentication-clock-sample/2'});
 const clock=startAuthenticationClock(f.source,store.authenticationClock,f.provider,{schedule:false});
 let app,expectedView,restoredDraft,cancelled,namedVersion,seriesVersion,rollingSample=null,historyId;
 const domain={clock_domain_id:'clock_'+'1'.repeat(64),descriptor_digest:digest('calendar clock')};
 function reference(boot,utc){
  const upper=BigInt(Date.parse(utc))*1000000n,tick=upper-1700000000000000000n;
  const binding={domain:{...domain,...first.scope}},anchor={binding,anchor_tick_ns:String(tick),exchange_start_tick_ns:String(tick),
   utc_at_anchor:{lower_ns:String(upper-10n),upper_ns:String(upper)}};
  return {clock:{tick_ns:String(tick),domain},reference:{service_boot_id:boot,valid_before_tick_ns:String(tick+172800000000000n),
   state:{binding,status:'qualified'},bundle:{anchor,bundle_id:'calendar',bundle_digest:digest(anchor),
   profile:{elapsed_error_ppm:'0',span_quantization_ns:'1'},policy:{max_half_width_ns:'1000',max_anchor_age_ns:'172800000000000',
   max_exchange_age_ns:'172800000000000',max_upstream_age_ns:'172800000000000'},error:{upstream_age_upper_at_m1_ns:'0'}}}};
 }
 try{
  const session=id(),stamp=ns=>new Date(Number(ns/1000000n)).toISOString(),now=clock.current();
  const handle={issuer_service_id:issuer.service_id,token_binding_digest:digest(id()),snapshot:{...issuer,
   snapshot_id:id(),issuer_revision:'1',audience:identity.service_id,principal_id:principal,principal_kind:'human',
   session_id:session,session_revision:'1',credential_id:id(),subject_revision:'1',policy_revision:'1',
   scope_digest:digest(principal),permissions,state:'active'},recent_authentication:{session_id:session,session_revision:'1',
   not_before:stamp(BigInt(now.lower_ns)-1000000000n),expires_at:stamp(BigInt(now.upper_ns)+60000000000n)}};
  const full='v1.'+id()+'.'+'A'.repeat(43),restricted='v1.'+id()+'.'+'B'.repeat(43);
  const limited={...handle,snapshot:{...handle.snapshot,permissions:permissions.filter(p=>!['schedule.import','schedule.source.manage','schedule.publish'].includes(p))}};
  const selectedToken='v1.'+id()+'.'+'C'.repeat(43),selectedPrincipal=id();
  const selectedHandle={...handle,token_binding_digest:digest(id()),snapshot:{...handle.snapshot,principal_id:selectedPrincipal,session_id:id(),permissions:['schedule.read']}};
  const receiver={async prepare({token}){
   if(token===full)return handle;
   if(token===restricted)return limited;
   if(token===selectedToken)return selectedHandle;
   throw Object.assign(new Error('http_token'),{code:'http_token'});
  },currentInTransaction:h=>h};
  const auth=store.bindLocalAuthorization({clock,receiver,issuer});
  const context=auth.createRequestContext(handle,{audience:identity.service_id,selection:contractSelection,
   operations:['createDefinition','publishDefinition'],ttl_ms:60000,max_unique_requests:2});
  f.source.advance(1000000n);
  const definition=store.drafts.create(handle,{context:{context_id:context.context_id,idempotency_key:id()},
   content:material.content,
   metadata:{name:'排期导入',description:'',layout:{}}});
  const certs=peerCertificates(), schedule_id=id(), target={schedule_id,definition_id:definition.definition_id};
  seedLocalPermission(directory,identity,issuer,selectedPrincipal,['schedule.read'],{definition_scope:{kind:'selected',definition_ids:[definition.definition_id]}});
  const publication=await store.publications.publish(handle,definition.definition_id,{context:{context_id:context.context_id,idempotency_key:id()},
   expected_draft_revision:definition.revision,expected_content_digest:definition.content_digest,expected_selection_digest:definition.selection_digest});
  app=await startDraftHttp({cert:certs.leaves[0].cert,key:certs.leaves[0].key,bindingId:id(),service:store.identity,
   bootId:store.serviceBootId,receiver,authorization:auth,drafts:store.drafts,localSchedules:store.schedules,scheduleClock:()=>rollingSample});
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
  const query={source_id:foreign.source_ref.id};
  await post('get-import-source-status',query,403,restricted);
  const status=await post('get-import-source-status',query);
  assert.deepEqual(status.last_validated_snapshot_ref,foreign.snapshot_ref);
  if(interrupted){
   assert.notEqual(status.latest.import_id,foreign.import_id);
   assert.equal(status.latest.reason,'schedule_import_interrupted');
   assert.equal(status.latest.snapshot_ref,null);
  }else assert.equal(status.latest.import_id,foreign.import_id);
  assert.equal(status.latest.state,interrupted?'failed':'validated');
  assert.equal(Object.hasOwn(status.latest,'capture'),false);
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
  await post('list-schedule-sources',{},403,restricted);
  const catalog=await post('list-schedule-sources',{page_size:1});
  assert.equal(catalog.items.length,1);assert.equal(catalog.items[0].source_ref.id,first.source_ref.id);
  assert.deepEqual(Object.keys(catalog.items[0]).sort(),['kind','last_import_id','mapping','source_ref','source_timezone']);
  const moreSources=await post('list-schedule-sources',{cursor:catalog.next_cursor});
  assert.deepEqual(moreSources.items[0].source_ref,foreign.source_ref);
  await post('list-schedules',{cursor:catalog.next_cursor},409);
  const otherContext=auth.createRequestContext(handle,{audience:identity.service_id,selection:contractSelection,
   operations:['createDefinition'],ttl_ms:60000,max_unique_requests:1});f.source.advance(1000000n);
  const other=store.drafts.create(handle,{context:{context_id:otherContext.context_id,idempotency_key:id()},content:material.content,
   metadata:{name:'其他制作组',description:'',layout:{}}});
  const otherTarget={schedule_id:id(),definition_id:other.definition_id};
  async function addRows(to,capture,rev,indices){
   const difference=await post('preview-display-import',{...previewInput(capture.snapshot_ref,rev),...to});
   return post('apply-display-import',{...applyInput(difference,rev,indices),...to});
  }
  const oldOther=await addRows(otherTarget,first,null,[0]);
  const firstPage=await post('list-schedules',{page_size:1,state:'draft_only'});
  assert.deepEqual(firstPage.items.map(row=>row.draft_ref),[v1.ref]);
  const nextPage={cursor:firstPage.next_cursor};
  await post('list-schedules',{...nextPage,page_size:1},422);
  await post('list-schedules',nextPage,409,selectedToken);
  const visible=await post('list-schedules',{},200,selectedToken);
  assert.deepEqual(visible.items.map(row=>row.schedule_id),[schedule_id]);
  const newerOther=await addRows(otherTarget,changed,'1',[0]);
  await addRows({...otherTarget,schedule_id:id()},foreign,null,[0]);
  const secondPage=await post('list-schedules',nextPage);
  assert.deepEqual(secondPage.items.map(row=>row.draft_ref),[oldOther.ref]);
  assert.equal(secondPage.catalog_cut,firstPage.catalog_cut);assert.equal(secondPage.end_of_scan,true);
  assert.deepEqual(await post('list-schedules',nextPage),secondPage);
  const newer=await post('list-schedules',{source_id:first.source_ref.id});
  assert.deepEqual(newer.items.map(row=>row.draft_ref),[v1.ref,newerOther.ref]);
  const publishContext=await newContext('publishSchedule');
  const versionInput=(draftRef,expected_version,items=[])=>({schedule_id,version:{definition_id:target.definition_id,
   definition_version:publication.definition_version,expected_artifact_ref:publication.artifact_ref,items,expected_version,
   display_draft_ref:draftRef,context:{context_id:publishContext,idempotency_key:id()}}});
  const release=versionInput(v1.ref,null);
  await post('publish',release,403,restricted);
  await post('publish',versionInput({...v1.ref,digest:digest('other')},null),409);
  const published=await post('publish',release);
  assert.deepEqual(published.body.items,[]);
  assert.equal(published.body.display_row_count,2);
  const getVersion=version=>post('get-display-version',{schedule_id,version});
  expectedView={scope:first.scope,schedule_id,definition_id:target.definition_id,version_ref:published.ref,display_draft_ref:v1.ref,rows:v1.body.rows};
  assert.deepEqual(await getVersion(null),expectedView);
  assert.equal((await post('get',{schedule_id,version:null})).activation,null);
  await post('activate',{schedule_id,activation:{context:{context_id:await newContext('activateSchedule'),idempotency_key:id()},
   expected_revision:null,schedule_version_ref:published.ref}});
  assert.deepEqual((await post('get',{schedule_id,version:null})).occurrences,[]);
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
  assert.deepEqual(await getVersion(null),expectedView);
  assert.deepEqual(await post('publish',release),published);
  await post('publish',versionInput(v1.ref,'1'),409);
  const timed={item_id:'programme',one_shot_key:'edition',local_start:'2026-11-25T19:00:00.000',offset:'+09:00',
   steps:[{step_id:'first',role:'on_air',start_offset_ms:0,latest_start_offset_ms:1500}]};
  const omitted=versionInput(v4.ref,'1',[timed]);delete omitted.version.display_draft_ref;
  await post('publish',omitted,409);
  await post('publish',versionInput(v4.ref,'1',[{...timed,item_id:v4.body.rows[0].logical_item_id}]),422);
  const resolveTime=(local_start,time_zone,status=200)=>post('resolve-local-time',{definition_id:target.definition_id,local_start,time_zone},status);
  const local_start='2027-11-07T01:30:00.000',time_zone='America/New_York';
  const overlap=await resolveTime(local_start,time_zone);
  assert.equal(overlap.state,'overlap');
  assert.deepEqual(overlap.candidates.map(c=>[c.offset,c.nominal_utc]),[
   ['-04:00','2027-11-07T05:30:00.000Z'],['-05:00','2027-11-07T06:30:00.000Z']]);
  const gap='2027-03-14T02:30:00.000';
  assert.deepEqual((await resolveTime(gap,time_zone)).candidates,[]);
  await resolveTime('2100-01-01T00:00:00.000',time_zone,422);
  await resolveTime(local_start,'__proto__',422);
  const halfHour=await resolveTime('2027-04-04T01:45:00.000','Australia/Lord_Howe');
  assert.deepEqual(halfHour.candidates.map(c=>c.offset),['+11:00','+10:30']);
  assert.equal((await resolveTime('2011-12-30T12:00:00.000','Pacific/Apia')).state,'gap');
  assert.equal((await resolveTime('1970-01-01T12:00:00.000','Africa/Monrovia')).candidates[0].offset,'-00:44:30');
  const alias=await resolveTime(local_start,'US/Eastern');
  assert.equal(alias.canonical_zone,time_zone);
  assert.notEqual(alias.candidates[1].resolution_digest,overlap.candidates[1].resolution_digest);
  const choice=overlap.candidates[1];
  const named={...timed,item_id:'late-edition',time_zone,local_start,offset:choice.offset,resolution_digest:choice.resolution_digest};
  for(const changed of [{local_start:gap},{offset:'-04:00'},{resolution_digest:digest('stale')},{time_zone:'US/Eastern'}])
   await post('publish',versionInput(v4.ref,'1',[{...named,...changed}]),422);
  const requestBoth=versionInput(v4.ref,'1',[timed,named]);
  const mixed=await post('publish',requestBoth);
  assert.deepEqual(await post('publish',requestBoth),mixed);
  const result=mixed.body.items[1];
  assert.deepEqual(mixed.body.calendar_profile_ref,overlap.calendar_profile_ref);
  assert.equal(result.nominal_utc,choice.nominal_utc);assert.equal(result.resolution_digest,choice.resolution_digest);
  assert.equal(result.step_windows[0].not_before,choice.nominal_utc);
  assert.equal(result.step_windows[0].not_after,'2027-11-07T06:30:01.500Z');
  namedVersion=mixed;
  assert.equal(mixed.ref.revision,'2');
  assert.deepEqual(mixed.body.items.map(item=>item.item_id),['programme','late-edition']);
  assert.deepEqual((await getVersion(null)).rows,v4.body.rows);
  assert.deepEqual((await post('get',{schedule_id,version:null})).activation.body.schedule_version_ref,published.ref);
  const activeCatalog=await post('list-schedules',{state:'active'},200,selectedToken);
  assert.equal(activeCatalog.items[0].published_version_ref.digest,mixed.ref.digest);
  assert.equal(activeCatalog.items[0].activation_ref.digest,(await post('get',{schedule_id,version:null})).activation.ref.digest);
  assert.deepEqual(await getVersion('1'),expectedView);
  const rollbackPreview=await newContext('previewDisplayRollback',restricted),rollbackApply=await newContext('applyDisplayRollback',restricted);
  const rollbackInput=(applied,rev)=>({...target,applied_draft_ref:applied.ref,expected_revision:rev,
   context:{context_id:rollbackPreview,idempotency_key:id()}});
  const undo=(input,status=200)=>post('preview-display-rollback',input,status,restricted);
  const submitInput=(review,revision,selected,confirm_removals=false)=>({...target,diff_ref:review.ref,expected_revision:revision,selected,confirm_removals,
   context:{context_id:rollbackApply,idempotency_key:id()}});
  const submit=(input,status=200)=>post('apply-display-rollback',input,status,restricted);
  const undoRemoval=rollbackInput(v4,'4');
  const inverse=await undo(undoRemoval);
  assert.deepEqual(inverse.body.changes.map(c=>c.kind),['added','added']);
  assert.deepEqual(inverse.body.changes.map(c=>c.after),partial.body.rows.slice(0,2));
  assert.deepEqual(await post('get-display-diff',{...target,diff_ref:inverse.ref}),inverse);
  await post('apply-display-import',applyInput(inverse,'4',[0]),409);
  await undo({...undoRemoval,applied_draft_ref:{...v4.ref,digest:digest('mismatch')},context:{...undoRemoval.context,idempotency_key:id()}},409);
  const commitUndo=submitInput(inverse,'4',[0,1]);
  await submit({...commitUndo,context:{...commitUndo.context,context_id:ac}},403);
  const v5=await submit(commitUndo);
  assert.deepEqual(v5.body.rows,partial.body.rows);
  assert.deepEqual(await undo(undoRemoval),inverse);
  assert.deepEqual(await submit(commitUndo),v5);
  const selectedEarlier=await undo(rollbackInput(v1,'5'));
  assert.deepEqual(selectedEarlier.body.changes.map(c=>c.kind),['conflict','removed']);
  const stale=await undo(rollbackInput(partial,'5'));
  await submit(submitInput(selectedEarlier,'5',[0,1],true),409);
  await submit(submitInput(selectedEarlier,'5',[1]),422);
  const v6=await submit(submitInput(selectedEarlier,'5',[1],true));
  assert.deepEqual(v6.body.rows,[partial.body.rows[0],v2.body.rows[2]]);
  await submit(submitInput(stale,'5',[0]),409);
  const last=await undo(rollbackInput(partial,'6'));
  restoredDraft=await submit(submitInput(last,'6',[0]));
  assert.deepEqual(restoredDraft.body.rows,[v1.body.rows[0],v2.body.rows[2]]);
  assert.deepEqual(await getVersion('1'),expectedView);
  assert.deepEqual((await getVersion(null)).rows,v4.body.rows);
  assert.deepEqual((await post('get',{schedule_id,version:null})).activation.body.schedule_version_ref,published.ref);
  const seriesTarget={schedule_id:id(),definition_id:target.definition_id};
  const rule={item_id:'edition',series_id:'weekly-programme',anchor_date:'2027-03-12',end_date:null,interval:1,
   pattern:{frequency:'daily'},time_zone:'America/New_York',overlap:'later',exception_dates:['2027-03-13'],
   slots:[{slot_id:'night',local_time:'02:30:00.000'}],steps:timed.steps};
  const coverage={from_date:'2027-03-12',through_date:'2027-03-15'};
  const pre=(rules,expected_version,range=coverage)=>post('preview-recurrences',{...seriesTarget,rules,expected_version,coverage:range});
  const firstGen=await pre([rule],null);
  assert.deepEqual(firstGen.body.entries.map(e=>e.state),['scheduled','exception','gap','scheduled']);
  assert.deepEqual(firstGen.body.entries.filter(e=>e.state==='scheduled').map(e=>e.nominal_utc),
   ['2027-03-12T07:30:00.000Z','2027-03-15T06:30:00.000Z']);
  const seriesContext=await newContext('publishSchedule');
  const publishSeries=(preview,expected_version)=>({schedule_id:seriesTarget.schedule_id,version:{
   ...versionInput(null,expected_version).version,context:{context_id:seriesContext,idempotency_key:id()},
   recurrence:{rules:preview.body.rules,coverage:preview.body.coverage,preview_digest:preview.preview_digest}}});
  const requestSeries=(preview,revision)=>{const req=publishSeries(preview,revision);delete req.version.display_draft_ref;return req;};
  const releaseSeries=requestSeries(firstGen,null);
  await post('publish',{...releaseSeries,version:{...releaseSeries.version,recurrence:{...releaseSeries.version.recurrence,preview_digest:digest('other')}}},409);
  const firstSeries=await post('publish',releaseSeries);
  assert.equal(firstSeries.body.format,'leafseamer.schedule-version/3');
  assert.equal(firstSeries.body.items.length,2);
  assert.deepEqual(firstSeries.body.recurrence,firstGen.body);
  const changedRule={...rule,slots:[{slot_id:'night',local_time:'03:30:00.000'}]};
  const secondGen=await pre([changedRule],'1',{...coverage,rolling_days:3});
  assert.deepEqual(secondGen.body.changes.changed,firstGen.body.entries.map(entry=>entry.logical_key_digest));
  assert.deepEqual(secondGen.body.entries.map(e=>e.state),['scheduled','exception','scheduled','scheduled']);
  assert.deepEqual(secondGen.body.previous_entries,firstGen.body.entries);
  const switched=await pre([{...changedRule,series_id:'replacement'}],'1');
  await post('publish',requestSeries(switched,'1'),409);
  seriesVersion=await post('publish',requestSeries(secondGen,'1'));
  assert.equal(seriesVersion.body.items.length,3);
  for(const old of firstSeries.body.items){
   const moved=seriesVersion.body.items.find(item=>item.logical_key_digest===old.logical_key_digest);
   assert.equal(moved.occurrence_id,old.occurrence_id);assert.notEqual(moved.nominal_utc,old.nominal_utc);
  }
  assert.deepEqual(await post('publish',releaseSeries),firstSeries);
  const activateSeries={schedule_id:seriesTarget.schedule_id,activation:{context:{context_id:await newContext('activateSchedule'),idempotency_key:id()},
   expected_revision:null,schedule_version_ref:seriesVersion.ref}};
  await post('activate',activateSeries);
  const activeSeries=await post('get',{schedule_id:seriesTarget.schedule_id,version:null});
  assert.deepEqual(activeSeries.activation.body.schedule_version_ref,seriesVersion.ref);
  assert.deepEqual(activeSeries.occurrences.map(o=>o.occurrence_id),seriesVersion.body.items.map(i=>i.occurrence_id));
  assert.equal(activeSeries.rolling.status,'awaiting_reference');
  const view=()=>post('get',{schedule_id:seriesTarget.schedule_id,version:null});
  const scan=()=>store.schedules.reconcileClock(()=>rollingSample,null,{collectDue:true});
  const checked=await pre([changedRule],'2',{...coverage,through_date:'2027-03-20',rolling_days:3});
  scan();assert.equal((await view()).rolling.latest_generation_id,null);
  rollingSample=reference(store.serviceBootId,'2027-03-15T12:00:00Z');
  assert.deepEqual(scan(),[]);
  assert.equal((await view()).rolling.status,'insufficient_coverage');
  await post('publish',requestSeries(checked,'2'),409);
  scan();scan();
  const extended=await view();
  assert.equal(extended.rolling.covered_through,'2027-03-18');assert.equal(extended.rolling.status,'ready');
  assert.deepEqual(extended.version,seriesVersion);assert.deepEqual(extended.activation,activeSeries.activation);
  const receipt=async generation_id=>post('get-generation',{schedule_id:seriesTarget.schedule_id,version:'2',generation_id});
  const recent=await receipt(extended.rolling.latest_generation_id);
  assert.equal(recent.body.state,'generated');assert.equal(recent.items[0].generation_id,recent.body.generation_id);
  assert.deepEqual(recent.body.calendar_profile_ref,seriesVersion.body.calendar_profile_ref);
  const firstExtension=await receipt((await receipt(recent.body.prior_generation_id)).body.prior_generation_id);
  assert.equal(firstExtension.body.from_date,'2027-03-16');
  assert.deepEqual(firstExtension.body.item_refs,[{id:firstExtension.items[0].occurrence_id,digest:digest(firstExtension.items[0])}]);
  historyId=firstExtension.body.generation_id;
  rollingSample=reference(store.serviceBootId,'2027-03-16T07:30:00.001Z');
  assert.deepEqual(scan().map(x=>x.occurrence_id),[firstExtension.items[0].occurrence_id]);
  if(exerciseCancellation)await exerciseCancellation(async (pollFile,waitForProvider)=>{
   await post('create-context',{operation_id:'cancelScheduleImport',ttl_ms:60000,max_unique_requests:1},403,restricted);
   const context_id=await newContext('cancelScheduleImport');
   const context={context_id,idempotency_key:id()};
   let notify;
   const finished=new Promise(resolve=>{notify=resolve;});
   const polling=store.startSchedulePolling(pollFile,event=>{if(event.source_id===query.source_id)notify(event);});
   try{
    await waitForProvider();
    const status=await post('get-import-source-status',query);
    assert.equal(status.latest.state,'fetching');
    assert.deepEqual(status.last_validated_snapshot_ref,foreign.snapshot_ref);
    const request={import_id:status.latest.import_id,source_ref:status.latest.source_ref,context};
    await post('cancel-import',{...request,import_id:foreign.import_id},409);
    await post('cancel-import',{...request,source_ref:first.source_ref},409);
    await post('cancel-import',request,403,restricted);
    cancelled=await post('cancel-import',request);
    assert.equal(cancelled.state,'cancelled');
    assert.equal(cancelled.snapshot_ref,null);
    assert.equal(cancelled.reason,'schedule_import_cancelled');
    assert.deepEqual(await post('cancel-import',request),cancelled);
    await post('cancel-import',{...request,import_id:foreign.import_id},409);
    const event=await finished;
    assert.equal(event.import_id,request.import_id);assert.equal(event.state,'cancelled');
    assert.deepEqual(await post('get-import-source-status',query),{latest:cancelled,last_validated_snapshot_ref:foreign.snapshot_ref});
   }finally{await polling.close();}
  });
 }finally{await app?.close();clock.stop();store.close();}
 const db=new Database(path.join(directory,'seamer.sqlite'),{readonly:true});
 try{
  for(const [table,count] of Object.entries({schedule_version:4,schedule_activation:2,schedule_occurrence:9,schedule_execution_admission:0}))
   assert.equal(db.prepare('SELECT count(*) FROM '+table).pluck().get(),count,table);
  assert.equal(db.prepare('SELECT count(*) FROM schedule_display_draft').pluck().get(),10);
 }finally{db.close();}
 const reopened=openStorage(directory,{draftAuthority:{authorizeInTransaction({scope,operation_id,definition_id,context_id}){
  assert.equal(operation_id,'getSchedule');assert.equal(definition_id,expectedView.definition_id);
  return {scope,operation_id,definition_id,context_id,request_epoch:identity.request_epoch};
 }}});
 try{
  const serviceBoot=reopened.serviceBootId,ref=reference(serviceBoot,'2027-06-01T12:00:00Z');
  const runScan=()=>reopened.schedules.reconcileClock(()=>ref,null,{collectDue:true});
  const get=()=>reopened.schedules.get(null,seriesVersion.ref.id,null,{readClock:()=>ref});
  assert.deepEqual(get().version,seriesVersion);
  assert.equal(get().rolling.covered_through,'2027-03-19');
  assert.deepEqual(runScan(),[]);
  const afterRestart=get().rolling;
  assert.equal(afterRestart.covered_through,'2027-05-29');
  const receipt=reopened.schedules.getGeneration(null,{schedule_id:seriesVersion.ref.id,version:'2',generation_id:afterRestart.latest_generation_id});
  assert.equal(receipt.body.state,'missed_range');assert.equal(receipt.body.from_date,'2027-03-20');assert.deepEqual(receipt.items,[]);
  for(let i=0;i<6;i++)assert.deepEqual(runScan(),[]);
  assert.equal(get().rolling.covered_through,'2027-06-04');assert.equal(get().rolling.status,'ready');
  const original=reopened.schedules.getGeneration(null,{schedule_id:seriesVersion.ref.id,version:'2',generation_id:historyId});
  assert.equal(original.items[0].nominal_utc,'2027-03-16T07:30:00.000Z');
  const head=get().rolling.latest_generation_id;
  reopened.schedules.reconcileClock(()=>reference(serviceBoot,'2027-03-16T07:30:00Z'));
  assert.equal(get().rolling.latest_generation_id,head);
  assert.deepEqual(reopened.schedules.get(null,expectedView.schedule_id,'2').version,namedVersion);
  assert.deepEqual(reopened.schedules.getDisplayVersion(null,expectedView.schedule_id,'1'),expectedView);
  assert.deepEqual(reopened.schedules.getDisplayDraft(null,{schedule_id:expectedView.schedule_id,definition_id:expectedView.definition_id,version:null}),restoredDraft);
 }
 finally{reopened.close();}
 return cancelled;
}
