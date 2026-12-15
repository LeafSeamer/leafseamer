import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import fs from 'node:fs';
import test from 'node:test';
import {canonical,digest} from '../dist/runtime/auth-clock-value.mjs';
import {openPendingPublicationPolicy} from '../dist/trusted-pairing-profile.mjs';

test('Compose 本代只采用一次指定来源的事件发布批准，撤下或替换后锁存保护',{
 skip:process.platform!=='linux'||process.getuid()!==0
},t=>{
 const identity={service_id:randomUUID(),database_instance_id:randomUUID()};
 const scope={authority_service_id:identity.service_id,database_instance_id:identity.database_instance_id};
 const controller=randomUUID(),registration={id:randomUUID(),revision:'1',digest:digest('source')};
 const limits={max_condition_nodes:12,event_age_limits:[{authority_id:controller,registration_ref:registration,
  capture_semantics:'event_occurrence',max_age_ms:1000}]};
 const reference={kind:'policy',scope,object_id:'registered-site',revision:'1',digest:digest(limits)};
 const approval={format:'leafseamer.publication-policy-approval/2',policy_ref:reference,
  not_before_ns:'100',expires_ns:'200',...limits};
 let tick='150';
 const input={identity,clock:{current:()=>({lower_ns:tick,upper_ns:tick})}};
 function prepare(authority=controller){
  const root=fs.mkdtempSync('/tmp/leafseamer-publication-');
  t.after(()=>fs.rmSync(root,{recursive:true,force:true}));
  const open=()=>openPendingPublicationPolicy(root,authority,input);
  const policy=open();
  assert.equal(policy.assertCurrentInTransaction(reference),false);
  assert.equal(policy.eventAgePolicy(),null);
  const file=root+'/installed/approval.json';
  fs.mkdirSync(root+'/installed');
  fs.writeFileSync(file,canonical(approval),{mode:0o444});
  assert.throws(open,{code:'publication_policy_inbox'});
  return {file,policy};
 }
 assert.equal(prepare(randomUUID()).policy.assertCurrentInTransaction(reference),false);
 for(const change of ['replace','withdraw','expired','link']){
  const {file,policy}=prepare();
  assert.equal(policy.assertCurrentInTransaction(reference),true);
  const age=policy.eventAgePolicy();
  assert.equal(age.max_condition_nodes,12);
  const read=()=>age.limitInTransaction(reference,controller,registration);
  assert.equal(read().max_age_ms,1000);
  assert.equal(age.limitInTransaction(reference,controller,{...registration,revision:'2'}),null);
  if(change==='expired')tick='200';
  else if(change==='link')fs.linkSync(file,file+'.alias');
  else{
   fs.renameSync(file,file+'.old');
   if(change==='replace')fs.writeFileSync(file,canonical(approval),{mode:0o444});
  }
  assert.equal(read(),null);
  tick='150';
  if(change==='withdraw')fs.renameSync(file+'.old',file);
  assert.equal(policy.assertCurrentInTransaction(reference),false);
 }
});
