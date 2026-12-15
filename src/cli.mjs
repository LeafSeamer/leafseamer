#!/usr/bin/env node
import fs from 'node:fs';
import path from 'node:path';
import {setTimeout as delay} from 'node:timers/promises';
import {canonical} from './runtime/auth-clock-value.mjs';
import {importFirstPairingAuthorization,initializeStorage,inspectStorage,migrateStorage,StorageError} from './storage.mjs';
import {capturePostgresSchedule,ScheduleCaptureError} from './postgres-schedule-capture.mjs';
import {scheduleImport} from './postgres-schedule-import.mjs';
import {startSeamer} from './server.mjs';
import {completeLocalFirstPairing,openInstalledPublicationPolicy,openPendingPublicationPolicy,openPairingClock,readLocalFile,readTrustedPairingProfile} from './trusted-pairing-profile.mjs';
import {readProtectedIngressProfile} from './protected-ingress-profile.mjs';
import {readLinuxClockEvidenceProfile,readLinuxProtectedFile} from './runtime/linux-clock-evidence.mjs';
const emit=value=>process.stdout.write(JSON.stringify(value)+'\n');
function readFirstPairingFile(file,limit){
 try{return readLocalFile(file,limit);}catch{throw new StorageError('first_pairing_input_file');}
}
const supervisorOptions=['--bootstrap-policy','--supervisor-pipe','--supervisor-channel','--time-provider-intent'];
const pairingInbox='/run/leafseamer-first-pairing';
async function readFirstPairingInbox(signal){
 const file=pairingInbox+'/authorization.json';
 for(;;){
  signal.throwIfAborted();
  const stat=fs.lstatSync(file,{throwIfNoEntry:false});
  if(stat){
   if(!stat.isFile()||stat.uid!==0||stat.gid!==process.getegid()||(stat.mode&0o777)!==0o640)throw new StorageError('first_pairing_input_file');
   return readLinuxProtectedFile(file,32768);
  }
  await delay(200,undefined,{signal});
 }
}
async function serve(options,contained,referenceSamplingAuthority,onStartupFailure,protectedIngress,containedLinux){
 const port=options['--port']??'0',file=options['--pairing-profile'];
 if(!/^(0|[1-9][0-9]{0,4})$/.test(port)||file!==undefined&&!path.isAbsolute(file))throw new Error('arguments');
 const profile=file===undefined?null:readTrustedPairingProfile(file,{linux:containedLinux}),stopRequest=new AbortController(),{signal}=stopRequest;
 const inbox=options['--first-pairing-inbox'];
 const policyInbox=options['--publication-policy-inbox'];
 if(policyInbox!==undefined&&(!protectedIngress||!containedLinux||!profile?.publicApi?.localEventBindings||
  profile.publicationPolicy||policyInbox!=='/run/leafseamer-publication-policy'))throw new StorageError('publication_policy_inbox');
 if(inbox!==undefined){
  const stat=inbox===pairingInbox?fs.lstatSync(inbox,{throwIfNoEntry:false}):null;
  if(!protectedIngress||!containedLinux||!profile?.publicApi||profile.authorizationId!==null||
     !stat?.isDirectory()||stat.uid!==0||(stat.mode&0o022)!==0)throw new StorageError('first_pairing_input_file');
 }
 if(contained&&(!profile||!supervisorOptions.every(name=>options[name])))throw new Error('reference_supervisor_options');
 const publish=contained?value=>process.stderr.write(JSON.stringify(value)+'\n'):emit;
 let app,stopping,supervisedReference=null,linuxBootstrap=null,linuxClockEvidenceProfile=null,control='';
 const stopInput=()=>{
  if(!contained)return;
  process.stdin.removeListener('data',onControl);process.stdin.removeListener('end',stop);process.stdin.removeListener('error',stop);
  process.stdin.destroy();
 };
 const stop=()=>{
  stopRequest.abort();
  stopInput();
  if(app)stopping??=app.close().then(()=>publish({event:'stopped'})).catch(()=>{
   process.stderr.write('{"error":"shutdown_failed"}\n');process.exitCode=1;
  });
  return stopping;
 };
 const onControl=chunk=>{
  control+=chunk;
  if(control==='stop\n'||!('stop\n'.startsWith(control)))void stop();
 };
 process.once('SIGINT',stop);process.once('SIGTERM',stop);
 try{
  if(containedLinux){
   const raw=options['--bootstrap-policy'];
   if(process.platform!=='linux'||typeof raw!=='string'||Buffer.byteLength(raw)>8192)throw new Error('bootstrap_policy');
   const {validateBootstrapPolicy}=await import('./core-bootstrap.mjs');
   const {openLinuxCoreBootstrap}=await import('./linux-core-bootstrap.mjs');
   const policy=validateBootstrapPolicy(JSON.parse(raw));
   if(canonical(policy)!==raw)throw new Error('bootstrap_policy');
   if(options['--clock-evidence-profile']!==undefined){
    linuxClockEvidenceProfile=readLinuxClockEvidenceProfile(options['--clock-evidence-profile'],policy,'seamer');
   }
   if(profile&&(!linuxClockEvidenceProfile?.authentication||profile.scope.service_id!==policy.service_id||
    profile.scope.database_instance_id!==policy.database_instance_id))throw new Error('pairing_profile_identity');
   linuxBootstrap=openLinuxCoreBootstrap(policy,'seamer',{compose:protectedIngress!==null});
   const artifactDigest=options['--reference-provider'];
   const approvalDigest=options['--reference-capture'];
   if(approvalDigest!==undefined&&(artifactDigest===undefined||!linuxClockEvidenceProfile?.authentication))
    throw new Error('bootstrap_linux_reference_options');
   if(artifactDigest!==undefined){
    const {openLinuxReferenceProvider}=await import('./linux-reference-provider.mjs').catch(()=>{
     throw new Error('bootstrap_linux_reference_unavailable');
    });
    const core=linuxBootstrap;
    linuxBootstrap=Object.freeze({...core,async accept(input){
     if(Number(input.identity.schema_revision)<34)throw new Error('reference_supervisor_schema');
     const capture=approvalDigest===undefined?null:(await import('./linux-reference-capture.mjs')).readInstalledLinuxReferenceCapture({
      identity:input.identity,providerDigest:artifactDigest,approvalDigest});
     const result=await core.accept(input);
     const referenceProvider=await openLinuxReferenceProvider({core:result.binding,serviceRole:'seamer',artifactDigest,
      timeoutMs:policy.bootstrap_timeout_ms,assertLive:result.assertLive});
     return {...result,referenceProvider,referenceCapture:capture};
    }});
   }
  }
  if(contained){
   const {createSupervisedReference}=await import('./supervised-reference.mjs').catch(error=>{
    if(error.code==='ERR_MODULE_NOT_FOUND')throw new Error('reference_supervisor_unavailable');
    throw error;
   });
   supervisedReference=createSupervisedReference(options,{input:process.stdin,output:process.stdout,onLost:()=>{
    if(signal.aborted)return;
    publish({event:'reference_supervisor_lost'});void stop();
   },onAdmitted:()=>{
    process.stdin.on('data',onControl);process.stdin.once('end',stop);process.stdin.once('error',stop);process.stdin.resume();
   }});
  }
  app=await startSeamer({dataDir:options['--data-dir'],host:options['--host']??'127.0.0.1',port:Number(port),
   schedulePollProfile:options['--schedule-poll-profile']??null,onSchedulePoll:publish,
   supervisedReference,linuxBootstrap,linuxClockEvidenceProfile,referenceSamplingAuthority,onStartupFailure,protectedIngress,...(profile&&{pairing:profile.pairing,publicApi:profile.publicApi,
    armAdmissionApproval:profile.armAdmissionApproval,
    ...(!containedLinux&&{authenticationProvider:input=>openPairingClock(profile,input,publish,signal)}),
    publicationPolicyFactory:policyInbox?input=>openPendingPublicationPolicy(policyInbox,profile.peer.identity.service_id,input):
     profile.publicationPolicy?input=>openInstalledPublicationPolicy(profile.publicationPolicy,input,{linux:containedLinux}):null})});
  linuxBootstrap?.monitor(stop);
  if(signal.aborted){await stop();return;}
  if(profile){
   if(!app.authenticationStatus().qualified)throw new Error('pairing_clock_unqualified');
   app.pairing.transport.bindPeers([profile.peer]);
   if(profile.authorizationId!==null&&typeof app.pairing.stageFirstPairing!=='function')throw new Error('pairing_profile_migration_required');
  }
  publish({event:'listening',...app.identity,service_boot_id:app.serviceBootId,host:app.address.address,port:app.address.port,
   ...(app.publicOrigin&&{public_origin:app.publicOrigin}),...(app.collectorBinding&&{reference_collector:app.collectorBinding}),ready:false});
  let authorizationId=profile?.authorizationId??null;
  if(inbox!==undefined){
   if(!app.adoptFirstPairing)throw new Error('pairing_profile_migration_required');
   const bytes=await readFirstPairingInbox(signal);
   try{const adopted=app.adoptFirstPairing(bytes,Buffer.from(profile.peer.cert));authorizationId=adopted.authorization_id;}
   finally{bytes.fill(0);}
  }
  if(authorizationId!==null)await completeLocalFirstPairing(app.pairing,authorizationId,publish,signal,profile.publicApi?.binding_id??null);
  return app;
 }catch(error){
  if(signal.aborted){await stop();return;}
  await app?.close().catch(()=>{});app=null;throw error;
 }finally{
  if(!app){await supervisedReference?.close();linuxBootstrap?.close();stopInput();}
  if(!app||signal.aborted){process.removeListener('SIGINT',stop);process.removeListener('SIGTERM',stop);}
 }
}
export async function runCli(argv,{referenceSamplingAuthority=null}={}){
let reported=false;
async function report(error){
 if(reported)return;
 reported=true;
 const code=error.code??error.message,safe=error instanceof ScheduleCaptureError||error instanceof StorageError||/^(arguments|protected_ingress_(?:profile|platform|address)|linux_clock_evidence_(?:profile|binding|directory)|clock_kernel_sleep_(?:available|unverified)|pairing_(profile|clock)_[a-z_]+|peer_pairing_[a-z_]+|auth_clock_[a-z_]+|bootstrap_[a-z_]+|reference_sampling_[a-z_]+|(?:reference_)?supervisor_[a-z_]+|time_provider_[a-z_]+)$/.test(code);
 await new Promise(resolve=>process.stderr.write(JSON.stringify({error:safe?code:'startup_failed'})+'\n',resolve));
}
try{
 const [command,...args]=argv,options={};
 const contained=command==='contained-core-auth';
 const composeCore=command==='contained-compose-linux';
 const containedLinux=command==='contained-core-linux'||composeCore;
 const ingress=command==='start-protected-ingress'||composeCore;
 const importOptions=['--authorization-file','--controller-certificate','--seamer-certificate'];
 const capture=command==='capture-postgres-schedule';
 const importing=['import-postgres-schedule','import-sheets-schedule'].includes(command),readingImport=command==='get-schedule-import';
 if(!importing&&!readingImport&&!['capture-postgres-schedule','init-storage','migrate-storage','identity-status','storage-status','import-first-pairing','start','contained-core-auth','contained-core-linux','contained-compose-linux','start-protected-ingress'].includes(command)||args.length%2)throw new Error('arguments');
 const allowed=capture?['--psql','--service-file','--service']:['--data-dir',...(composeCore?['--bootstrap-policy','--ingress-profile','--clock-evidence-profile','--pairing-profile','--first-pairing-inbox','--publication-policy-inbox','--reference-provider','--reference-capture']:containedLinux?['--host','--port','--bootstrap-policy','--clock-evidence-profile','--pairing-profile']:command==='start'||contained?['--host','--port','--pairing-profile',...(contained?supervisorOptions:[])]:ingress?['--ingress-profile']:command==='migrate-storage'?['--to-revision']:command==='import-first-pairing'?importOptions:[])];
 if(command==='init-storage')allowed.push('--to-revision');
 if(command==='start')allowed.push('--schedule-poll-profile');
 if(importing||readingImport)allowed.push('--import-id');
 if(importing)allowed.push('--source-profile');
 for(let i=0;i<args.length;i+=2){if(!allowed.includes(args[i])||Object.hasOwn(options,args[i]))throw new Error('arguments');options[args[i]]=args[i+1];}
 if(capture){
  emit(await capturePostgresSchedule({psql:options['--psql'],serviceFile:options['--service-file'],service:options['--service']}));
  return;
 }
 if(!options['--data-dir']||!path.isAbsolute(options['--data-dir']))throw new Error('arguments');
 if(importing||readingImport){
  if(importing&&!options['--source-profile'])throw new Error('arguments');
  const result=await scheduleImport(options['--data-dir'],options['--import-id'],options['--source-profile'],command==='import-sheets-schedule'?'sheets':'postgres');
  if(importing&&['failed','cancelled'].includes(result.state))process.exitCode=1;
  emit(result);
 }
 else if(command==='init-storage')emit({event:'storage_initialized',...initializeStorage(options['--data-dir'],options['--to-revision']),ready:false});
 else if(command==='migrate-storage')emit({event:'storage_migrated',...migrateStorage(options['--data-dir'],options['--to-revision']),ready:false});
 else if(command==='identity-status')emit({event:'identity_status',...inspectStorage(options['--data-dir']),ready:false});
 else if(command==='storage-status'){
  // Compose 仅需要部署身份，不向管理进程返回请求代际。
  const {authority,service_id,database_instance_id,schema_revision,maintenance_state}=inspectStorage(options['--data-dir']);
  emit({event:'storage_status',authority,service_id,database_instance_id,schema_revision,maintenance_state,ready:false});
 }
 else if(command==='import-first-pairing'){
  if(!importOptions.every(name=>options[name]&&path.isAbsolute(options[name])))throw new Error('arguments');
  const result=importFirstPairingAuthorization(options['--data-dir'],{bytes:readFirstPairingFile(options['--authorization-file'],32768),
   controllerCertificate:readFirstPairingFile(options['--controller-certificate'],65536),seamerCertificate:readFirstPairingFile(options['--seamer-certificate'],65536)});
  emit({event:'first_pairing_imported',...result,ready:false});
 }
 else return await serve(options,contained,referenceSamplingAuthority,contained?report:null,
  ingress?readProtectedIngressProfile(options['--ingress-profile']):null,containedLinux);
}catch(error){
 process.exitCode=1;await report(error);
}
}
if(import.meta.main)await runCli(process.argv.slice(2));
