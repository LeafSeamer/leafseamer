import crypto from 'node:crypto';
import https from 'node:https';
import {isIP} from 'node:net';
import {networkInterfaces} from 'node:os';
import {TLSSocket} from 'node:tls';
import {createHttpAdapter} from './sdk/http.mjs';
import {contractSelection as selection} from './sdk/index.mjs';
import {canonical,fields,same,digest} from './runtime/auth-clock-value.mjs';
const supported=new Set(['createRequestContext','createDefinition','getDraft','updateDraft','updateDefinitionMetadata','lookupAutomationRequest','publishDefinition','getDefinitionVersion','getPublishedArtifact','getCompiledProgram','getIndependenceProof','queryBindingCandidate','approveDefinitionBindings','getBindingApproval','revokeBindingApproval','lookupBindingApproval','createRun','getRun','getExecutionStep','getRecoveryReview','resumeRun','lookupReviewedRecovery','reviewRecoverySettlement','settleRecoveryExecution','lookupRecoverySettlement','getActivationSlot']);
const protectedWrites=new Set(['publishDefinition','approveDefinitionBindings','revokeBindingApproval','resumeRun','settleRecoveryExecution']);
function reservationView({operation}){
 const {run_id,operation_id,new_execution_id,committed_run_revision,committed_slot_revision,request_digest,context_id,state}=operation;
 return {run_id,operation_id,prior_execution_id:operation.source_execution_ref.object_id,new_execution_id,committed_run_revision,committed_slot_revision,context_id,request_digest,state};
}
const bindingView=v=>({scope:v.scope,approval_ref:{id:v.approval_id,revision:v.revision,digest:digest(v)},definition_id:v.definition_id,state:v.state,purpose:v.purpose,registration_ref:v.registration_ref,bundle_digest:v.bundle_digest,bundle:v.bundle});
const maximumBody=16777216,maximumReserved=33554432;
const permissionPath='/auth/local-permissions/v1',eventBindingPath='/auth/local-event-bindings/v1',localRequestLimit=32768;
const sourceSubscriptionPath='/auth/local-source-subscriptions/v1';
const runApprovalPath='/auth/local-run-approvals/v1';
const schedulePath='/auth/local-schedules/v1';
const scheduleRequests=new Map([
 ['get-generation',['schedule_id','version','generation_id']],
 ['preview-recurrences',['schedule_id','definition_id','expected_version','coverage','rules']],
 ['resolve-local-time',['definition_id','local_start','time_zone']],
 ['cancel-import',['import_id','source_ref','context']],
 ['list-schedules',[]],['list-schedule-sources',[]],
 ['create-context',['operation_id','ttl_ms','max_unique_requests']],
 ['publish',['schedule_id','version']],
 ['activate',['schedule_id','activation']],
 ['preview-display-import',['schedule_id','definition_id','snapshot_ref','expected_revision','context']],
 ['apply-display-import',['schedule_id','definition_id','diff_ref','expected_revision','selected','confirm_removals','context']],
 ['preview-display-rollback',['schedule_id','definition_id','applied_draft_ref','expected_revision','context']],
 ['apply-display-rollback',['schedule_id','definition_id','diff_ref','expected_revision','selected','confirm_removals','context']],
 ['get-display-diff',['schedule_id','definition_id','diff_ref']],
 ['get-display-draft',['schedule_id','definition_id','version']],
 ['get-display-version',['schedule_id','version']],
 ['get-import-source-status',['source_id']],
 ['get',['schedule_id','version']]
]);
const runApprovalRequests=new Map([
 ['targets',['run_id']],
 ['create-proposal-context',['ttl_ms','max_unique_requests']],
 ['propose',['run_id','proposal']],
 ['create-approval-context',['ttl_ms','max_unique_requests']],
 ['approve',['run_id','approval']],
 ['inspect',['run_id']],
 ['inspect-latest-trigger',['run_id']],
 ['inspect-execution-step',['run_id','execution_id','step_id']],
 ['create-revocation-context',['ttl_ms','max_unique_requests']],
 ['revoke',['approval_id','revocation']],
 ['lookup-revocation',['approval_id','context_id','idempotency_key']],
 ['inspect-operation',['operation_id']],
 ['inspect-recovery-evidence',['run_id','execution_id']],
 ['observe-recovery-protection',['run_id','execution_id']],
 ['preflight-recovery',['run_id','execution_id']],
 ['preview-recovery',['run_id','execution_id','expected_revision']],
 ['get-recovery-preview',['run_id','preview_ref']],
 ['revalidate-recovery-preview',['run_id','preview_ref']],
 ['create-settlement-context',['ttl_ms','max_unique_requests']],
 ['lookup-settlement',['run_id','context_id','idempotency_key']],
 ['review-settlement',['run_id','execution_id','expected_revision','context_id']],
 ['confirm-settlement',['run_id','execution_id','expected_revision','context_id','review_digest','idempotency_key']],
 ['create-resume-context',['ttl_ms','max_unique_requests']],
 ['resume',['run_id','reservation']],
 ['get-recovery-operation',['run_id','operation_id']],
 ['lookup-recovery-operation',['run_id','context_id','idempotency_key']],
 ['prepare-recovery',['run_id','operation_id','context_id']],
 ['inspect-recovery-preparation',['run_id','operation_id']],
 ['bind-recovery-execution',['run_id','operation_id','context_id']],
 ['get-recovery-execution-binding',['run_id','operation_id']],
 ['start-recovery-execution',['run_id','operation_id','start']],
 ['inspect-arm-prerequisites',['run_id','expected_revision']],
 ['create-arm-context',['ttl_ms','max_unique_requests']],
 ['record-arm-preflight',['run_id','expected_revision','context_id']],
 ['arm',['run_id','reservation']],
 ['observe-and-arm',['run_id','reservation']],
 ['complete-arm',['operation_ref']]
]);
const armOperations=new Set(['create-arm-context','record-arm-preflight','arm','observe-and-arm','complete-arm']);
const revocationOperations=new Set(['create-revocation-context','revoke','lookup-revocation']);
const recoveryPreviewOperations=new Set(['preview-recovery','get-recovery-preview','revalidate-recovery-preview']);
const recoveryOperations=new Set(['create-resume-context','resume','get-recovery-operation','lookup-recovery-operation']);
const preparationOperations=new Set(['prepare-recovery','inspect-recovery-preparation']);
const executionBindingOperations=new Set(['bind-recovery-execution','get-recovery-execution-binding']);
const eventBindingRequests=new Map([
 ['candidate',['definition_id','query']],
 ['create-context',['ttl_ms','max_unique_requests']],
 ['approve',['query','approval','context_id']],
 ['inspect',['approval_id']],
 ['prepare-publication-policy',['policy_id','revision','not_before_ns','expires_ns','max_condition_nodes','sources']],
 ['revoke',['approval','context_id']]
]);
const eventApprovalView=({scope,approval_id,revision,state,candidate,approval_ref,previous_ref,protection})=>
 ({scope,approval_id,revision,state,candidate,approval_ref,previous_ref,protection});
const pairs=flat=>Array.from({length:flat.length/2},(_,i)=>[flat[i*2],flat[i*2+1]]);
const fail=code=>{throw Object.assign(new Error(code),{code});};
const bearer=req=>{
 const value=req.headers.authorization;
 return typeof value==='string'?/^Bearer (v1\.[0-9a-f-]{36}\.[A-Za-z0-9_-]{43})$(?![\s\S])/.exec(value)?.[1]:null;
};
function readBody(req,res,length){
 return new Promise((resolve,reject)=>{
  const chunks=[];let size=0,done=false;
  const finish=(error,value)=>{if(done)return;done=true;clearTimeout(timer);req.off('data',data);req.off('end',end);req.off('aborted',abort);req.off('error',abort);res.off('close',abort);req.pause();error?reject(error):resolve(value);};
  const data=chunk=>{size+=chunk.length;if(size>length)finish(413);else chunks.push(chunk);};
  const end=()=>finish(size===length?null:400,Buffer.concat(chunks,size)),abort=()=>finish(400),timer=setTimeout(()=>finish(408),5000);timer.unref();
  req.on('data',data);req.once('end',end);req.once('aborted',abort);req.once('error',abort);res.once('close',abort);
 });
}
function failure(error){
 const code=error?.code??error?.message;
 if(code==='directory_query_expired'||code==='directory_query_invalidated')return [409,code.toUpperCase()];
 if(code==='http_token'||code==='peer_identity_inactive'||code==='peer_identity_handle')return [401,'AUTH_REQUIRED'];
 if(['local_authorization_object','definition_missing','draft_request_missing','publication_missing','binding_approval_missing','binding_approval_definition_missing','binding_approval_event_approval_missing','run_missing','run_arm_definition_missing','run_preflight_missing','run_initiator_missing','run_approval_missing'].includes(code))return [404,'NOT_FOUND'];
 if(['local_authorization_denied','local_authorization_missing','local_authorization_context','local_authorization_recent','http_origin','http_csrf','local_authorization_human','publication_human_required','binding_approval_publication_policy','binding_approval_publication_binding_unapproved','binding_approval_event_approval_context'].includes(code))return [403,'PERMISSION_DENIED'];
 if(['binding_approval_event_source_changed','binding_approval_event_approval_conflict','binding_approval_event_approval_exists','binding_approval_event_approval_revision'].includes(code))return [409,'REVISION_CONFLICT'];
 if(['draft_revision_conflict','metadata_revision_conflict','draft_idempotency_conflict','publication_draft_conflict','publication_idempotency_conflict','binding_approval_conflict','binding_approval_revision','binding_approval_exists','binding_approval_source_changed','run_idempotency_conflict','run_artifact_conflict'].includes(code))return [409,'REVISION_CONFLICT'];
 if(['local_authorization_capacity','local_authorization_context_capacity','draft_capacity','publication_capacity','binding_approval_capacity','binding_approval_event_approval_capacity','peer_binding_capacity','run_capacity'].includes(code))return [429,'CAPACITY_EXCEEDED'];
 if(code==='managed_subscription_busy')return [429,'CAPACITY_EXCEEDED'];
 if(['managed_subscription_conflict','managed_subscription_ended','snapshot_confirmation_generation','snapshot_ingest_missing','snapshot_ingest_not_current'].includes(code))return [409,'REVISION_CONFLICT'];
 if(code==='forbidden')return [403,'PERMISSION_DENIED'];
 if(code==='conflict')return [409,'REVISION_CONFLICT'];
 if(['run_proposal_request','run_approval_request','run_approval_targets','run_approval_revocation_request'].includes(code))return [422,'INVALID_REQUEST'];
 if(['run_proposal_changed','run_proposal_revision','run_approval_revision','run_preflight_approval','run_preflight_revision',
  'run_preflight_transition','run_preflight_changed','run_arm_slot_changed','run_arm_conflict','run_approval_revocation_conflict',
  'run_recovery_execution_conflict','run_recovery_preview_changed','run_recovery_operation_conflict',
  'run_recovery_approval_changed','run_recovery_approval_scope','run_recovery_approval_control','run_recovery_preparation_changed',
  'run_recovery_preparation_issuer'].includes(code))return [409,'REVISION_CONFLICT'];
 if(['run_preflight_expired','run_recovery_protection_expired','run_recovery_preparation_expired'].includes(code))return [409,'PREFLIGHT_EXPIRED'];
 if(code==='run_recovery_preview_reference')return [400,'INVALID_REQUEST'];
 if(['run_recovery_preview_missing','run_recovery_operation_missing','execution_missing','execution_step_missing'].includes(code))return [404,'NOT_FOUND'];
 if(code==='run_recovery_preview_capacity')return [429,'CAPACITY_EXCEEDED'];
 if(code==='run_arm_preflight_ineligible'||code==='run_recovery_ineligible')return [409,'PREFLIGHT_INELIGIBLE'];
 if(code==='run_preparation_receipts_incomplete')return [409,'PREPARATION_PENDING'];
 if(code==='run_recovery_preparation_ineligible')return [409,'PREFLIGHT_INELIGIBLE'];
 if(['run_arm_request','run_preflight_reference'].includes(code))return [422,'INVALID_REQUEST'];
 if(code==='run_arm_completion_authorization')return [403,'PERMISSION_DENIED'];
 if(code==='run_preflight_capacity')return [429,'CAPACITY_EXCEEDED'];
 if(code==='schedule_missing')return [404,'NOT_FOUND'];
 if(code==='schedule_display_size')return [413,'CONTENT_TOO_LARGE'];
 if(code==='schedule_removal_confirmation')return [422,'REMOVAL_CONFIRMATION_REQUIRED'];
 if(code==='schedule_calendar_selection')return [422,'INVALID_CALENDAR_SELECTION'];
 if(['schedule_time_zone','schedule_calendar_range','schedule_recurrence','schedule_recurrence_horizon'].includes(code))return [422,'INVALID_CALENDAR_INPUT'];
 if(code==='schedule_import_terminal')return [409,'IMPORT_ALREADY_TERMINAL'];
 if(['schedule_version_conflict','schedule_activation_conflict','schedule_request_conflict','schedule_occurrence_identity','schedule_artifact','schedule_version'].includes(code))return [409,'REVISION_CONFLICT'];
 if(['schedule_request','schedule_item','schedule_step','schedule_window','schedule_local_time','schedule_offset','schedule_utc_range'].includes(code))return [422,'INVALID_REQUEST'];
 if(code==='schedule_capacity')return [429,'CAPACITY_EXCEEDED'];
 if(['local_authorization_request','local_authorization_operations','draft_duplicate_selection','automation_schema','binding_approval_request','run_request'].includes(code))return [422,'INVALID_REQUEST'];
 if(error?.name==='ClockError'||code==='peer_identity_expired'||code==='schedule_replacement_reference')return [503,'CLOCK_UNTRUSTED'];
 return [503,'WORKER_NOT_READY'];
}
export function assertProtectedDraftAddress(host,port){
 if(process.platform!=='linux')fail('protected_ingress_platform');
 if(!isIP(host)||!Object.values(networkInterfaces()).flat().some(iface=>iface.address===host)||
  !Number.isInteger(port)||port<1||port>65535)fail('protected_ingress_address');
}
// 草稿及发布入口共用固定配对身份，发布采用本监听独立的 context/令牌/origin 绑定 CSRF。
export async function startDraftHttp({host='127.0.0.1',port=0,cert,key,bindingId,service,bootId,receiver,authorization,drafts,publications=null,runs=null,bindingApprovals=null,allowedOrigins=[],localPermissions=false,localEventBindings=false,localRunApprovals=false,localRunArm=false,localSchedules=null,scheduleClock=null,sourceSubscriptions=null,onFailure=null,protectedIngress=false,pairedIngress=false}){
 if(protectedIngress||pairedIngress){
  assertProtectedDraftAddress(host,port);
  if(localPermissions||localEventBindings||localRunApprovals||localRunArm||localSchedules||sourceSubscriptions||protectedIngress&&(pairedIngress||bindingId!==undefined||receiver||authorization)||
   pairedIngress&&(typeof bindingId!=='string'||!receiver||!authorization))fail('protected_ingress_options');
 }else if(!['127.0.0.1','::1'].includes(host)||!Number.isInteger(port)||port<0||port>65535||typeof bindingId!=='string')fail('draft_http_configuration');
 if(!Array.isArray(allowedOrigins)||allowedOrigins.length>8)fail('draft_http_configuration');
 if(localEventBindings&&typeof bindingApprovals?.approveEventCurrent!=='function')throw new Error('pairing_profile_event_bindings_unavailable');
 if(localRunApprovals&&typeof runs?.inspectArmPrerequisites!=='function')fail('pairing_profile_run_approvals_unavailable');
 for(const origin of allowedOrigins){const url=new URL(origin);if(url.protocol!=='https:'||url.origin!==origin)throw new Error('draft_http_origin');}
 const csrfKey=crypto.randomBytes(32);
 const csrfFor=(context,token,origin)=>crypto.createHmac('sha256',csrfKey).update(JSON.stringify([service.service_id,bootId,context,token,origin])).digest('base64url');
 const adapter=createHttpAdapter(selection),origins=new Set(allowedOrigins);let origin,site,authority,closed=false,pending=0,reserved=0;
 const localRoutes=new Map([[permissionPath,localPermissions],[eventBindingPath,localEventBindings],
  [sourceSubscriptionPath,sourceSubscriptions],[runApprovalPath,localRunApprovals],[schedulePath,localSchedules]]);
 const validHost=value=>value===site.host||value===authority;
 const observe=error=>{try{onFailure?.({name:error?.name??'Error',code:error?.reason??error?.code??'http_internal'});}catch{}};
 const empty=(res,status)=>{if(!res.headersSent&&!res.destroyed){res.writeHead(status,{'Cache-Control':'no-store','Content-Length':'0',Connection:'close'});res.end();}};
 async function reply(res,request,status,data=null,code=null,beforeSend=()=>{},extraHeaders=[],diagnostics=[]){
  const id=crypto.randomUUID(),context=request.operation_id==='createRequestContext';
  const body=Buffer.from(JSON.stringify(context?{request_id:id,service_id:service.service_id,service_boot_id:bootId,protocol_version:selection.contract_id,selection,
   ...(code?{error:{code,message_key:code.toLowerCase(),request_id:id,details:{},existing_command_id:null,existing_operation_id:null,retry_advice:'do_not_retry'}}:{data})}:code?{code,correlation_id:id,diagnostics}:data));
  const headers=[['content-type','application/json'],['content-length',String(body.length)],['cache-control','no-store'],['connection','close'],['x-content-type-options','nosniff'],['x-leafseamer-contract',selection.contract_id],['x-leafseamer-contract-digest',selection.contract_digest]];
  headers.push(...extraHeaders);await adapter.decodeResponse(body,adapter.prepareResponse(request,String(status),headers));
  if(closed||res.destroyed)return;beforeSend();if(!res.headersSent){res.writeHead(status,Object.fromEntries(headers));res.end(body);}
 }
 async function manageEventBinding(handle,{operation,request}){
  switch(operation){
   case 'candidate':return bindingApprovals.eventCandidate(handle,request.definition_id,request.query);
   case 'create-context':return authorization.createRequestContext(handle,{...request,audience:service.service_id,selection,
    operations:['approveDefinitionBindings','revokeBindingApproval']});
   case 'approve':return eventApprovalView(await bindingApprovals.approveEventCurrent(handle,request.query,request.approval,
    {context_id:request.context_id,operation_id:'approveDefinitionBindings'}));
   case 'inspect':return eventApprovalView(bindingApprovals.getEventApproval(handle,request.approval_id));
   case 'prepare-publication-policy':return bindingApprovals.prepareEventPublicationPolicy(handle,request);
   case 'revoke':return eventApprovalView(bindingApprovals.revokeEventApproval(handle,request.approval,
    {context_id:request.context_id,operation_id:'revokeBindingApproval'}));
   default:fail('local_authorization_request');
  }
 }
 function manageRunApproval(handle,{operation,request}){
  switch(operation){
   case 'targets':return runs.deviceTargets(handle,request.run_id);
   case 'create-proposal-context':return authorization.createRunApprovalContext(handle,request);
   case 'propose':return runs.createApprovalProposal(handle,request.run_id,request.proposal);
   case 'create-approval-context':return authorization.createApproveRunContext(handle,request);
   case 'approve':return runs.approve(handle,request.run_id,request.approval);
   case 'inspect':return runs.getCurrentApproval(handle,request.run_id);
   case 'inspect-execution-step':return runs.inspectExecutionStep(handle,request.run_id,request.execution_id,request.step_id);
   case 'inspect-latest-trigger':return runs.inspectLatestTriggerDecision(handle,request.run_id);
   case 'create-revocation-context':return authorization.createRevokeRunApprovalContext(handle,request);
   case 'revoke':return runs.revokeApproval(handle,request.approval_id,request.revocation);
   case 'lookup-revocation':return runs.lookupApprovalRevocation(handle,request);
   case 'inspect-operation':return runs.getApprovalOperation(handle,request.operation_id);
   case 'inspect-recovery-evidence':return runs.inspectRecoveryEvidence(handle,request.run_id,request.execution_id);
   case 'observe-recovery-protection':return runs.observeRecoveryProtection(handle,request.run_id,request.execution_id);
   case 'preflight-recovery':return runs.preflightRecovery(handle,request.run_id,request.execution_id);
   case 'preview-recovery':return runs.previewRecovery(handle,request.run_id,request.execution_id,request.expected_revision);
   case 'get-recovery-preview':return runs.getRecoveryPreview(handle,request.run_id,request.preview_ref);
   case 'revalidate-recovery-preview':return runs.revalidateRecoveryPreview(handle,request.run_id,request.preview_ref);
   case 'create-settlement-context':return authorization.createSettlementContext(handle,request);
   case 'lookup-settlement':return runs.lookupSettlement(handle,request);
   case 'review-settlement':return runs.reviewedSettlement(handle,request);
   case 'confirm-settlement':return runs.reviewedSettlement(handle,request,{review_digest:request.review_digest,idempotency_key:request.idempotency_key});
   case 'create-resume-context':return authorization.createResumeRunContext(handle,request);
   case 'resume':return runs.resumeRun(handle,request.run_id,request.reservation);
   case 'get-recovery-operation':return runs.getRecoveryOperation(handle,request.run_id,request.operation_id);
   case 'lookup-recovery-operation':return runs.lookupRecoveryOperation(handle,request.run_id,request);
   case 'prepare-recovery':return runs.prepareRecovery(handle,request.run_id,request.operation_id,request.context_id);
   case 'inspect-recovery-preparation':return runs.getRecoveryPreparation(handle,request.run_id,request.operation_id);
   case 'bind-recovery-execution':return runs.bindRecoveryExecution(handle,request.run_id,request.operation_id,request.context_id);
   case 'get-recovery-execution-binding':return runs.getRecoveryExecutionBinding(handle,request.run_id,request.operation_id);
   case 'start-recovery-execution':return runs.startRecoveryExecution(handle,request.run_id,request.operation_id,request.start);
   case 'inspect-arm-prerequisites':return runs.inspectArmPrerequisites(handle,request.run_id,request.expected_revision);
   case 'create-arm-context':return authorization.createArmRunContext(handle,request);
   case 'record-arm-preflight':
    if(typeof request.context_id!=='string')fail('local_authorization_request');
    return runs.recordArmPreflight(handle,request.run_id,request.expected_revision,request.context_id);
   case 'arm':return runs.armRun(handle,request.run_id,request.reservation);
   case 'observe-and-arm':return runs.observeAndArmRun(handle,request.run_id,request.reservation);
   case 'complete-arm':
    if(!request.operation_ref||typeof request.operation_ref!=='object'||Array.isArray(request.operation_ref))fail('local_authorization_request');
    return runs.completeArmRun(handle,request.operation_ref);
   default:fail('local_authorization_request');
  }
 }
 function manageSchedule(handle,{operation,request}){
  switch(operation){
   case 'get-generation':return localSchedules.getGeneration(handle,request);
   case 'preview-recurrences':return localSchedules.previewRecurrences(handle,request);
   case 'resolve-local-time':return localSchedules.resolveLocalTime(handle,request);
   case 'cancel-import':return localSchedules.cancelImport(handle,request);
   case 'list-schedules':return localSchedules.listSchedules(handle,request);
   case 'list-schedule-sources':return localSchedules.listScheduleSources(handle,request);
   case 'create-context':{
    const {operation_id,...options}=request;
    return authorization.createScheduleContext(handle,operation_id,options);
   }
   case 'publish':return localSchedules.publish(handle,request.schedule_id,request.version);
   case 'activate':return localSchedules.activate(handle,request.schedule_id,request.activation,scheduleClock);
   case 'preview-display-import':return localSchedules.previewDisplayImport(handle,request);
   case 'apply-display-import':return localSchedules.applyDisplayImport(handle,request);
   case 'preview-display-rollback':return localSchedules.previewDisplayRollback(handle,request);
   case 'apply-display-rollback':return localSchedules.applyDisplayRollback(handle,request);
   case 'get-display-diff':return localSchedules.getDisplayDiff(handle,request);
   case 'get-display-draft':return localSchedules.getDisplayDraft(handle,request);
   case 'get-display-version':return localSchedules.getDisplayVersion(handle,request.schedule_id,request.version);
   case 'get-import-source-status':return localSchedules.getImportSourceStatus(handle,request.source_id);
   case 'get':return localSchedules.get(handle,request.schedule_id,request.version,
    {readClock:scheduleClock,inspect:runs?.inspectScheduleInTransaction});
   default:fail('local_authorization_request');
  }
 }
 async function serveLocal(req,res){
  const replyLocal=(status,value,beforeSend)=>{
   if(closed||res.destroyed||res.headersSent)return;
   const bytes=Buffer.from(canonical(value));
   beforeSend?.();
   res.writeHead(status,{'Content-Type':'application/json','Content-Length':bytes.length,'Cache-Control':'no-store','X-Content-Type-Options':'nosniff',Connection:'close'});
   res.end(bytes);
  };
  if(req.method!=='POST'){empty(res,405);return;}
  if(!(req.socket instanceof TLSSocket)||req.socket.getProtocol()!=='TLSv1.3'||req.socket.remoteAddress!==host||
   !validHost(req.headers.host)||req.headers.origin!==undefined||req.headers.cookie!==undefined||
   req.headers.forwarded!==undefined||Object.keys(req.headers).some(key=>key.startsWith('x-forwarded-'))){empty(res,403);return;}
  const token=bearer(req);
  if(!token){replyLocal(401,{error:'AUTH_REQUIRED'});return;}
  const length=Number(req.headers['content-length']);
  if(!Number.isSafeInteger(length)||length<1||req.headers['transfer-encoding']!==undefined||
   req.headers['content-encoding']!==undefined||req.headers['content-type']!=='application/json'){empty(res,400);return;}
  if(length>(req.url===schedulePath?131072:localRequestLimit)){empty(res,413);return;}
  if(pending>=8||reserved+length>maximumReserved){empty(res,429);return;}
  pending++;reserved+=length;
  try{
   const bytes=await readBody(req,res,length);
   let body;
   try{
    const text=new TextDecoder('utf-8',{fatal:true}).decode(bytes);
    body=JSON.parse(text);fields(body,['operation','request']);
    if(canonical(body)!==text)fail('local_authorization_request');
    if(req.url===sourceSubscriptionPath){
     if(body.operation==='connect')fields(body.request,['request_id','consumer_id','scope']);
     else if(body.operation==='reconnect')fields(body.request,['consumer_id','subscription_id','apply_id','expected_connection_generation']);
     else fail('local_authorization_request');
    }else if(req.url===schedulePath){
     if(length>localRequestLimit&&!['apply-display-import','apply-display-rollback'].includes(body.operation)){empty(res,413);return;}
     const names=scheduleRequests.get(body.operation);if(!names)fail('local_authorization_request');
     if(body.operation.includes('display-')&&!localSchedules.previewDisplayImport){empty(res,404);return;}
     if(body.operation.endsWith('-display-rollback')&&!localSchedules.previewDisplayRollback){empty(res,404);return;}
     if(body.operation==='get-generation'&&!localSchedules.getGeneration){empty(res,404);return;}
     if(body.operation==='preview-recurrences'&&!localSchedules.previewRecurrences){empty(res,404);return;}
     if(body.operation==='resolve-local-time'&&!localSchedules.resolveLocalTime){empty(res,404);return;}
     if(body.operation==='cancel-import'&&!localSchedules.cancelImport){empty(res,404);return;}
     if(body.operation==='get-display-version'&&!localSchedules.getDisplayVersion){empty(res,404);return;}
     if(body.operation==='get-import-source-status'&&!localSchedules.getImportSourceStatus){empty(res,404);return;}
     if(['list-schedules','list-schedule-sources'].includes(body.operation)){
      if(!localSchedules.listSchedules){empty(res,404);return;}
     }else fields(body.request,names);
    }else if(req.url===eventBindingPath||req.url===runApprovalPath){
     const names=(req.url===eventBindingPath?eventBindingRequests:runApprovalRequests).get(body.operation);
     if(!names)fail('local_authorization_request');
     fields(body.request,names);
    }else if(body.operation==='inspect')fields(body.request,['principal_id']);
    else if(body.operation!=='replace')fail('local_authorization_request');
   }catch{replyLocal(400,{error:'INVALID_REQUEST'});return;}
   if(req.url===runApprovalPath&&(armOperations.has(body.operation)&&!localRunArm||
    revocationOperations.has(body.operation)&&!runs.revokeApproval||
    body.operation==='inspect-latest-trigger'&&!runs.inspectLatestTriggerDecision||
    body.operation==='inspect-execution-step'&&!runs.inspectExecutionStep||
    body.operation==='inspect-recovery-evidence'&&!runs.inspectRecoveryEvidence||
    body.operation==='observe-recovery-protection'&&!runs.observeRecoveryProtection||
    body.operation==='preflight-recovery'&&!runs.preflightRecovery||
    ['create-settlement-context','review-settlement','confirm-settlement','lookup-settlement'].includes(body.operation)&&!runs.reviewedSettlement||
    recoveryPreviewOperations.has(body.operation)&&!runs.previewRecovery||
    recoveryOperations.has(body.operation)&&!runs.resumeRun||
    preparationOperations.has(body.operation)&&!runs.prepareRecovery||
    executionBindingOperations.has(body.operation)&&!runs.bindRecoveryExecution||
    body.operation==='start-recovery-execution'&&!runs.startRecoveryExecution)){empty(res,404);return;}
   if(req.url===sourceSubscriptionPath){
    const value=await sourceSubscriptions[body.operation](body.request,async()=>{
     const handle=await receiver.prepare({binding_id:bindingId,token});
     return ()=>{
      if(closed||res.destroyed)fail('managed_subscription_unavailable');
      authorization.requireSourceSubscriptionManager(handle);
     };
    });
    replyLocal(200,{result:value});return;
   }
   const handle=await receiver.prepare({binding_id:bindingId,token});
   if(closed||res.destroyed)return;
   let value;
   if(req.url===eventBindingPath)value=await manageEventBinding(handle,body);
   else if(req.url===runApprovalPath)value=await manageRunApproval(handle,body);
   else if(req.url===schedulePath)value=manageSchedule(handle,body);
   else value=body.operation==='inspect'?authorization.get(handle,body.request.principal_id):authorization.replace(handle,body.request);
   if(req.url===eventBindingPath&&body.operation==='prepare-publication-policy'&&req.headers.accept==='application/octet-stream'){
    if(closed||res.destroyed)return;
    const file=Buffer.from(value.approval_json,'utf8');
    res.writeHead(200,{'Content-Type':'application/octet-stream','Content-Length':file.length,
     'Content-Disposition':'attachment; filename="publication-policy.json"','X-LeafSeamer-Approval-SHA256':value.approval_sha256,
     'Cache-Control':'no-store','X-Content-Type-Options':'nosniff',Connection:'close'});
    res.end(file);return;
   }
   const confirmPage=req.url===schedulePath&&['list-schedules','list-schedule-sources'].includes(body.operation)?
    ()=>localSchedules.confirmDirectoryPage(handle,value):undefined;
   replyLocal(req.url===runApprovalPath&&['resume','start-recovery-execution'].includes(body.operation)?202:200,{result:value},confirmPage);
  }catch(error){
   observe(error);if(typeof error==='number'){empty(res,error);return;}
   const [status,code]=failure(error);replyLocal(status,{error:code});
  }finally{pending--;reserved-=length;}
 }
 async function serve(req,res){
  let request;try{request=adapter.prepareRequest('seamer',req.method,req.url,pairs(req.rawHeaders));}catch{empty(res,400);return;}
  if(!supported.has(request.operation_id)||!protectedIngress&&!runs&&['createRun','getRun'].includes(request.operation_id)){empty(res,404);return;}
  if(!(req.socket instanceof TLSSocket)||req.socket.getProtocol()!=='TLSv1.3'||!validHost(req.headers.host)||req.headers.cookie!==undefined){empty(res,403);return;}
  if(req.headers.origin!==undefined&&!origins.has(req.headers.origin)){await reply(res,request,403,null,'PERMISSION_DENIED');return;}
  if(req.headers.origin){res.setHeader('Access-Control-Allow-Origin',req.headers.origin);res.setHeader('Vary','Origin');
   res.setHeader('Access-Control-Expose-Headers','X-LeafSeamer-Contract, X-LeafSeamer-Contract-Digest, X-CSRF-Token');}
  const token=bearer(req);
  if(!token){await reply(res,request,401,null,'AUTH_REQUIRED');return;}
  if(protectedIngress){await reply(res,request,503,null,'WORKER_NOT_READY');return;}
  const length=Number(req.headers['content-length']??0);
  if(req.headers['transfer-encoding']!==undefined||!Number.isSafeInteger(length)||length<0){empty(res,400);return;}
  if(length>maximumBody){await reply(res,request,413,null,'PAYLOAD_TOO_LARGE');return;}
  if(pending>=8||reserved+length>maximumReserved){await reply(res,request,429,null,'CAPACITY_EXCEEDED');return;}
  pending++;reserved+=length;
  try{
   const bytes=await readBody(req,res,length);
   let body;try{body=(await adapter.decodeRequest(bytes,request))?.value??null;}catch{await reply(res,request,400,null,'INVALID_REQUEST');return;}
   const publishing=request.operation_id==='publishDefinition',protectedWrite=protectedWrites.has(request.operation_id),publishingContext=request.operation_id==='createRequestContext'&&body.operations.some(op=>protectedWrites.has(op));
   const runContext=request.operation_id==='createRequestContext'&&body.operations.includes('createRun')&&req.headers.origin;
   if((protectedWrite||publishingContext)&&!req.headers.origin)fail('http_origin');
   const confirmCsrf=()=>{
    if(!req.headers.origin)fail('http_origin');
    const actual=req.headers['x-csrf-token'],expected=csrfFor(body.context.context_id,token,req.headers.origin);
    if(typeof actual!=='string'||!/^[A-Za-z0-9_-]{43}$/.test(actual)||!crypto.timingSafeEqual(Buffer.from(actual),Buffer.from(expected)))fail('http_csrf');
   };
   if(protectedWrite)confirmCsrf();
   const handle=await receiver.prepare({binding_id:bindingId,token});if(closed||res.destroyed)return;
   const op=request.operation_id,definition=request.parameters.path.definition_id??null;let result,status=200,confirm,extraHeaders=[];
   if(op==='createRequestContext'){
    result=authorization.createRequestContext(handle,body);status=201;
    if(publishingContext||runContext)extraHeaders=[['x-csrf-token',csrfFor(result.context_id,token,req.headers.origin)]];
    confirm=()=>{if(!same(authorization.getRequestContext(handle,result.context_id),result))fail('local_authorization_changed');};
   }else if(op==='createRun'){
    confirm=()=>authorization.confirmDraftResult({authentication:handle,operation_id:op,definition_id:body.definition_id,context_id:body.context.context_id});
    if(confirm().actor.principal_kind==='human')confirmCsrf();
    result=runs.create(handle,body);status=201;
   }else if(op==='getRun'){
    const id=request.parameters.path.run_id;
    result=runs.get(handle,id);confirm=()=>{if(!same(result,runs.get(handle,id)))fail('run_integrity');};
   }else if(op==='reviewRecoverySettlement'){
    if(!runs?.reviewedSettlement)fail('run_unavailable');
    const {run_id}=request.parameters.path;
    const review=await runs.reviewedSettlement(handle,{run_id,...body});
    const {execution_id,run_revision,review_digest,business_state_before,business_state_after}=review;
    result={run_id,execution_id,run_revision,review_digest,business_state_before,business_state_after,
     steps:review.steps.map(({step_id,decision,evidence_digest})=>({step_id,decision,evidence_digest,
      release_digest:review.resources.find(step=>step.step_id===step_id)?.resource.resource_commit_ref.digest??null}))};
   }else if(op==='settleRecoveryExecution'){
    if(!runs?.reviewedSettlement)fail('run_unavailable');
    const {run_id}=request.parameters.path,{context,execution_id,expected_revision,review_digest}=body;
    result=await runs.reviewedSettlement(handle,{run_id,execution_id,expected_revision,context_id:context.context_id},
     {review_digest,idempotency_key:context.idempotency_key});
   }else if(op==='lookupRecoverySettlement'){
    if(!runs?.lookupSettlement)fail('run_unavailable');
    result=runs.lookupSettlement(handle,{run_id:request.parameters.path.run_id,...body});
   }else if(op==='resumeRun'){
    if(!runs?.confirmReviewedRecovery)fail('run_unavailable');
    const {run_id}=request.parameters.path;
    const receipt=await runs.confirmReviewedRecovery(handle,run_id,body);
    result=reservationView(receipt);status=202;
    confirm=()=>{if(!same(result,reservationView(runs.getRecoveryOperation(handle,run_id,result.operation_id))))fail('run_integrity');};
   }else if(op==='lookupReviewedRecovery'){
    if(!runs?.lookupRecoveryOperation)fail('run_unavailable');
    const read=()=>{
     const {result}=runs.lookupRecoveryOperation(handle,request.parameters.path.run_id,body);
     if(result&&result.operation.context_id!==body.context_id)fail('run_recovery_operation_conflict');
     return {result:result?reservationView(result):null};
    };
    result=read();confirm=()=>{if(!same(result,read()))fail('run_recovery_operation_conflict');};
   }else if(op==='getRecoveryReview'){
    if(!runs?.getRecoveryReview)fail('run_unavailable');
    const {run_id,execution_id}=request.parameters.path;
    const review=await runs.getRecoveryReview(handle,run_id,execution_id,request.parameters.query.expected_run_revision);
    result=review.view;confirm=review.beforeSend;
   }else if(op==='getExecutionStep'){
    if(!runs?.inspectExecutionStep)fail('run_unavailable');
    const {run_id,execution_id,step_id}=request.parameters.path;
    const read=()=>runs.inspectExecutionStep(handle,run_id,execution_id,step_id);
    result=read();confirm=()=>{if(!same(result,read()))fail('run_integrity');};
   }else if(op==='getActivationSlot'){
    if(!runs?.getActivationSlot)fail('run_unavailable');
    const read=()=>{
     const {scope,definition_id,revision,active_run_id,definition_version}=runs.getActivationSlot(handle,definition);
     return {scope,definition_id,revision,active_run_id,definition_version};
    };
    result=read();confirm=()=>{if(!same(result,read()))fail('run_integrity');};
   }else if(['queryBindingCandidate','approveDefinitionBindings','getBindingApproval','revokeBindingApproval','lookupBindingApproval'].includes(op)){
    if(!bindingApprovals)fail('binding_approval_unavailable');
    const context=protectedWrite?{context_id:body.context.context_id,operation_id:op}:null;
    if(op==='queryBindingCandidate')result=await bindingApprovals.candidate(handle,definition,body);
    else if(op==='approveDefinitionBindings'){
     result=bindingView(await bindingApprovals.approveCurrent(handle,body.source,{request_id:body.request_id,approval_id:body.approval_id,definition_id:definition,expected_bundle_digest:body.expected_bundle_digest},context));status=201;
    }else if(op==='revokeBindingApproval')result=bindingView(bindingApprovals.revoke(handle,{request_id:body.request_id,approval_id:request.parameters.path.approval_id,expected_revision:body.expected_revision},context,definition));
    else if(op==='getBindingApproval'){const value=bindingApprovals.get(handle,request.parameters.path.approval_id);if(value.definition_id!==definition)fail('binding_approval_missing');result=bindingView(value);}
    else {const value=bindingApprovals.lookup(handle,{...body,definition_id:definition});result={...value,result:value.result?bindingView(value.result):null};}
    confirm=()=>{if(op==='lookupBindingApproval')bindingApprovals.lookup(handle,{...body,definition_id:definition});else authorization.confirmBindingResult(handle,definition,context);};
   }else if(op==='lookupAutomationRequest'){
    const target=body.operation_id==='createRun'?runs:drafts;
    if(!target)fail('run_missing');
    result=target.lookup(handle,body);confirm=()=>target.lookup(handle,body);
   }else if(publishing){
    if(!publications)fail('publication_source_unavailable');
    confirm=()=>authorization.confirmDraftResult({authentication:handle,operation_id:op,definition_id:definition,context_id:body.context.context_id});
    result=await publications.publish(handle,definition,body,(diagnostic,verify)=>
     reply(res,request,422,null,'PROGRAM_COMPILE_REJECTED',()=>{confirm();verify();},[],[diagnostic]));
    if(result===null)return;
    status=201;
   }else if(['getDefinitionVersion','getPublishedArtifact','getCompiledProgram','getIndependenceProof'].includes(op)){
    if(!publications)fail('publication_source_unavailable');
    const {definition_version,proof_id}=request.parameters.path;
    const read=()=>{
     if(op==='getDefinitionVersion')return publications.getVersion(handle,definition,definition_version);
     if(op==='getPublishedArtifact')return publications.getArtifact(handle,definition,definition_version);
     if(op==='getCompiledProgram')return publications.getProgram(handle,definition,definition_version);
     return publications.getProof(handle,definition,proof_id,request.parameters.query.revision);
    };
    result=read();confirm=()=>{if(!same(result,read()))fail('publication_integrity');};
   }else{
    if(op==='createDefinition'){result=drafts.create(handle,body);status=201;}
    else if(op==='updateDraft')result=drafts.update(handle,definition,body);
    else if(op==='updateDefinitionMetadata')result=drafts.updateMetadata(handle,definition,body);
    else result=drafts.get(handle,definition);
    confirm=()=>authorization.confirmDraftResult({authentication:handle,operation_id:op,definition_id:definition,context_id:body?.context.context_id??null});
   }
   await reply(res,request,status,result,null,confirm,extraHeaders);
  }catch(error){observe(error);if(typeof error==='number'){empty(res,error);return;}const [status,code]=failure(error);await reply(res,request,status,null,code);}
  finally{pending--;reserved-=length;}
 }
 const server=https.createServer({cert,key,minVersion:'TLSv1.3',maxVersion:'TLSv1.3',maxHeaderSize:8192,requestTimeout:5000,headersTimeout:5000,keepAliveTimeout:1000},(req,res)=>{
  if(localRoutes.has(req.url)){
   if(!localRoutes.get(req.url)){empty(res,404);return;}
   void serveLocal(req,res).catch(error=>{observe(error);empty(res,503);});return;
  }
  if(req.method==='OPTIONS'){
   const method=req.headers['access-control-request-method'],headers=(req.headers['access-control-request-headers']??'').toLowerCase().split(',').map(x=>x.trim()).filter(Boolean);
   let allowed=false;try{allowed=supported.has(adapter.prepareRequest('seamer',method,req.url,[...(['GET','HEAD'].includes(method)?[]:[['content-type','application/json']]),['x-leafseamer-contract',selection.contract_id],['x-leafseamer-contract-digest',selection.contract_digest]]).operation_id);}catch{}
   if(!allowed||!validHost(req.headers.host)||!origins.has(req.headers.origin)||headers.some(h=>!['authorization','content-type','x-csrf-token','x-leafseamer-contract','x-leafseamer-contract-digest'].includes(h))){empty(res,403);return;}
   res.writeHead(204,{'Access-Control-Allow-Origin':req.headers.origin,'Access-Control-Allow-Methods':method,'Access-Control-Allow-Headers':headers.join(', '),Vary:'Origin','Cache-Control':'no-store'});res.end();return;
  }
  void serve(req,res).catch(error=>{observe(error);empty(res,503);});
 });
 server.maxConnections=32;server.maxRequestsPerSocket=1;server.on('clientError',(_error,socket)=>socket.destroy());
 try{await new Promise((resolve,reject)=>{server.once('error',reject);server.listen(port,host,resolve);});}
 catch(error){server.close();throw error;}
 authority=(isIP(host)===6?'['+host+']':host)+':'+server.address().port;
 origin='https://'+authority;site=new URL(origin);if(!protectedIngress&&!pairedIngress)origins.add(origin);let stopping;
 return Object.freeze({origin,close(){return stopping??=(async()=>{closed=true;await new Promise((resolve,reject)=>{server.close(error=>error?reject(error):resolve());server.closeAllConnections();});})();}});
}
