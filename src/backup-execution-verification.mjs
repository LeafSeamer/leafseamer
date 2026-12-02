import {same} from './runtime/auth-clock-value.mjs';
import {automationExecutionStore} from './automation-execution-store.mjs';
import {automationExecutionCommit,completionEvidence} from './automation-execution-commit.mjs';
import {automationSubmissionStore} from './automation-submission-store.mjs';
import {automationRecoveryPreviewStore} from './automation-recovery-preview.mjs';
import {automationRecoveryOperationStore} from './automation-recovery-operation.mjs';
import {automationRecoveryPreparationStore} from './automation-recovery-preparation.mjs';
import {automationRecoveryDispatchStore,readRecoveryExecution} from './automation-recovery-dispatch.mjs';

function need(condition){
 if(!condition)throw new Error('backup_execution_inventory');
}

export function verifyBackupExecutions(db,identity){
 const inventory={triggered:0,scheduled:0,steps:0,completed:0,active:0,protected:0};
 const revision=Number(identity.schema_revision);
 if(revision<25)return inventory;
 const scope={authority_service_id:identity.service_id,database_instance_id:identity.database_instance_id};
 const executions=automationExecutionStore(db,scope,null,{withAnchors:revision>=26,withDelays:revision>=27,
  withActionParameters:revision>=28,withCommandDependencies:revision>=31,withRunCommit:revision>=32,withSchedules:revision>=38,
  submissions:revision>=29?automationSubmissionStore(db,{withTerminals:revision>=30}):null});
 const commits=revision>=32?automationExecutionCommit(db):null;
 const recoveryCommits=revision>=47?automationExecutionCommit(db,{recovery:true}):null;
 const entries=db.prepare(`SELECT e.execution_id,h.definition_id FROM automation_execution e
  LEFT JOIN automation_execution_head h USING(execution_id)
  WHERE e.execution_id>? ORDER BY e.execution_id LIMIT 64`).raw();
 let cursor='';
 for(;;){
  const batch=entries.all(cursor);
  if(!batch.length)break;
  for(const [id,activeDefinition] of batch){
   const value=executions.read(id);
   need(value);
   const {execution,execution_ref,anchor,steps}=value;
   const commit=commits?.read(id);
   const recovered=recoveryCommits?.forSource(id);
   need(Number(Boolean(commit))+Number(Boolean(recovered))+Number(activeDefinition!==null)===1);
   if(commit){
    const evidence=completionEvidence(steps);
    need(activeDefinition===null&&evidence&&anchor&&same(commit.body.execution_ref,execution_ref)&&
     same(commit.body.artifact_ref,execution.artifact_ref)&&same(commit.body.anchor_ref,anchor.ref)&&same(commit.body.steps,evidence));
    inventory.completed++;
   }
   if(activeDefinition!==null){
    need(activeDefinition===execution.definition_id);
    inventory.active++;
   }
   if(value.protection)inventory.protected++;
   inventory.steps+=steps.length;
   if(execution.origin_kind==='schedule')inventory.scheduled++;
   else inventory.triggered++;
  }
  cursor=batch.at(-1)[0];
 }
 if(revision>=45){
  const previews=automationRecoveryPreviewStore({db,scope,requestEpoch:identity.request_epoch});
  const readers={scope,executions,recoveryCommits,recoveries:automationRecoveryOperationStore({db,scope,previews}),
   recoveryPreparations:automationRecoveryPreparationStore(db,{withBinding:true,withStart:true}),
   recoveryDispatch:automationRecoveryDispatchStore(db,{withDelays:revision>=46})};
  const rows=db.prepare(`SELECT e.execution_id,l.execution_id,s.operation_id,${recoveryCommits?'l.released_by':'NULL'}
   FROM automation_recovery_execution e LEFT JOIN automation_recovery_start s USING(operation_id)
   LEFT JOIN automation_recovery_lock l USING(operation_id) ORDER BY e.execution_id`).raw();
  for(const [id,lockedId,start,release] of rows.iterate()){
   need(lockedId===id);
   const value=readRecoveryExecution(id,readers);
   need(Boolean(value)===(start!==null)&&(value?.completion?.digest??null)===release);
   if(value?.completion){
    const {body}=value.completion;
    need(same(body.source_execution_ref,value.recovery.operation.source_execution_ref)&&
     same(body.artifact_ref,value.execution.artifact_ref)&&same(body.approval_ref,value.started.start.approval_ref)&&
     body.arm_generation===value.execution.arm_generation&&body.slot_revision===value.started.start.slot_revision&&
     body.run_revision_before===value.started.start.run_revision);
   }
  }
 }
 return inventory;
}
