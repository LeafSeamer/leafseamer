-- 显式迁移。保留服务身份、迁移历史及已有绑定约束。
DROP TRIGGER first_pairing_import_target;
DROP TRIGGER schedule_version_parent;
DROP TRIGGER schedule_version_calendar;
DROP TRIGGER schedule_activation_parent;
DROP TRIGGER automation_recovery_preview_binding;
CREATE TABLE service_state_v58 (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), authority TEXT NOT NULL CHECK(authority='seamer'),
 service_id TEXT NOT NULL UNIQUE, database_instance_id TEXT NOT NULL UNIQUE, request_epoch TEXT NOT NULL,
 schema_revision TEXT NOT NULL CHECK(schema_revision='58'), maintenance_state TEXT NOT NULL CHECK(maintenance_state='protected'), UNIQUE(service_id,database_instance_id)
) STRICT;
INSERT INTO service_state_v58 SELECT singleton,authority,service_id,database_instance_id,request_epoch,'58',maintenance_state FROM service_state;
DROP TABLE service_state;
ALTER TABLE service_state_v58 RENAME TO service_state;
CREATE TRIGGER service_state_no_update BEFORE UPDATE ON service_state BEGIN SELECT RAISE(ABORT,'immutable_service_identity'); END;
CREATE TRIGGER service_state_no_delete BEFORE DELETE ON service_state BEGIN SELECT RAISE(ABORT,'immutable_service_identity'); END;

CREATE TRIGGER first_pairing_import_target BEFORE INSERT ON first_pairing_import
WHEN EXISTS(SELECT 1 FROM peer_pairing_revision WHERE state='activated' LIMIT 1)
 OR EXISTS(SELECT 1 FROM local_permission_head LIMIT 1)
 OR NOT EXISTS(SELECT 1 FROM service_state s,json_each(NEW.body_jcs,'$.authorization.transcript.parties') p
    WHERE json_extract(p.value,'$.service_kind')='seamer'
     AND json_extract(p.value,'$.service_id') IS s.service_id
     AND json_extract(p.value,'$.database_instance_id') IS s.database_instance_id
     AND json_extract(p.value,'$.binding_id') IS NEW.target_binding_id)
BEGIN SELECT RAISE(ABORT,'first_pairing_import_target'); END;

CREATE TABLE schema_migration_v58 (
 migration_id TEXT PRIMARY KEY NOT NULL, from_revision TEXT NOT NULL, to_revision TEXT NOT NULL UNIQUE,
 script_digest TEXT NOT NULL, state TEXT NOT NULL CHECK(state='committed'),
 CHECK((from_revision='0' AND to_revision='1') OR (from_revision='1' AND to_revision='2') OR
  (from_revision='2' AND to_revision='3') OR (from_revision='3' AND to_revision='4') OR
  (from_revision='4' AND to_revision='5') OR (from_revision='5' AND to_revision='6') OR
  (from_revision='6' AND to_revision='7') OR (from_revision='7' AND to_revision='8') OR
  (from_revision='8' AND to_revision='9') OR (from_revision='9' AND to_revision='10') OR
  (from_revision='10' AND to_revision='11') OR (from_revision='11' AND to_revision='12') OR
  (from_revision='12' AND to_revision='13') OR (from_revision='13' AND to_revision='14') OR
  (from_revision='14' AND to_revision='15') OR (from_revision='15' AND to_revision='16') OR
  (from_revision='16' AND to_revision='17') OR (from_revision='17' AND to_revision='18') OR
  (from_revision='18' AND to_revision='19') OR (from_revision='19' AND to_revision='20') OR
  (from_revision='20' AND to_revision='21') OR (from_revision='21' AND to_revision='22') OR
  (from_revision='22' AND to_revision='23') OR
  (from_revision='23' AND to_revision='24') OR
  (from_revision='24' AND to_revision='25') OR (from_revision='25' AND to_revision='26') OR (from_revision='26' AND to_revision='27') OR (from_revision='27' AND to_revision='28') OR (from_revision='28' AND to_revision='29') OR (from_revision='29' AND to_revision='30') OR (from_revision='30' AND to_revision='31') OR (from_revision='31' AND to_revision='32') OR (from_revision='32' AND to_revision='33') OR
  (from_revision='33' AND to_revision='34') OR (from_revision='34' AND to_revision='35') OR (from_revision='35' AND to_revision='36') OR (from_revision='36' AND to_revision='37') OR (from_revision='37' AND to_revision='38') OR (from_revision='38' AND to_revision='39') OR (from_revision='39' AND to_revision='40') OR (from_revision='40' AND to_revision='41') OR (from_revision='41' AND to_revision='42') OR (from_revision='42' AND to_revision='43') OR (from_revision='43' AND to_revision='44') OR (from_revision='44' AND to_revision='45') OR (from_revision='45' AND to_revision='46') OR (from_revision='46' AND to_revision='47') OR (from_revision='47' AND to_revision='48') OR (from_revision='48' AND to_revision='49') OR (from_revision='49' AND to_revision='50') OR (from_revision='50' AND to_revision='51') OR (from_revision='51' AND to_revision='52') OR (from_revision='52' AND to_revision='53') OR (from_revision='53' AND to_revision='54') OR (from_revision='54' AND to_revision='55') OR (from_revision='55' AND to_revision='56') OR (from_revision='56' AND to_revision='57') OR (from_revision='57' AND to_revision='58'))
) STRICT;
INSERT INTO schema_migration_v58 SELECT * FROM schema_migration;
DROP TABLE schema_migration;
ALTER TABLE schema_migration_v58 RENAME TO schema_migration;
CREATE TRIGGER schema_migration_no_update BEFORE UPDATE ON schema_migration BEGIN SELECT RAISE(ABORT,'immutable_migration'); END;
CREATE TRIGGER schema_migration_no_delete BEFORE DELETE ON schema_migration BEGIN SELECT RAISE(ABORT,'immutable_migration'); END;

CREATE TRIGGER schedule_version_parent BEFORE INSERT ON schedule_version
WHEN NOT EXISTS(
 SELECT 1 FROM schedule_identity i JOIN definition_publication p ON p.definition_id=i.definition_id
 WHERE i.schedule_id=NEW.schedule_id AND p.definition_id=NEW.definition_id AND p.definition_version=NEW.definition_version
 AND json_extract(NEW.body_jcs,'$.scope.authority_service_id') IS (SELECT service_id FROM service_state)
 AND json_extract(NEW.body_jcs,'$.scope.database_instance_id') IS (SELECT database_instance_id FROM service_state)
 AND json_extract(NEW.body_jcs,'$.schedule_id') IS NEW.schedule_id
 AND json_extract(NEW.body_jcs,'$.version') IS CAST(CAST(NEW.version AS INTEGER) AS TEXT)
 AND json_extract(NEW.body_jcs,'$.definition_id') IS NEW.definition_id
 AND json_extract(NEW.body_jcs,'$.definition_version') IS NEW.definition_version
 AND json_extract(NEW.body_jcs,'$.definition_artifact_ref') IS json_extract(p.bundle_jcs,'$.result.artifact_ref')
 AND json_type(NEW.body_jcs,'$.items')='array' AND json_array_length(NEW.body_jcs,'$.items')<=256
 AND (
  ((json_extract(NEW.body_jcs,'$.format')='leafseamer.schedule-version/1' AND json_array_length(NEW.body_jcs,'$.items')>0
    OR json_extract(NEW.body_jcs,'$.format')='leafseamer.schedule-version/3') AND json_type(NEW.body_jcs,'$.display_draft_ref') IS NULL
   AND NOT EXISTS(SELECT 1 FROM schedule_version old WHERE old.schedule_id=NEW.schedule_id
    AND json_type(old.body_jcs,'$.display_draft_ref')='object'))
  OR (json_extract(NEW.body_jcs,'$.format') IN ('leafseamer.schedule-version/2','leafseamer.schedule-version/3') AND EXISTS(
   SELECT 1 FROM schedule_display_draft d WHERE d.schedule_id=NEW.schedule_id
    AND d.revision=(SELECT max(revision) FROM schedule_display_draft WHERE schedule_id=NEW.schedule_id)
    AND json_extract(d.body_jcs,'$.definition_id') IS NEW.definition_id
    AND json_extract(NEW.body_jcs,'$.display_draft_ref.scope') IS json_extract(d.body_jcs,'$.scope')
    AND json_extract(NEW.body_jcs,'$.display_draft_ref.id') IS d.schedule_id
    AND json_extract(NEW.body_jcs,'$.display_draft_ref.revision') IS CAST(d.revision AS TEXT)
    AND json_extract(NEW.body_jcs,'$.display_draft_ref.digest') IS d.body_digest
    AND json_extract(NEW.body_jcs,'$.display_row_count') IS json_array_length(d.body_jcs,'$.rows')
    AND NOT EXISTS(SELECT 1 FROM json_each(d.body_jcs,'$.rows') row WHERE json_extract(row.value,'$.mode') IS NOT 'display_only'))))
 AND NOT EXISTS(SELECT 1 FROM json_each(NEW.body_jcs,'$.items') item WHERE NOT EXISTS(
   SELECT 1 FROM schedule_occurrence o WHERE o.schedule_id=NEW.schedule_id
    AND ((json_type(item.value,'$.recurrence_key') IS NULL AND o.item_id IS json_extract(item.value,'$.item_id')
     AND o.one_shot_key IS json_extract(item.value,'$.one_shot_key'))
    OR (json_extract(NEW.body_jcs,'$.format') IS 'leafseamer.schedule-version/3'
     AND o.item_id IS '!'||json_extract(item.value,'$.logical_key_digest') AND o.one_shot_key=''
     AND EXISTS(SELECT 1 FROM schedule_series_identity s WHERE s.schedule_id=NEW.schedule_id
      AND s.item_id IS json_extract(item.value,'$.item_id') AND s.item_id IS json_extract(item.value,'$.recurrence_key.item_id')
      AND s.series_id IS json_extract(item.value,'$.recurrence_key.series_id') AND s.canonical_zone IS json_extract(item.value,'$.canonical_zone'))))
    AND o.occurrence_id IS json_extract(item.value,'$.occurrence_id') AND o.logical_key_digest IS json_extract(item.value,'$.logical_key_digest')))
 AND NEW.version IS printf('%020d',coalesce((SELECT max(CAST(version AS INTEGER)) FROM schedule_version WHERE schedule_id=NEW.schedule_id),0)+1)
)
BEGIN SELECT RAISE(ABORT,'schedule_version_parent'); END;

CREATE TRIGGER schedule_activation_parent BEFORE INSERT ON schedule_activation
WHEN NOT EXISTS (
 SELECT 1 FROM schedule_version v WHERE v.schedule_id=NEW.schedule_id AND v.version=NEW.schedule_version
 AND json_extract(NEW.body_jcs,'$.schedule_version_ref.digest') IS v.body_digest
 AND json_extract(NEW.body_jcs,'$.schedule_version_ref.id') IS NEW.schedule_id
 AND json_extract(NEW.body_jcs,'$.schedule_version_ref.revision') IS CAST(CAST(v.version AS INTEGER) AS TEXT)
 AND json_extract(NEW.body_jcs,'$.schedule_id') IS NEW.schedule_id
 AND json_extract(NEW.body_jcs,'$.revision') IS CAST(CAST(NEW.revision AS INTEGER) AS TEXT)
 AND json_extract(NEW.body_jcs,'$.scope.authority_service_id') IS (SELECT service_id FROM service_state)
 AND json_extract(NEW.body_jcs,'$.scope.database_instance_id') IS (SELECT database_instance_id FROM service_state)
 AND NEW.revision IS printf('%020d',coalesce((SELECT max(CAST(revision AS INTEGER)) FROM schedule_activation WHERE schedule_id=NEW.schedule_id),0)+1)
 AND ((CAST(NEW.revision AS INTEGER)=1 AND json_type(NEW.body_jcs,'$.prior_ref')='null') OR EXISTS (
   SELECT 1 FROM schedule_activation a WHERE a.schedule_id=NEW.schedule_id AND CAST(a.revision AS INTEGER)=CAST(NEW.revision AS INTEGER)-1
   AND json_extract(NEW.body_jcs,'$.prior_ref.id') IS json_extract(a.body_jcs,'$.activation_id')
   AND json_extract(NEW.body_jcs,'$.prior_ref.revision') IS CAST(CAST(a.revision AS INTEGER) AS TEXT)
   AND json_extract(NEW.body_jcs,'$.prior_ref.digest') IS a.body_digest))
)
BEGIN SELECT RAISE(ABORT,'schedule_activation_parent'); END;

CREATE TRIGGER automation_recovery_preview_binding BEFORE INSERT ON automation_recovery_preview
WHEN NOT EXISTS(
 SELECT 1 FROM automation_execution e JOIN automation_execution_head h USING(execution_id)
 JOIN service_state s ON s.singleton=1
 WHERE e.execution_id=NEW.execution_id AND e.run_id=NEW.run_id
 AND json_extract(NEW.body_jcs,'$.format') IS 'leafseamer.recovery-preview/1'
 AND json_extract(NEW.body_jcs,'$.preview_id') IS NEW.preview_id
 AND json_extract(NEW.body_jcs,'$.snapshot.execution_ref.object_id') IS NEW.execution_id
 AND json_extract(NEW.body_jcs,'$.snapshot.execution_ref.digest') IS e.body_digest
 AND json_extract(NEW.body_jcs,'$.snapshot.run_id') IS NEW.run_id
 AND json_extract(NEW.body_jcs,'$.snapshot.scope.authority_service_id') IS s.service_id
 AND json_extract(NEW.body_jcs,'$.snapshot.scope.database_instance_id') IS s.database_instance_id
 AND json_extract(NEW.body_jcs,'$.request_epoch') IS s.request_epoch
 AND json_extract(NEW.body_jcs,'$.window.service_boot_id') IS NEW.service_boot_id
)
BEGIN SELECT RAISE(ABORT,'automation_recovery_preview_binding'); END;

CREATE TRIGGER schedule_version_calendar BEFORE INSERT ON schedule_version
WHEN (json_extract(NEW.body_jcs,'$.calendar_profile_ref.id') IS 'calendar.iana-2026f') IS NOT
 (json_extract(NEW.body_jcs,'$.format') IS 'leafseamer.schedule-version/3' OR EXISTS(SELECT 1 FROM json_each(NEW.body_jcs,'$.items') i WHERE json_type(i.value,'$.time_zone') IS NOT NULL))
 OR EXISTS(SELECT 1 FROM json_each(NEW.body_jcs,'$.items') i WHERE json_type(i.value,'$.time_zone') IS NOT NULL
  AND (json_type(i.value,'$.time_zone') IS NOT 'text' OR json_type(i.value,'$.canonical_zone') IS NOT 'text'
   OR json_type(i.value,'$.resolution_digest') IS NOT 'text'))
BEGIN SELECT RAISE(ABORT,'invalid_schedule_calendar'); END;

CREATE TABLE schedule_generation (
 generation_id TEXT PRIMARY KEY NOT NULL, schedule_id TEXT NOT NULL REFERENCES schedule_identity(schedule_id), version TEXT NOT NULL,
 from_date TEXT NOT NULL, through_date TEXT NOT NULL CHECK(through_date>=from_date), body_jcs TEXT NOT NULL CHECK(json_valid(body_jcs)),
 body_digest TEXT NOT NULL, UNIQUE(schedule_id,version,through_date), UNIQUE(generation_id,schedule_id,version)
) STRICT;
CREATE TRIGGER schedule_generation_parent BEFORE INSERT ON schedule_generation
WHEN NOT EXISTS(SELECT 1 FROM schedule_version v JOIN schedule_activation a ON a.schedule_id=v.schedule_id AND a.schedule_version=v.version
 WHERE v.schedule_id=NEW.schedule_id AND v.version=printf('%020d',CAST(NEW.version AS INTEGER))
 AND a.revision=(SELECT max(revision) FROM schedule_activation WHERE schedule_id=NEW.schedule_id)
 AND json_extract(v.body_jcs,'$.recurrence.coverage.rolling_days') BETWEEN 3 AND 30
 AND json_extract(NEW.body_jcs,'$.activation_ref.digest') IS a.body_digest
 AND json_extract(NEW.body_jcs,'$.schedule_version_ref.digest') IS v.body_digest
 AND json_extract(NEW.body_jcs,'$.calendar_profile_ref') IS json_extract(v.body_jcs,'$.calendar_profile_ref')
 AND json_extract(NEW.body_jcs,'$.generation_id') IS NEW.generation_id
 AND json_extract(NEW.body_jcs,'$.from_date') IS NEW.from_date AND json_extract(NEW.body_jcs,'$.through_date') IS NEW.through_date
 AND NEW.from_date IS date(coalesce((SELECT max(through_date) FROM schedule_generation WHERE schedule_id=NEW.schedule_id AND version=NEW.version),
  json_extract(v.body_jcs,'$.recurrence.coverage.through_date')),'+1 day')
 AND json_extract(NEW.body_jcs,'$.prior_generation_id') IS (SELECT generation_id FROM schedule_generation
  WHERE schedule_id=NEW.schedule_id AND version=NEW.version ORDER BY through_date DESC LIMIT 1))
BEGIN SELECT RAISE(ABORT,'schedule_generation_parent'); END;
CREATE TABLE schedule_generation_item (
 generation_id TEXT NOT NULL, schedule_id TEXT NOT NULL, version TEXT NOT NULL, occurrence_id TEXT NOT NULL REFERENCES schedule_occurrence(occurrence_id),
 body_jcs TEXT NOT NULL CHECK(json_valid(body_jcs)), body_digest TEXT NOT NULL, PRIMARY KEY(schedule_id,version,occurrence_id),
 FOREIGN KEY(generation_id,schedule_id,version) REFERENCES schedule_generation(generation_id,schedule_id,version)
) STRICT;
CREATE TRIGGER schedule_generation_item_parent BEFORE INSERT ON schedule_generation_item
WHEN NOT EXISTS(SELECT 1 FROM schedule_generation g JOIN json_each(g.body_jcs,'$.item_refs') r
 JOIN schedule_occurrence o ON o.occurrence_id=NEW.occurrence_id AND o.schedule_id=NEW.schedule_id
 WHERE g.generation_id=NEW.generation_id AND json_extract(g.body_jcs,'$.state')='generated' AND json_extract(r.value,'$.id') IS NEW.occurrence_id
 AND json_extract(r.value,'$.digest') IS NEW.body_digest AND json_extract(NEW.body_jcs,'$.occurrence_id') IS NEW.occurrence_id
 AND json_extract(NEW.body_jcs,'$.generation_id') IS NEW.generation_id AND json_extract(NEW.body_jcs,'$.logical_key_digest') IS o.logical_key_digest)
BEGIN SELECT RAISE(ABORT,'schedule_generation_item_parent'); END;
CREATE TABLE schedule_generation_pending(
 schedule_id TEXT NOT NULL, version TEXT NOT NULL, occurrence_id TEXT NOT NULL, PRIMARY KEY(schedule_id,version,occurrence_id),
 FOREIGN KEY(schedule_id,version,occurrence_id) REFERENCES schedule_generation_item(schedule_id,version,occurrence_id)
) STRICT;
CREATE INDEX schedule_pending_occurrence ON schedule_generation_pending(occurrence_id);
CREATE TRIGGER schedule_generation_pending_insert AFTER INSERT ON schedule_generation_item
WHEN NOT EXISTS(SELECT 1 FROM schedule_occurrence_stop WHERE occurrence_id=NEW.occurrence_id)
 AND NOT EXISTS(SELECT 1 FROM schedule_execution_admission WHERE occurrence_id=NEW.occurrence_id)
BEGIN INSERT INTO schedule_generation_pending VALUES(NEW.schedule_id,NEW.version,NEW.occurrence_id); END;
CREATE TRIGGER schedule_generation_pending_stop AFTER INSERT ON schedule_occurrence_stop
BEGIN DELETE FROM schedule_generation_pending WHERE occurrence_id=NEW.occurrence_id; END;
CREATE TRIGGER schedule_generation_pending_admitted AFTER INSERT ON schedule_execution_admission
BEGIN DELETE FROM schedule_generation_pending WHERE occurrence_id=NEW.occurrence_id; END;
CREATE TABLE schedule_generation_missed(
 generation_id TEXT NOT NULL REFERENCES schedule_generation(generation_id),schedule_id TEXT NOT NULL,item_id TEXT NOT NULL,series_id TEXT NOT NULL,
 slot_id TEXT NOT NULL,from_date TEXT NOT NULL,through_date TEXT NOT NULL,
 PRIMARY KEY(schedule_id,item_id,series_id,slot_id,from_date,generation_id)
) STRICT;
CREATE TRIGGER schedule_generation_missed_parent BEFORE INSERT ON schedule_generation_missed
WHEN NOT EXISTS(SELECT 1 FROM schedule_generation g JOIN schedule_version v ON v.schedule_id=g.schedule_id AND v.version=printf('%020d',CAST(g.version AS INTEGER))
 JOIN json_each(v.body_jcs,'$.recurrence.rules') r JOIN json_each(r.value,'$.slots') slot
 WHERE g.generation_id=NEW.generation_id AND g.schedule_id=NEW.schedule_id AND json_extract(g.body_jcs,'$.state')='missed_range'
 AND g.from_date=NEW.from_date AND g.through_date=NEW.through_date AND json_extract(r.value,'$.item_id')=NEW.item_id
 AND json_extract(r.value,'$.series_id')=NEW.series_id AND json_extract(slot.value,'$.slot_id')=NEW.slot_id)
BEGIN SELECT RAISE(ABORT,'schedule_generation_missed_parent'); END;
CREATE TRIGGER schedule_generation_no_update BEFORE UPDATE ON schedule_generation BEGIN SELECT RAISE(ABORT,'immutable_schedule_generation'); END;
CREATE TRIGGER schedule_generation_no_delete BEFORE DELETE ON schedule_generation BEGIN SELECT RAISE(ABORT,'immutable_schedule_generation'); END;
CREATE TRIGGER schedule_generation_item_no_update BEFORE UPDATE ON schedule_generation_item BEGIN SELECT RAISE(ABORT,'immutable_schedule_generation_item'); END;
CREATE TRIGGER schedule_generation_item_no_delete BEFORE DELETE ON schedule_generation_item BEGIN SELECT RAISE(ABORT,'immutable_schedule_generation_item'); END;
CREATE TRIGGER schedule_generation_missed_no_update BEFORE UPDATE ON schedule_generation_missed BEGIN SELECT RAISE(ABORT,'immutable_schedule_generation_missed'); END;
CREATE TRIGGER schedule_generation_missed_no_delete BEFORE DELETE ON schedule_generation_missed BEGIN SELECT RAISE(ABORT,'immutable_schedule_generation_missed'); END;
DROP TRIGGER schedule_execution_admission_binding;
CREATE TRIGGER schedule_execution_admission_binding BEFORE INSERT ON schedule_execution_admission
WHEN NOT EXISTS(
 SELECT 1 FROM automation_execution e JOIN automation_execution_head h USING(execution_id)
 JOIN automation_run_approval_head r ON r.run_id=e.run_id
 JOIN automation_run_approval_state approval ON approval.approval_id=r.approval_id
 JOIN schedule_activation a ON a.schedule_id=NEW.schedule_id AND a.revision=NEW.activation_revision
 JOIN schedule_version v ON v.schedule_id=a.schedule_id AND v.version=a.schedule_version AND v.definition_id=h.definition_id
 JOIN schedule_occurrence o ON o.occurrence_id=NEW.occurrence_id AND o.schedule_id=v.schedule_id
 JOIN schedule_occurrence_clock c ON c.occurrence_id=o.occurrence_id AND c.schedule_id=a.schedule_id AND c.activation_revision=a.revision
 JOIN automation_execution_step_plan p ON p.execution_id=e.execution_id AND p.step_id=json_extract(NEW.body_jcs,'$.first_step_id')
 LEFT JOIN schedule_generation_item gi ON gi.schedule_id=v.schedule_id AND gi.version=CAST(CAST(v.version AS INTEGER) AS TEXT) AND gi.occurrence_id=o.occurrence_id
 JOIN json_each(CASE WHEN gi.occurrence_id IS NULL THEN json_extract(v.body_jcs,'$.items') ELSE json_array(json(gi.body_jcs)) END) item ON json_extract(item.value,'$.occurrence_id') IS o.occurrence_id
 JOIN json_each(item.value,'$.step_windows') w ON json_extract(w.value,'$.step_id') IS p.step_id
 WHERE e.execution_id=NEW.execution_id AND e.occurrence_id=o.occurrence_id
  AND e.run_id IS json_extract(NEW.body_jcs,'$.run_id') AND approval.state='active'
  AND r.run_revision IS json_extract(e.body_jcs,'$.run_revision')
  AND json_extract(NEW.body_jcs,'$.scope') IS json_extract(e.body_jcs,'$.scope')
  AND json_extract(e.body_jcs,'$.admission_ref.digest') IS NEW.body_digest
  AND json_extract(NEW.body_jcs,'$.logical_key_digest') IS o.logical_key_digest
  AND json_extract(NEW.body_jcs,'$.activation_ref.id') IS json_extract(a.body_jcs,'$.activation_id')
  AND json_extract(NEW.body_jcs,'$.activation_ref.digest') IS a.body_digest
  AND json_extract(NEW.body_jcs,'$.activation_ref.revision') IS CAST(CAST(a.revision AS INTEGER) AS TEXT)
  AND json_extract(NEW.body_jcs,'$.schedule_version_ref') IS json_extract(a.body_jcs,'$.schedule_version_ref')
  AND json_extract(NEW.body_jcs,'$.artifact_ref') IS json_extract(v.body_jcs,'$.definition_artifact_ref')
  AND json_extract(NEW.body_jcs,'$.artifact_ref') IS json_extract(e.body_jcs,'$.artifact_ref')
  AND json_extract(NEW.body_jcs,'$.boundary_ref.digest') IS c.body_digest AND c.fault=0
  AND json_extract(NEW.body_jcs,'$.boundary_ref.id') IS json_extract(c.body_jcs,'$.boundary_id')
  AND json_extract(NEW.body_jcs,'$.step_window_ref') IS json_extract(c.body_jcs,'$.step_window_ref')
  AND json_extract(NEW.body_jcs,'$.step_window_ref.id') IS json_extract(w.value,'$.step_window_id')
  AND json_extract(NEW.body_jcs,'$.step_window_ref.digest') IS json_extract(w.value,'$.step_window_digest')
  AND json_extract(NEW.body_jcs,'$.clock.domain') IS json_extract(c.body_jcs,'$.domain')
  AND json_type(NEW.body_jcs,'$.clock.tick_ns')='text'
  AND length(json_extract(NEW.body_jcs,'$.clock.tick_ns')) BETWEEN 1 AND 20
  AND json_extract(NEW.body_jcs,'$.clock.tick_ns') NOT GLOB '*[^0-9]*'
  AND substr('00000000000000000000'||json_extract(NEW.body_jcs,'$.clock.tick_ns'),-20)>=max(c.window_enter_tick,c.observed_tick)
  AND substr('00000000000000000000'||json_extract(NEW.body_jcs,'$.clock.tick_ns'),-20)<c.qualified_before_tick
  AND json_extract(NEW.body_jcs,'$.service_boot_id') IS json_extract(c.body_jcs,'$.service_boot_id')
  AND json_extract(NEW.body_jcs,'$.service_boot_id') IS json_extract(e.body_jcs,'$.service_boot_id')
  AND json_extract(p.body_jcs,'$.dependencies') IS '[]'
  AND json_extract(p.body_jcs,'$.payload.binding.action_binding_ref.id') IS json_extract(w.value,'$.action_binding_id')
  AND NOT EXISTS(SELECT 1 FROM schedule_activation newer WHERE newer.schedule_id=a.schedule_id AND newer.revision>a.revision)
  AND NOT EXISTS(SELECT 1 FROM schedule_occurrence_stop stop WHERE stop.occurrence_id=o.occurrence_id)
)
BEGIN SELECT RAISE(ABORT,'schedule_execution_admission_binding'); END;
