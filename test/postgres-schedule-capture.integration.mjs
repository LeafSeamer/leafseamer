import assert from 'node:assert/strict';
import {spawn,spawnSync} from 'node:child_process';
import {createHash,randomUUID} from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import test from 'node:test';
import {once} from 'node:events';
import {createInterface} from 'node:readline';
import {setTimeout as delay} from 'node:timers/promises';

const bin = process.env.LEAFSEAMER_TEST_POSTGRES_BIN;
const cli = fileURLToPath(new URL('../dist/cli.mjs', import.meta.url));

test('安装包从 PostgreSQL 采集展示排期，经 HTTPS 审阅和应用草稿，并保留失败及中断状态', {
  skip: !bin || process.platform !== 'linux', timeout: 90000,
}, async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'leafseamer-pg-'));
  const data = path.join(root, 'db'), serviceFile = path.join(root, 'services.conf');
  const psql = path.join(bin, 'psql');
  function pg(name, args) {
    const result = spawnSync(path.join(bin, name), args, {encoding:'utf8', timeout:30000});
    assert.equal(result.status, 0, result.stderr);
    return result.stdout;
  }
  let started = false;
  t.after(() => {
    try { if (started) pg('pg_ctl', ['-D', data, '-m', 'immediate', '-w', 'stop']); }
    finally { fs.rmSync(root, {recursive:true, force:true}); }
  });
  pg('initdb', ['-D', data, '-U', 'fixture_admin', '--no-locale', '-E', 'UTF8', '--auth-local=trust']);
  fs.appendFileSync(path.join(data, 'postgresql.conf'), `\nlisten_addresses=''\nunix_socket_directories='${root.replaceAll("'", "''")}'\n`);
  pg('pg_ctl', ['-D', data, '-l', path.join(root,'server.log'), '-w', 'start']);
  started = true;
  const sql = statement => pg('psql', ['-Xqw', '-h', root, '-U', 'fixture_admin', '-d', 'postgres', '-v', 'ON_ERROR_STOP=1', '-c', statement]);
  sql(`CREATE ROLE schedule_reader LOGIN;
    CREATE SCHEMA leafseamer_export;
    CREATE TABLE public.fixture_rows (source_record_key text, title text, display_time text);
    CREATE VIEW leafseamer_export.schedule_display AS SELECT * FROM public.fixture_rows;
    GRANT USAGE ON SCHEMA leafseamer_export TO schedule_reader;
    GRANT SELECT ON leafseamer_export.schedule_display TO schedule_reader`);
  fs.writeFileSync(serviceFile, `[schedule]\nhost=${root}\ndbname=postgres\nuser=schedule_reader\n`, {mode:0o600});
  const capture = () => spawnSync(process.execPath, [cli,'capture-postgres-schedule','--psql',psql,
    '--service-file',serviceFile,'--service','schedule'], {encoding:'utf8',timeout:15000,maxBuffer:10000000});
  function success() {
    const r = capture();
    assert.equal(r.status, 0, r.stderr);
    const result = JSON.parse(r.stdout);
    assert.equal(result.coherence,'transaction_snapshot');
    assert.equal(result.rows.length,result.row_count);
    assert.equal(createHash('sha256').update(JSON.stringify(result.rows)).digest('hex'),result.rows_sha256);
    return result;
  }
  function failure(code) {
    const r = capture();
    assert.equal(r.status,1);
    assert.equal(r.stdout,'');
    assert.deepEqual(JSON.parse(r.stderr),{error:code});
  }
  assert.deepEqual(success().rows,[]);
  sql("INSERT INTO public.fixture_rows VALUES ('b','第二场',NULL), ('a',E'开场\n字幕','09:30')");
  const first = success();
  assert.deepEqual(first.rows,[{source_record_key:'a',title:'开场\n字幕',display_time:'09:30'},
    {source_record_key:'b',title:'第二场',display_time:null}]);
  assert.deepEqual(success(),first);
  const directory = path.join(root,'seamer'), profileFile = path.join(root,'profile.json');
  function installed(args,status=0) {
    const result = spawnSync(process.execPath,[cli,...args,'--data-dir',directory],{encoding:'utf8',timeout:30000});
    assert.equal(result.status,status,result.stderr || result.stdout);
    return JSON.parse(result.stdout || result.stderr);
  }
  const identity = installed(['init-storage']);
  installed(['migrate-storage','--to-revision','48']);
  const importId = randomUUID();
  const runImport = (id,status=0) => installed(['import-postgres-schedule','--import-id',id,'--source-profile',profileFile],status);
  const getImport = id => installed(['get-schedule-import','--import-id',id]);
  assert.equal(runImport(importId,1).error,'schedule_import_migration_required');
  const migrated = installed(['migrate-storage','--to-revision','49']);
  for (const field of ['service_id','database_instance_id','request_epoch']) assert.equal(migrated[field],identity[field]);
  const source = {format:'leafseamer.postgres-display-source/1',source_id:randomUUID(),revision:1,
    seamer_id:identity.service_id,database_instance_id:identity.database_instance_id,psql,service_file:serviceFile,service:'schedule'};
  const update = patch => fs.writeFileSync(profileFile,JSON.stringify({...source,...patch}),{mode:0o600});
  update({database_instance_id:randomUUID()});
  assert.equal(runImport(importId,1).error,'schedule_import_profile');
  update({});
  const imported = runImport(importId);
  assert.equal(imported.state,'validated');
  assert.deepEqual(imported.capture,first);
  assert.equal(imported.source_ref.id,source.source_id);
  assert.equal(imported.source_ref.revision,'1');
  assert.deepEqual(imported.snapshot_ref.scope,imported.scope);
  assert.equal(imported.snapshot_ref.id,importId);
  assert.equal(imported.source.mode,'display_only');
  assert.ok(!JSON.stringify(imported).includes(serviceFile));
  assert.equal(imported.capture_sha256,createHash('sha256').update(JSON.stringify(first)).digest('hex'));
  assert.deepEqual(getImport(importId),imported);
  sql("INSERT INTO public.fixture_rows VALUES ('a','重复','10:00')");
  failure('schedule_capture_duplicate_key');
  assert.deepEqual(runImport(importId),imported);
  const failedId = randomUUID(), failed = runImport(failedId,1);
  assert.equal(failed.state,'failed');
  assert.equal(failed.reason,'schedule_capture_duplicate_key');
  assert.equal(failed.capture,null);
  assert.deepEqual(getImport(failedId),failed);
  update({source_id:randomUUID()});
  assert.equal(runImport(importId,1).error,'schedule_import_id_conflict');
  update({});
  fs.appendFileSync(serviceFile,'\n# next configuration\n');
  assert.equal(runImport(randomUUID(),1).error,'schedule_import_source_conflict');
  update({revision:2});
  sql('TRUNCATE public.fixture_rows');
  const empty = runImport(randomUUID());
  assert.equal(empty.state,'validated');
  assert.deepEqual(empty.capture.rows,[]);
  update({});
  assert.equal(runImport(randomUUID(),1).error,'schedule_import_source_revision');
  assert.deepEqual(runImport(failedId,1),failed);
  assert.deepEqual(getImport(importId),imported);
  assert.ok(!fs.readdirSync(directory).some(name=>name.endsWith('.conf')));
  installed(['migrate-storage','--to-revision','57']);
  assert.deepEqual(getImport(importId),imported);
  sql("INSERT INTO public.fixture_rows VALUES ('a','新版','14:00'),('c','新场',NULL)");
  update({revision:2});
  const changedCapture=runImport(randomUUID());
  update({source_id:randomUUID()});
  const pollFile=path.join(root,'poll.json'),unavailable=path.join(root,'unavailable.json');
  fs.writeFileSync(unavailable,JSON.stringify({...source,source_id:randomUUID(),service_file:path.join(root,'missing.conf')}));
  fs.writeFileSync(pollFile,JSON.stringify({format:'leafseamer.schedule-polling/1',seamer_id:identity.service_id,
    database_instance_id:identity.database_instance_id,interval_seconds:60,
    sources:[{provider:'postgres',profile_file:unavailable},{provider:'postgres',profile_file:profileFile}]}));
  const polling=spawn(process.execPath,[cli,'start','--data-dir',directory,'--schedule-poll-profile',pollFile],
    {stdio:['ignore','pipe','pipe'],timeout:20000});
  const stopped=once(polling,'close'),lines=createInterface({input:polling.stdout})[Symbol.asyncIterator]();
  let importedByService;
  try{
    assert.equal(JSON.parse((await lines.next()).value).event,'listening');
    assert.equal(JSON.parse((await lines.next()).value).reason,'schedule_import_service_file');
    importedByService=JSON.parse((await lines.next()).value);
    assert.equal(importedByService.state,'validated');
  }finally{polling.kill();await stopped;}
  const foreignCapture=getImport(importedByService.import_id);
  assert.deepEqual(foreignCapture.snapshot_ref,importedByService.snapshot_ref);
  const cancelled=await (await import('./display-import-review.mjs')).reviewImportedRows(directory,identity,{
    first:imported,empty,changed:changedCapture,foreign:foreignCapture,async exerciseCancellation(check){
      sql("CREATE OR REPLACE VIEW leafseamer_export.schedule_display AS SELECT r.* FROM public.fixture_rows r CROSS JOIN pg_sleep(7)");
      try{
        await check(pollFile,async ()=>{
          for(let i=0;i<60;i++){
            await delay(50);
            if(sql("SELECT count(*) FROM pg_stat_activity WHERE usename='schedule_reader' AND wait_event='PgSleep'").includes(' 1\n'))return;
          }
          assert.fail('未观察到 PostgreSQL 采集');
        });
      }finally{sql("CREATE OR REPLACE VIEW leafseamer_export.schedule_display AS SELECT * FROM public.fixture_rows");}
    }});
  assert.deepEqual(getImport(cancelled.import_id),{...cancelled,capture:null});
  sql("TRUNCATE public.fixture_rows; INSERT INTO public.fixture_rows VALUES (NULL,'无主键',NULL)");
  failure('schedule_capture_row');
  sql("TRUNCATE public.fixture_rows; INSERT INTO public.fixture_rows SELECT i::text,'场次',NULL FROM generate_series(1,10001) i");
  failure('schedule_capture_rows');
  sql("TRUNCATE public.fixture_rows; INSERT INTO public.fixture_rows VALUES ('a',repeat('x',8388600),NULL)");
  failure('schedule_capture_size');
  sql(`CREATE OR REPLACE VIEW leafseamer_export.schedule_display AS SELECT 'key'::text AS source_record_key,
    current_setting('transaction_read_only') AS title, current_setting('transaction_isolation') AS display_time`);
  assert.deepEqual(success().rows,[{source_record_key:'key',title:'on',display_time:'repeatable read'}]);
  sql(`CREATE OR REPLACE VIEW leafseamer_export.schedule_display AS SELECT 'key'::text AS source_record_key,
    '延迟'::text AS title, NULL::text AS display_time FROM pg_sleep(15)`);
  update({revision:2});
  const interruptedId = randomUUID();
  const child = spawn(process.execPath,[cli,'import-postgres-schedule','--data-dir',directory,
    '--source-profile',profileFile,'--import-id',interruptedId],{stdio:'ignore'});
  const exited = once(child,'exit');
  try {
    let active = false;
    for (let attempt=0;attempt<80 && !active;attempt++) {
      await delay(50);
      active = sql("SELECT count(*) FROM pg_stat_activity WHERE usename='schedule_reader' AND wait_event='PgSleep'").includes(' 1\n');
    }
    assert.ok(active,'读取角色已进入数据库查询');
    assert.equal(getImportWhileBusy().error,'database_in_use');
  } finally {
    child.kill('SIGKILL');
    await exited;
  }
  function getImportWhileBusy() {
    return installed(['get-schedule-import','--import-id',interruptedId],1);
  }
  const interrupted = getImport(interruptedId);
  assert.equal(interrupted.reason,'schedule_import_interrupted');
  assert.equal(interrupted.snapshot_ref,null);
  assert.deepEqual(runImport(interruptedId,1),interrupted);
  assert.ok(!fs.readdirSync(directory).some(name=>name.endsWith('.conf')));
  failure('schedule_capture_unavailable');
  sql('REVOKE SELECT ON leafseamer_export.schedule_display FROM schedule_reader');
  failure('schedule_capture_unavailable');
});
