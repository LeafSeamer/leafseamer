import assert from 'node:assert/strict';
import {spawnSync} from 'node:child_process';
import {createHash} from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import test from 'node:test';

const bin = process.env.LEAFSEAMER_TEST_POSTGRES_BIN;
const cli = fileURLToPath(new URL('../dist/cli.mjs', import.meta.url));

test('PostgreSQL 展示排期采集只交付完整、有唯一主键的只读快照', {
  skip: !bin || process.platform !== 'linux', timeout: 90000,
}, t => {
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
  sql("INSERT INTO public.fixture_rows VALUES ('a','重复','10:00')");
  failure('schedule_capture_duplicate_key');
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
  failure('schedule_capture_unavailable');
  sql('REVOKE SELECT ON leafseamer_export.schedule_display FROM schedule_reader');
  failure('schedule_capture_unavailable');
});
