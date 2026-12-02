import assert from 'node:assert/strict';
import test from 'node:test';
import {openNamedCalendar} from '../dist/schedule-calendar.mjs';
import {generateRecurrences} from '../dist/schedule-recurrence.mjs';

const calendar=openNamedCalendar();
const options={scope:{authority_service_id:'service',database_instance_id:'db'},schedule_id:'schedule',definition_id:'definition',calendar,base:null};
const rule={item_id:'show',series_id:'series',anchor_date:'2027-01-01',end_date:null,pattern:{frequency:'daily'},interval:1,
 slots:[{slot_id:'first',local_time:'01:30:00.000'}],overlap:'earlier',time_zone:'America/New_York',exception_dates:[],
 steps:[{step_id:'a',role:'on_air',start_offset_ms:0,latest_start_offset_ms:2000}]};
const generate=(from_date,through_date,changes)=>generateRecurrences({...options,coverage:{from_date,through_date},rules:[{...rule,...changes}]}).body;
const dates=preview=>preview.entries.map(e=>e.key.original_local_date);

test('按锚点和 ISO 周计算间隔，月末、闰日及末星期几使用本地日历',()=>{
 assert.deepEqual(dates(generate('2027-01-01','2027-01-18',{interval:2,pattern:{frequency:'weekly',weekdays:[1,5]}})),['2027-01-01','2027-01-11','2027-01-15']);
 assert.deepEqual(dates(generate('2027-01-01','2027-04-30',{pattern:{frequency:'monthly',day:31}})),['2027-01-31','2027-03-31']);
 assert.deepEqual(dates(generate('2027-01-01','2027-02-28',{pattern:{frequency:'monthly',ordinal:-1,weekday:1}})),['2027-01-25','2027-02-22']);
 assert.deepEqual(dates(generate('2028-01-01','2028-12-31',{pattern:{frequency:'yearly',month:2,day:29}})),['2028-02-29']);
 assert.deepEqual(dates(generate('2027-01-01','2027-12-31',{pattern:{frequency:'yearly',month:2,day:29}})),[]);
 assert.deepEqual(dates(generate('2027-01-01','2027-01-15',{interval:3,end_date:'2027-01-07'})),['2027-01-01','2027-01-04','2027-01-07']);
});

test('重复时段必须明确选取偏移，同一 UTC 的不同 slot 完整列出',()=>{
 const date='2027-11-07',early=generate(date,date,{}),late=generate(date,date,{overlap:'later'});
 assert.equal(early.entries[0].nominal_utc,'2027-11-07T05:30:00.000Z');
 assert.equal(late.entries[0].nominal_utc,'2027-11-07T06:30:00.000Z');
 assert.deepEqual(early.entries[0].key,late.entries[0].key);
 const pair=generate(date,date,{slots:[...rule.slots,{...rule.slots[0],slot_id:'second'}]});
 assert.deepEqual(pair.collisions,[{nominal_utc:early.entries[0].nominal_utc,logical_keys:pair.entries.map(e=>e.logical_key_digest)}]);
 assert.notEqual(pair.entries[0].logical_key_digest,pair.entries[1].logical_key_digest);
 assert.throws(()=>generate(date,date,{overlap:null}));
 assert.throws(()=>generate(date,date,{slots:[...rule.slots,...rule.slots]}));
});

test('拒绝超限覆盖与重复场次，不截断返回；无匹配日期仍验证时区和时刻',()=>{
 assert.throws(()=>generate('2027-01-01','2028-01-02',{}),{code:'schedule_recurrence_horizon'});
 assert.throws(()=>generate('2027-01-01','2027-12-31',{}),{code:'schedule_capacity'});
 assert.throws(()=>generate('2027-02-01','2027-02-28',{pattern:{frequency:'monthly',day:31},time_zone:'SYSTEM'}));
 assert.throws(()=>generate('2027-02-01','2027-02-28',{pattern:{frequency:'monthly',day:31},slots:[{slot_id:'a',local_time:'24:25:00.000'}]}));
});
