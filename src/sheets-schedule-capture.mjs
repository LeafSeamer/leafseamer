import {createHash} from 'node:crypto';
import path from 'node:path';
import {ScheduleCaptureError} from './postgres-schedule-capture.mjs';
import {readLocalFile} from './trusted-pairing-profile.mjs';

const maxBytes=8*1024*1024;
const sha=bytes=>createHash('sha256').update(bytes).digest('hex');
const reject=code=>{throw new ScheduleCaptureError(code);};
const header=['source_record_key','title','display_time'];

export function validSheetSource(source){
 if(typeof source.spreadsheet_id!=='string'||!/^[a-zA-Z0-9_-]{1,256}$(?![\s\S])/.test(source.spreadsheet_id)||
  typeof source.sheet_name!=='string'||!source.sheet_name.length||source.sheet_name.length>100||/[\x00-\x1f]/.test(source.sheet_name)||
  !Number.isInteger(source.last_row)||source.last_row<2||source.last_row>10001||
  typeof source.timezone!=='string'||!source.timezone.length||typeof source.token_file!=='string'||!path.isAbsolute(source.token_file))return false;
 try{new Intl.DateTimeFormat('en',{timeZone:source.timezone});return true;}catch{return false;}
}

function parseRows(table,lastRow){
 const values=table.values;
 if(!Array.isArray(values)||!Array.isArray(values[0])||values[0].length!==3||
  !header.every(key=>values[0].includes(key)))reject('schedule_capture_header');
 if(values.length>lastRow)reject('schedule_capture_rows');
 const [keyIndex,titleIndex,timeIndex]=header.map(key=>values[0].indexOf(key)),keys=new Set();
 return values.slice(1).map((cells,i)=>{
  if(!Array.isArray(cells)||cells.length>3||typeof cells[keyIndex]!=='string'||!cells[keyIndex].length||
   typeof cells[titleIndex]!=='string'||(cells[timeIndex]!==undefined&&typeof cells[timeIndex]!=='string')){
   reject('schedule_capture_row_'+(i+2));
  }
  const key=cells[keyIndex];
  if(keys.has(key))reject('schedule_capture_duplicate_key_'+(i+2));
  keys.add(key);
  return {source_record_key:key,title:cells[titleIndex],display_time:cells[timeIndex]??null};
 });
}

export async function captureSheetsSchedule(source,signal){
 let token;
 try{token=new TextDecoder('utf-8',{fatal:true}).decode(readLocalFile(source.token_file,16384)).trim();}
 catch{reject('schedule_capture_credential');}
 if(!/^[A-Za-z0-9._~+/-]+=*$/.test(token))reject('schedule_capture_credential');
 const cells='A1:C'+source.last_row;
 const quoted="'"+source.sheet_name.replaceAll("'","''")+"'!"+cells;
 const url=new URL('https://sheets.googleapis.com/v4/spreadsheets/'+source.spreadsheet_id+'/values:batchGet');
 url.search=new URLSearchParams({ranges:quoted,majorDimension:'ROWS',valueRenderOption:'UNFORMATTED_VALUE',
  dateTimeRenderOption:'SERIAL_NUMBER'}).toString();
 const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),10000);
 let raw;
 try{
  const response=await fetch(url,{headers:{Authorization:'Bearer '+token},redirect:'error',signal:signal?AbortSignal.any([controller.signal,signal]):controller.signal});
  if(response.status!==200||!response.body)reject('schedule_capture_unavailable');
  const chunks=[];let size=0;
  for await(const bytes of response.body){
   size+=bytes.length;if(size>maxBytes)reject('schedule_capture_size');chunks.push(bytes);
  }
  raw=Buffer.concat(chunks,size);
 }catch(error){if(error instanceof ScheduleCaptureError)throw error;reject('schedule_capture_unavailable');}
 finally{clearTimeout(timer);controller.abort();}
 let payload;
 try{payload=JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(raw));}
 catch{reject('schedule_capture_incomplete');}
 const table=payload?.valueRanges?.[0];
 if(payload?.spreadsheetId!==source.spreadsheet_id||!Array.isArray(payload.valueRanges)||payload.valueRanges.length!==1||
  table?.majorDimension!=='ROWS'||(table.range!==quoted&&table.range!==source.sheet_name+'!'+cells))reject('schedule_capture_incomplete');
 const rows=parseRows(table,source.last_row),bytes=Buffer.from(JSON.stringify(rows));
 if(bytes.length>maxBytes)reject('schedule_capture_size');
 return {format:'leafseamer.sheets-display-capture/1',coherence:'single_response',row_count:rows.length,rows_sha256:sha(bytes),
  response_sha256:sha(raw),response_base64:raw.toString('base64'),rows};
}
