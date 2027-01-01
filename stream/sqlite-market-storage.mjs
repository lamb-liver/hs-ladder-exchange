import {createRequire} from "node:module";
import {openSync,closeSync} from "node:fs";
import {resolve} from "node:path";
import {validateLedger} from "./migration.mjs";
import {validateRegionState} from "./regions.mjs";
import {assertSqliteStorage,SQLITE_FILE,INVERSE_FILE,REGIONS_FILE,isLedgerFile} from "./storage-layout.mjs";

const require=createRequire(import.meta.url);
const applicationId=0x4e414749,version=1;
function native(){
 try{return require("node:sqlite").DatabaseSync}
 catch(e){throw Error("SQLite 模式需要支援 node:sqlite 的 Node.js（22.13+ 或新版）；JSON 模式不受影響。",{cause:e})}
}
// Stable identities for normal domain rows; include occurrence for duplicate
// legacy array keys. Unknown fields remain lossless JSON payloads.
const keyFor=(...values)=>JSON.stringify(values),tuple=(...values)=>values;
const collections={
 ledger:{events:["ledger_events","object"],switches:["ledger_switches","array",v=>tuple(v?.id)],
  sentimentResets:["ledger_resets","array",v=>tuple(v?.id)],sentimentConfirmations:["ledger_confirmations","array",v=>tuple(v?.id)],
  rewardUnits:["ledger_reward_units","object"],rewardProducts:["ledger_reward_products","object"],
  importedRewards:["ledger_imports","array",v=>tuple(v)]},
 inverse:{points:["inverse_points","array",v=>tuple(v?.t)],dailyBars:["inverse_daily_bars","array",v=>tuple(v?.season,v?.side,v?.seriesId,v?.t)]},
 regions:{trackers:["region_trackers","object"]}
};
const tables=Object.values(collections).flatMap(Object.values).map(([table])=>table);
const schema=`
 CREATE TABLE documents(doc TEXT PRIMARY KEY CHECK(doc IN ('ledger','inverse','regions'))) STRICT, WITHOUT ROWID;
 CREATE TABLE doc_fields(doc TEXT NOT NULL REFERENCES documents(doc) ON DELETE CASCADE,field TEXT NOT NULL,ord INTEGER NOT NULL,
  shape TEXT NOT NULL CHECK(shape IN ('json','array','object')),payload TEXT,PRIMARY KEY(doc,field)) STRICT, WITHOUT ROWID;
 CREATE INDEX doc_fields_order ON doc_fields(doc,ord);
 ${tables.map(table=>`CREATE TABLE ${table}(key TEXT PRIMARY KEY,ord INTEGER NOT NULL,payload TEXT NOT NULL CHECK(json_valid(payload))) STRICT, WITHOUT ROWID;
 CREATE INDEX ${table}_order ON ${table}(ord);`).join("\n")}
 CREATE INDEX ledger_events_uid ON ledger_events(json_extract(payload,'$.uid'));
 CREATE INDEX ledger_events_state ON ledger_events(json_extract(payload,'$.state'));
 CREATE INDEX ledger_switches_uid ON ledger_switches(json_extract(payload,'$.uid'));
 CREATE INDEX ledger_switches_at ON ledger_switches(json_extract(payload,'$.at'));
 CREATE INDEX inverse_points_time ON inverse_points(json_extract(payload,'$.t'));
 CREATE INDEX inverse_daily_bars_time ON inverse_daily_bars(json_extract(payload,'$.t'));
`;
const docFor=name=>isLedgerFile(name)?"ledger":name===INVERSE_FILE?"inverse":name===REGIONS_FILE?"regions":null;
export function validateDocument(doc,value){
 if(doc==="ledger")validateLedger(value);
 else if(doc==="inverse"){if(value?.version!==1||!Array.isArray(value.points))throw Error("反1行情紀錄異常，停止以免覆寫。")}
 else if(doc==="regions")validateRegionState(value);
 else throw Error("unknown document");
}
const has=(o,k)=>Object.hasOwn(o,k);
function collectionRows(value,shape,identity){
 if(shape==="object")return Object.entries(value).map(([key,item])=>({key,payload:JSON.stringify(item)}));
 const occurrences=new Map();
 return value.map(item=>{
  const base=keyFor(...identity(item)),count=occurrences.get(base)??0;occurrences.set(base,count+1);
  return {key:keyFor(base,count),payload:JSON.stringify(item)};
 });
}
function compatibleShape(value,shape){return shape==="array"?Array.isArray(value):value!==null&&typeof value==="object"&&!Array.isArray(value)}
export function initializeSqliteFile(dir){
 const path=resolve(dir,SQLITE_FILE),DatabaseSync=native();
 // Explicit initialization only; exclusive file creation avoids replacing a prior DB.
 const fd=openSync(path,"wx",0o600);closeSync(fd);
 const db=new DatabaseSync(path);
 try{
  db.exec(`PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; BEGIN IMMEDIATE; ${schema} PRAGMA application_id=${applicationId}; PRAGMA user_version=${version}; COMMIT;`);
 }finally{db.close()}
}
export function openSqliteMarketStorage(dir,{fault=()=>{},readOnly=false}={}){
 assertSqliteStorage(dir);
 const path=resolve(dir,SQLITE_FILE),DatabaseSync=native(),db=new DatabaseSync(path,{readOnly});
 let failed=false,closed=false,lastChanges={};
 try{
  db.exec("PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON;");
  if(db.prepare("PRAGMA journal_mode").get().journal_mode!=="delete")throw Error("SQLite 資料庫不是 DELETE rollback journal 模式；停止避免不安全使用。");
  if(db.prepare("PRAGMA application_id").get().application_id!==applicationId||db.prepare("PRAGMA user_version").get().user_version!==version)throw Error("未知 SQLite 行情資料庫格式；停止避免覆寫。");
  if(!readOnly)db.exec("PRAGMA synchronous=FULL;");
  if(db.prepare("PRAGMA quick_check").all().some(r=>r.quick_check!=="ok"))throw Error("SQLite 行情資料庫檢查失敗；請保留備份。");
 }catch(e){db.close();throw e}
 const statements=new Map(),stmt=sql=>{if(!statements.has(sql))statements.set(sql,db.prepare(sql));return statements.get(sql)};
 const requireHealthy=()=>{if(failed||closed)throw Error("行情交易儲存已停止；請重新啟動完成復原。")};
 function hasDocument(doc){requireHealthy();return Boolean(stmt("SELECT 1 FROM documents WHERE doc=?").get(doc))}
 function read(doc){
  if(!hasDocument(doc))return undefined;
  const fields=stmt("SELECT field,shape,payload FROM doc_fields WHERE doc=? ORDER BY ord").all(doc);
  const entries=fields.map(({field,shape,payload})=>{
   if(shape==="json")return [field,JSON.parse(payload)];
   const spec=has(collections[doc],field)?collections[doc][field]:null;if(!spec||shape!==spec[1])throw Error("SQLite 行情資料欄位異常");
   const rows=stmt(`SELECT key,payload FROM ${spec[0]} ORDER BY ord`).all();
   return [field,shape==="array"?rows.map(r=>JSON.parse(r.payload)):Object.fromEntries(rows.map(r=>[r.key,JSON.parse(r.payload)]))];
  });
  return Object.fromEntries(entries);
 }
 const count=(table,result)=>{lastChanges[table]=(lastChanges[table]??0)+Number(result.changes)};
 function clearCollection(table){count(table,stmt(`DELETE FROM ${table}`).run())}
 function reconcile(table,rows){
  const old=stmt(`SELECT key,ord,payload FROM ${table} ORDER BY ord`).all(),byKey=new Map(old.map(r=>[r.key,r])),wanted=new Set(rows.map(r=>r.key));
  for(const row of old)if(!wanted.has(row.key))count(table,stmt(`DELETE FROM ${table} WHERE key=?`).run(row.key));
  // Front pruning plus tail append (the normal quote retention operation)
  // leaves surviving ordinals stable. Reorder arbitrary legacy arrays exactly.
  const oldKeys=old.filter(r=>wanted.has(r.key)).map(r=>r.key),nextKeys=rows.filter(r=>byKey.has(r.key)).map(r=>r.key);
  const appendedOnly=rows.every((r,i)=>i>=oldKeys.length?!byKey.has(r.key):r.key===oldKeys[i])&&oldKeys.every((k,i)=>k===nextKeys[i]);
  let nextOrd=(old.at(-1)?.ord??-1)+1;
  const renumber=!appendedOnly||!Number.isSafeInteger(nextOrd+rows.length);
  rows.forEach((r,i)=>{
   const prior=byKey.get(r.key),ord=renumber?i:prior?.ord??nextOrd++;
   if(prior?.payload===r.payload&&prior.ord===ord)return;
   count(table,stmt(`INSERT INTO ${table}(key,ord,payload) VALUES(?,?,?) ON CONFLICT(key) DO UPDATE SET ord=excluded.ord,payload=excluded.payload`).run(r.key,ord,r.payload));
  });
 }
 function write(doc,value){
  count("documents",stmt("INSERT OR IGNORE INTO documents(doc) VALUES(?)").run(doc));
  const old=stmt("SELECT field,ord,shape,payload FROM doc_fields WHERE doc=? ORDER BY ord").all(doc),byField=new Map(old.map(r=>[r.field,r]));
  for(const {field,shape} of old)if(!has(value,field)){
   if(shape!=="json")clearCollection(collections[doc][field][0]);
   count("doc_fields",stmt("DELETE FROM doc_fields WHERE doc=? AND field=?").run(doc,field));
  }
  const fields=Object.entries(value);
  fields.forEach(([field,val],ord)=>{
   const spec=has(collections[doc],field)?collections[doc][field]:null,prior=byField.get(field),shape=spec&&compatibleShape(val,spec[1])?spec[1]:"json";
   if(shape!=="json")reconcile(spec[0],collectionRows(val,shape,spec[2]));
   else if(prior&&prior.shape!=="json")clearCollection(spec[0]);
   const payload=shape==="json"?JSON.stringify(val):null;
   if(prior?.shape===shape&&prior.payload===payload&&prior.ord===ord)return;
   count("doc_fields",stmt("INSERT INTO doc_fields(doc,field,ord,shape,payload) VALUES(?,?,?,?,?) ON CONFLICT(doc,field) DO UPDATE SET ord=excluded.ord,shape=excluded.shape,payload=excluded.payload").run(doc,field,ord,shape,payload));
  });
 }
 function commit(images){
  requireHealthy();if(readOnly)throw Error("SQLite read-only");
  // Normalize precisely as the original JSON file writer (undefined omitted,
  // non-finite numbers normalized); the DB stores JSON values, not JS prototypes.
  const docs=images.map(({name,text})=>{const doc=docFor(name),value=JSON.parse(text);validateDocument(doc,value);if(doc==="ledger"&&name!=="twitch-"+value.broadcasterId+"-multi.json")throw Error("ledger filename mismatch");return {doc,value}});
  if(new Set(docs.map(d=>d.doc)).size!==docs.length)throw Error("duplicate market document");
  const nextLedger=docs.find(d=>d.doc==="ledger");
  const existing=nextLedger&&hasDocument("ledger")?stmt("SELECT payload FROM doc_fields WHERE doc=? AND field=? AND shape='json'").get("ledger","broadcasterId"):null;
  if(nextLedger&&hasDocument("ledger")&&(!existing||JSON.parse(existing.payload)!==nextLedger.value.broadcasterId))throw Error("本機股東名冊與授權頻道不符，停止避免清空");
  if(!docs.length)return;
  lastChanges={};
  try{
   db.exec("BEGIN IMMEDIATE");fault("sqlite:after-begin");
   for(const {doc,value} of docs){write(doc,value);fault("sqlite:after-"+doc)}
   fault("sqlite:before-commit");db.exec("COMMIT");fault("sqlite:after-commit");
  }catch(e){try{db.exec("ROLLBACK")}catch{}failed=true;throw Error("行情交易儲存失敗；請重新啟動完成復原。",{cause:e})}
 }
 function close(){if(!closed){db.close();closed=true}}
 return {commit,read,hasDocument,recover:requireHealthy,requireHealthy,isHealthy:()=>!failed&&!closed,close,
  stats:()=>({...lastChanges}),sqliteVersion:db.prepare("SELECT sqlite_version() AS version").get().version};
}
