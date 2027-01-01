import assert from "node:assert/strict";
import {mkdtempSync,rmSync,readFileSync,writeFileSync,readdirSync,existsSync,mkdirSync,lstatSync,symlinkSync,writeSync} from "node:fs";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {fileURLToPath} from "node:url";
import {spawnSync} from "node:child_process";
import {createRequire} from "node:module";
import {createStore} from "./store.mjs";
import {migrateStorage} from "./storage-migrate.mjs";
import {openSqliteMarketStorage} from "./sqlite-market-storage.mjs";
import {SQLITE_FILE,INCOMPLETE_FILE,JSON_JOURNAL,INVERSE_FILE,REGIONS_FILE} from "./storage-layout.mjs";
import {acquireDataLock} from "./data-dir-lock.mjs";
import {createMarketEngine} from "./market-engine.mjs";
import {createTwitchServer} from "./twitch-server.mjs";
import {once} from "node:events";
import http from "node:http";
import {activeLots} from "./lots.mjs";
const require=createRequire(import.meta.url);
let DatabaseSync;
try{({DatabaseSync}=require("node:sqlite"))}catch{console.log("SKIP SQLite adapter tests: node:sqlite unavailable (JSON default remains supported)");process.exit(0)}
const time=Date.parse("2026-12-30T10:00:00+08:00"),clock=()=>time,ledgerFile="twitch-123-multi.json";
const text=value=>JSON.stringify(value),jsonEqual=(a,b)=>assert.equal(text(a),text(b));
const files=dir=>Object.fromEntries(readdirSync(dir).map(name=>{const path=join(dir,name);return [name,lstatSync(path).isDirectory()?files(path):readFileSync(path).toString("base64")]}));
const changes=store=>store.storageStats();
const [mode,childDir,stage]=process.argv.slice(2);
if(mode==="child"){
 const store=createStore(childDir,{backend:"sqlite",clock,fault:s=>{if(s===stage){writeSync(2,"checkpoint:"+stage+"\n");process.kill(process.pid,"SIGKILL")}}});
 const old=store.readInitialState(),ledger=old.ledger,inverseState=old.inverseState,regions=old.regions;
 ledger.extension={marker:1};inverseState.extension={marker:1};regions.extension={marker:1};
 store.commitMarket({ledger,inverseState,regions});store.close();throw Error("fault checkpoint not reached");
}
const root=mkdtempSync(join(tmpdir(),"hs-sqlite-storage-"));
try{
 const missing=join(root,"missing");assert.throws(()=>createStore(missing,{backend:"sqlite"}));assert(!existsSync(missing));
 const init=join(root,"init");
 const initCLI=spawnSync(process.execPath,[fileURLToPath(new URL("./storage-migrate.mjs",import.meta.url)),"init-sqlite",init],{encoding:"utf8"});
 assert.equal(initCLI.status,0,initCLI.stderr);assert(initCLI.stdout.includes("離線移轉完成"));
 assert.throws(()=>createStore(init,{backend:"json"}),/SQLite/);
 assert.throws(()=>migrateStorage("init-sqlite",null,init));
 const initialized=createStore(init,{backend:"sqlite",clock});assert.equal(initialized.readInitialState().ledger.broadcasterId,undefined);initialized.close();
 const jsonDir=join(root,"source"),js=createStore(jsonDir,{backend:"json",clock});
 const initial=js.readInitialState();const ledger=js.loadLedger("123",{abc:10},{abc:"long"});
 // Ordered objects/arrays, unknown fields, null vs omitted, duplicate legacy
 // point/day keys; JSON is the authority, not a lossy relational projection.
 ledger.events["r:z"]={uid:"111",rewardId:"abc",units:10,state:"granted",instrument:"long",seenAt:time-300,fulfilledAt:time-300,reference:{price:100,season:158,observedAt:time-300},alias:"holder",futureField:{nested:[null,{x:false}]}};
 ledger.events["r:a"]={uid:"222",rewardId:"abc",units:10,state:"pending",instrument:"long",seenAt:time-200,reference:null,alias:"other"};
 ledger.custom={nullField:null,ordered:{b:1,a:2}};ledger.unknownNull=null;
 ledger.sentimentConfirmations=[];ledger.switches=[];
 const inverseState={...initial.inverseState,points:Array.from({length:12000},(_,i)=>({t:time-(12000-i)*60000,season:158,long:100,inverse:90,seriesId:"158:"+time,unknown:i%2?null:{i}})),
  dailyBars:[{season:158,side:"long",seriesId:"long",t:time-100,marker:1},{season:158,side:"long",seriesId:"long",t:time-100,marker:2}],customNull:null};
 inverseState.points[1].t=inverseState.points[0].t;
 const regions={...initial.regions,unknown:{x:null,y:[2,1]}};
 js.commitMarket({ledger,inverseState,regions});
 writeFileSync(join(jsonDir,"legacy-copy.bak"),"opaque backup");mkdirSync(join(jsonDir,"backup-20270102","nested"),{recursive:true});writeFileSync(join(jsonDir,"backup-20270102","nested","original.json"),"{\n \"old\":true\n}");js.saveViewerClientId("A".repeat(16));js.savePublicKey("B".repeat(43));
 const original=files(jsonDir),sqlDir=join(root,"sqlite");
 assert.throws(()=>createStore(jsonDir,{backend:"sqlite"}));
 const lock=acquireDataLock(jsonDir,{purpose:"test active host"});
 assert.throws(()=>migrateStorage("json-to-sqlite",jsonDir,sqlDir),/鎖/);lock.release();assert(!existsSync(sqlDir));
 writeFileSync(join(jsonDir,JSON_JOURNAL),"unfinished");
 assert.throws(()=>migrateStorage("json-to-sqlite",jsonDir,sqlDir),/日誌/);assert(!existsSync(sqlDir));rmSync(join(jsonDir,JSON_JOURNAL));
 assert.throws(()=>migrateStorage("json-to-sqlite",jsonDir,join(jsonDir,"child")),/目的目錄/);assert(!existsSync(join(jsonDir,"child")));
 migrateStorage("json-to-sqlite",jsonDir,sqlDir);assert.deepEqual(files(jsonDir),original);
 assert.deepEqual(files(join(sqlDir,"backup-20270102")),files(join(jsonDir,"backup-20270102")));assert(!existsSync(join(sqlDir,ledgerFile)));assert.equal(readFileSync(join(sqlDir,"legacy-copy.bak"),"utf8"),"opaque backup");
 const ss=createStore(sqlDir,{backend:"sqlite",clock}),restored=ss.readInitialState();assert(ss.sqliteVersion);
 jsonEqual(restored.ledger,ledger);jsonEqual(restored.inverseState,inverseState);jsonEqual(restored.regions,regions);
 assert.deepEqual(restored.holderSecret,initial.holderSecret);assert.equal(restored.viewerClientId,"A".repeat(16));assert.equal(restored.publicKey,"B".repeat(43));
 assert.deepEqual(Object.keys(restored.ledger.events),["r:z","r:a"]);assert.equal(restored.ledger.events["r:a"].futureField,undefined);assert.equal(restored.ledger.unknownNull,null);
 assert.equal(restored.inverseState.points[0].t,restored.inverseState.points[1].t);assert.equal(restored.inverseState.dailyBars.length,2);
 // A one-event update changes exactly one row. A point retention trim + append
 // changes only two rows, not 11,999 survivor ordinals. Use exact SQL changes.
 const l=structuredClone(restored.ledger);l.events["r:a"].futureField={present:null};
 ss.saveLedger(l);assert.equal(changes(ss).ledger_events,1);
 const p=structuredClone(restored.inverseState);p.points.shift();p.points.push({t:time,season:158,long:101,inverse:89,seriesId:"158:"+time});
 // Duplicate legacy key at the truncated head requires reassigning one occurrence;
 // use another normal trim to demonstrate stable survivor sequence.
 ss.saveInverse(p);
 const next=structuredClone(p);next.points.shift();next.points.push({t:time+1,season:158,long:101,inverse:89,seriesId:"158:"+time});
 ss.saveInverse(next);assert.equal(changes(ss).inverse_points,2);
 const reorder=structuredClone(next);reorder.points.reverse();reorder.dailyBars.reverse();ss.saveInverse(reorder);
 jsonEqual(ss.readInitialState().inverseState,reorder);
 ss.backupLedger("sqlite-test",123);jsonEqual(JSON.parse(readFileSync(join(sqlDir,ledgerFile+".sqlite-test-123.bak"),"utf8")),l);
 ss.close();
 // Source unchanged on rollback export; existing destination and outstanding
 // journals fail closed, including an unresolved native rollback journal.
 const beforeExport=files(sqlDir),target=join(root,"export");
 writeFileSync(join(sqlDir,SQLITE_FILE+"-journal"),"unresolved");
 assert.throws(()=>migrateStorage("sqlite-to-json",sqlDir,target),/rollback journal/);rmSync(join(sqlDir,SQLITE_FILE+"-journal"));
 migrateStorage("sqlite-to-json",sqlDir,target);assert.deepEqual(files(sqlDir),beforeExport);
 const exportStore=createStore(target,{backend:"json",clock}),exported=exportStore.readInitialState();jsonEqual(exported.ledger,l);jsonEqual(exported.inverseState,reorder);jsonEqual(exported.regions,regions);
 assert.throws(()=>migrateStorage("sqlite-to-json",sqlDir,target));
 const badSource=join(root,"bad-source");mkdirSync(badSource);mkdirSync(join(badSource,"backup-20270102"));const outside=join(root,"outside-file");writeFileSync(outside,"outside");
 if(process.platform!=="win32"){symlinkSync(outside,join(badSource,"backup-20270102","symlink"));const badTarget=join(root,"bad-target");assert.throws(()=>migrateStorage("json-to-sqlite",badSource,badTarget),/非一般檔案/);assert(existsSync(join(badTarget,INCOMPLETE_FILE)));assert.equal(readFileSync(outside,"utf8"),"outside")}
 const mixed=join(root,"mixed");migrateStorage("init-sqlite",null,mixed);writeFileSync(join(mixed,INVERSE_FILE),"{}");assert.throws(()=>createStore(mixed,{backend:"sqlite"}),/混用/);
 const incomplete=join(root,"incomplete");mkdirSync(incomplete);writeFileSync(join(incomplete,INCOMPLETE_FILE),"incomplete");assert.throws(()=>createStore(incomplete,{backend:"json"}),/未完成/);
 const malformed=join(root,"invalid");mkdirSync(malformed);writeFileSync(join(malformed,SQLITE_FILE),"invalid");assert.throws(()=>createStore(malformed,{backend:"sqlite"}));
 // Actual process termination inside a native transaction rolls back every
 // document, while a committed transaction survives even before ack.
 for(const point of ["sqlite:after-begin","sqlite:after-ledger","sqlite:after-inverse","sqlite:after-regions","sqlite:before-commit","sqlite:after-commit"]){
  const dir=join(root,point.replace(/:/g,"-"));migrateStorage("json-to-sqlite",jsonDir,dir);
  const child=spawnSync(process.execPath,[fileURLToPath(import.meta.url),"child",dir,point],{encoding:"utf8"});
  assert(child.stderr.includes("checkpoint:"+point),child.stderr);assert(child.signal==="SIGKILL"||child.status!==0,child.stderr);
  const store=createStore(dir,{backend:"sqlite",clock}),s=store.readInitialState(),expect=point==="sqlite:after-commit"?{marker:1}:undefined;
  for(const doc of [s.ledger,s.inverseState,s.regions])jsonEqual(doc.extension,expect);store.close();
 }
 // Identical real domain replay using fixed source state on JSON and SQLite.
 const engineJson=join(root,"engine-json"),engineSql=join(root,"engine-sql");
 const es=createStore(engineJson,{backend:"json",clock});es.readInitialState();es.loadLedger("123",{abc:10},{abc:"long"});
 migrateStorage("json-to-sqlite",engineJson,engineSql);
 let now=time,season=158,rank=50;
 const cfg={broadcasterId:"123",rewardUnits:{abc:10},rewardProducts:{abc:"long"},sentiment:true};
 const search=async(_w,_o,region)=>({ok:true,data:{region,seasonId:season,observedAt:now,rows:[{accountid:"Nagitololz",rank}],totalPages:10}});
 let fail=null;
 const engineStores=[es,createStore(engineSql,{backend:"sqlite",clock:()=>now,fault:s=>{if(s===fail)throw Error("disk failure")}})];
 const engines=engineStores.map(store=>{const e=createMarketEngine({store,initial:store.readInitialState(),clock:()=>now,search});e.setConfig(cfg);return e});
 const compare=()=>jsonEqual(engines[0].getSnapshot(),engines[1].getSnapshot());
 const event=id=>({redemptionId:id,status:"FULFILLED",reward:{id:"abc"},broadcaster:{id:"123"},user:{id:"111"}});
 for(const e of engines)e.recordEvent(event("pending"));compare();
 for(const e of engines)await e.poll();compare();
 now+=1000;for(const e of engines)e.recordEvent(event("live"));compare();
 const reset={confirmed:"yes",requestId:"r".repeat(16),reason:"reset",reset:true};
 now+=1000;for(const e of engines)e.updateSentiment(reset);compare();
 now+=1000;for(const e of engines)e.updateSentiment({confirmed:"yes",requestId:"c".repeat(16),uid:"111",reset:false});compare();
 const sw={confirmed:"yes",requestId:"s".repeat(16),uid:"111",from:"long",quantity:"2"};
 now+=1000;for(const e of engines)e.switchPosition(sw);compare();
 for(const e of engines)e.switchPosition(sw);compare();
 season++;rank=30;now+=1000;for(const e of engines)await e.poll();compare();
 const beforeFault=engines[1].getSnapshot().ledger;fail="sqlite:after-ledger";now+=1000;
 assert.throws(()=>engines[1].recordEvent(event("fault")),/儲存失敗/);assert(!engines[1].isHealthy());jsonEqual(engines[1].getSnapshot().ledger,beforeFault);
 engineStores[1].close();
 const restarted=createStore(engineSql,{backend:"sqlite",clock:()=>now}),restart=restarted.readInitialState();
 assert(!restart.ledger.events["r:fault"]);assert.equal(activeLots(restart.ledger).reduce((n,r)=>n+r.units,0),20);
 restarted.close();
 // Real Twitch host HTTP read routes over the identical two persisted stores.
 // No timers, real network or production input. Verify store close releases lock.
 async function actualRoutes(dir,backend){
  const old=process.env.NAGI_STORAGE_BACKEND;
  let app;
  try{
   process.env.NAGI_STORAGE_BACKEND=backend;
   app=createTwitchServer({dir,clock:()=>now,fetchFn:async()=>{throw Error("unexpected external fetch")}});
  }finally{if(old===undefined)delete process.env.NAGI_STORAGE_BACKEND;else process.env.NAGI_STORAGE_BACKEND=old}
  app.server.listen(0,"127.0.0.1");await once(app.server,"listening");
  try{
   const get=path=>new Promise((resolve,reject)=>{
    const req=http.get({host:"127.0.0.1",port:app.server.address().port,path,headers:{host:"localhost:8789"}},res=>{
     let body="";res.setEncoding("utf8");res.on("data",part=>body+=part);res.on("end",()=>resolve({status:res.statusCode,body}));
    });req.on("error",reject)
   });
   const routes=await Promise.all(["/api/ticker","/api/quotes","/api/sync-status","/admin"].map(get));
   assert.deepEqual(routes.map(r=>r.status),[200,200,200,403]);
   return routes.slice(0,3).map(r=>JSON.parse(r.body));
  }finally{const done=once(app.server,"close");app.close();await done}
 }
 assert.deepEqual(await actualRoutes(engineJson,"json"),await actualRoutes(engineSql,"sqlite"));
 // Actual SQLite contents, native engine version, journal mode and row counts.
 const raw=new DatabaseSync(join(sqlDir,SQLITE_FILE),{readOnly:true});
 assert.equal(raw.prepare("PRAGMA journal_mode").get().journal_mode,"delete");
 assert.equal(raw.prepare("SELECT count(*) AS n FROM inverse_points").get().n,12000);
 assert.equal(raw.prepare("SELECT count(*) AS n FROM ledger_events").get().n,2);
 const nativeVersion=raw.prepare("SELECT sqlite_version() AS v").get().v;raw.close();
 console.log(`PASS SQLite ${nativeVersion} DELETE journal: row deltas, ordering/missing/null/duplicates/truncation, 6 process crashes, offline migration/export, exact domain and restart parity, source preservation`);
}finally{rmSync(root,{recursive:true,force:true})}
