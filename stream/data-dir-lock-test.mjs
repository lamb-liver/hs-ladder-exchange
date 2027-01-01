import assert from "node:assert/strict";
import {spawn} from "node:child_process";
import {once} from "node:events";
import {mkdtempSync,mkdirSync,writeFileSync,readFileSync,readdirSync,existsSync,rmSync} from "node:fs";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {acquireDataLock,recoverDataLock,LOCK_NAME} from "./data-dir-lock.mjs";
import {createMarketTransaction} from "./market-transaction.mjs";
import {createTwitchServer} from "./twitch-server.mjs";
import {commitImportedLedger} from "./import-holders.mjs";
import {mergeLedgers,totals} from "./migration.mjs";
import {newInverse} from "./inverse.mjs";
import {INCOMPLETE_FILE} from "./storage-layout.mjs";
const dir=mkdtempSync(join(tmpdir(),"nagi-lock-test-")),journal="nagi-market-transaction-v1.json";
const ledgerName="twitch-123-multi.json",inverseName="nagi-inverse-quotes-v1.json";
const makeLedger=(id,uid)=>({version:1,broadcasterId:"123",rewardUnits:{abc:10},rewardProducts:{abc:"long"},events:{["r:"+id]:{uid,rewardId:"abc",units:10,instrument:"long",alias:"股東 "+uid,state:"granted",reference:{season:158,price:100,observedAt:1000},seenAt:1000}}});
const sourceLedger=makeLedger("old","2"),targetLedger=makeLedger("new","1"),merged=mergeLedgers([targetLedger,sourceLedger]),history=JSON.stringify(newInverse(),null,2)+"\n";
const hostCode=`import {createTwitchServer} from "./stream/twitch-server.mjs";
 const app=createTwitchServer({dir:process.argv[1],port:Number(process.argv[2]),marketWorker:async()=>{throw Error("No external network")},fetchFn:async()=>{throw Error("No external network")}});
 app.server.listen(0,"127.0.0.1",()=>console.log("READY"));const stop=()=>{app.close();process.exit(0)};process.stdin.once("data",stop);process.stdin.resume();if(process.platform!=="win32")process.on("SIGTERM",stop);`;
function child(code,args=[]){
 const p=spawn(process.execPath,["--input-type=module","-e",code,...args],{cwd:new URL("..",import.meta.url),stdio:["pipe","pipe","pipe"],env:{...process.env,NAGI_STORAGE_BACKEND:"json"}});
 let stdout="",stderr="";p.stdout.on("data",d=>stdout+=d);p.stderr.on("data",d=>stderr+=d);
 const done=once(p,"exit").then(([code,signal])=>({code,signal,stdout,stderr}));
 return {p,done,get output(){return stdout},async until(text){
  const end=Date.now()+10000;
  while(!stdout.includes(text)){if(p.exitCode!==null||p.signalCode!==null||Date.now()>end)throw Error("Child did not reach "+text+": "+stdout+" "+stderr);await new Promise(r=>setTimeout(r,10))}
 }};
}
const children=[];
const run=(code,args)=>{const c=child(code,args);children.push(c);return c};
try{
 // Real server instances on different configured ports cannot open one data dir.
 const shared=join(dir,"shared"),first=run(hostCode,[shared,"8789"]);await first.until("READY");
 const second=run(hostCode,[shared,"8790"]),secondExit=await second.done;
 assert.notEqual(secondExit.code,0);assert.match(secondExit.stderr,/資料目錄已鎖定/);
 const importCode=`import {runImport} from "./stream/import-holders.mjs";
 try{await runImport({target:process.argv[1],checkPort:async()=>true})}catch(e){console.error(e.message);process.exitCode=1}`;
 const blockedImport=await run(importCode,[shared]).done;assert.equal(blockedImport.code,1);assert.match(blockedImport.stderr,/資料目錄已鎖定/);
 assert.throws(()=>recoverDataLock(shared),/資料目錄已鎖定/);
 first.p.stdin.write("stop\n");assert.equal((await first.done).code,0);assert(!existsSync(join(shared,LOCK_NAME)));
 const stale=run(hostCode,[shared,"8791"]);await stale.until("READY");
 const originalLock=readFileSync(join(shared,LOCK_NAME),"utf8");
 stale.p.kill("SIGKILL");const staleExit=await stale.done;assert.notEqual(staleExit.code,0);
 assert.throws(()=>acquireDataLock(shared),/資料目錄已鎖定/);
 const evidence=recoverDataLock(shared);assert.equal(readFileSync(evidence,"utf8"),originalLock);
 assert(!existsSync(join(shared,LOCK_NAME)));
 const restarted=acquireDataLock(shared);restarted.release();restarted.release();
 const normal=await run('import {acquireDataLock} from "./stream/data-dir-lock.mjs";acquireDataLock(process.argv[1]);',[shared]).done;
 assert.equal(normal.code,0);assert(!existsSync(join(shared,LOCK_NAME)),"normal process exit releases the lock");
 const invalidDir=join(dir,"invalid");mkdirSync(invalidDir);writeFileSync(join(invalidDir,LOCK_NAME),"partial lock");
 assert.throws(()=>acquireDataLock(invalidDir),/資料目錄已鎖定/);assert.throws(()=>recoverDataLock(invalidDir),/資料目錄已鎖定/);
 assert.equal(readFileSync(join(invalidDir,LOCK_NAME),"utf8"),"partial lock");
 // Failure while opening persisted data must release a newly acquired lock.
 const malformed=join(dir,"malformed");mkdirSync(malformed);writeFileSync(join(malformed,inverseName),"bad");
 assert.throws(()=>createTwitchServer({dir:malformed}),/紀錄異常/);assert(!existsSync(join(malformed,LOCK_NAME)));

 const target=join(dir,"target"),source=join(dir,"legacy",".nagi-local");mkdirSync(target);mkdirSync(source,{recursive:true});
 const initialText=JSON.stringify(targetLedger,null,2),sourceText=JSON.stringify(sourceLedger,null,2);
 writeFileSync(join(target,ledgerName),initialText);writeFileSync(join(source,ledgerName),sourceText);writeFileSync(join(source,inverseName),history);
 const cli=run(importCode,[target]);await cli.until("貼上舊版");
 cli.p.stdin.write(source+"\n");await cli.until("找到 1 份");
 cli.p.stdin.write("\n");await cli.until("確認數量無誤");cli.p.stdin.write("YES\n");
 const cliExit=await cli.done;assert.equal(cliExit.code,0,cliExit.stderr);assert.match(cliExit.stdout,/成功：舊股東已合併/);
 assert.deepEqual(totals(JSON.parse(readFileSync(join(target,ledgerName)))),{holders:2,long:20,inverse:0,events:2});
 assert.equal(readFileSync(join(target,inverseName),"utf8"),history);
 const backup=readdirSync(target).find(x=>x.startsWith("backup-"));assert.equal(readFileSync(join(target,backup,ledgerName),"utf8"),initialText);
 assert.equal(readFileSync(join(source,ledgerName),"utf8"),sourceText);assert.equal(readFileSync(join(source,inverseName),"utf8"),history);
 assert.deepEqual(readdirSync(source).sort(),[inverseName,ledgerName].sort());assert(!existsSync(join(target,LOCK_NAME)));
 const dbdir=join(dir,"db");mkdirSync(dbdir);writeFileSync(join(dbdir,"nagi-market-v1.sqlite-wal"),"not a JSON store");
 const blocked=await run(importCode,[dbdir]).done;assert.equal(blocked.code,1);assert.match(blocked.stderr,/SQLite/);assert(!existsSync(join(dbdir,LOCK_NAME)));
 const incomplete=join(dir,"incomplete");mkdirSync(incomplete);writeFileSync(join(incomplete,INCOMPLETE_FILE),"incomplete");
 const denied=await run(importCode,[incomplete]).done;assert.equal(denied.code,1);assert.match(denied.stderr,/未完成移轉/);assert(!existsSync(join(incomplete,LOCK_NAME)));
 writeFileSync(join(source,INCOMPLETE_FILE),"incomplete");
 const sourceDenied=run(importCode,[target]);await sourceDenied.until("貼上舊版");sourceDenied.p.stdin.write(source+"\n");
 const deniedSource=await sourceDenied.done;assert.equal(deniedSource.code,1);assert.match(deniedSource.stderr,/未完成移轉/);assert(!existsSync(join(target,LOCK_NAME)));

 // Kill a real importer immediately after the synced journal commit point.
 const crashDir=join(dir,"crash");mkdirSync(crashDir);writeFileSync(join(crashDir,ledgerName),initialText);
 const crashCode=`import {writeSync} from "node:fs";import {acquireDataLock} from "./stream/data-dir-lock.mjs";import {commitImportedLedger} from "./stream/import-holders.mjs";
 const lock=acquireDataLock(process.argv[1]);commitImportedLedger(lock,JSON.parse(process.argv[2]),process.argv[3],{fault:stage=>{if(stage==="after-intent"){writeSync(1,"INTENT SYNCED\\n");Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0)}}});`;
 const crashChild=run(crashCode,[crashDir,JSON.stringify(merged),history]);await crashChild.until("INTENT SYNCED");
 crashChild.p.kill("SIGKILL");const crashed=await crashChild.done;
 assert.notEqual(crashed.code,0);assert(existsSync(join(crashDir,journal)));
 assert.equal(readFileSync(join(crashDir,ledgerName),"utf8"),initialText);assert(!existsSync(join(crashDir,inverseName)));
 recoverDataLock(crashDir);assert(existsSync(join(crashDir,journal)));
 const refused=await run(importCode,[crashDir]).done;assert.equal(refused.code,1);assert.match(refused.stderr,/交易儲存已停止/);assert(existsSync(join(crashDir,journal)));
 const recoveryLock=acquireDataLock(crashDir);
 createMarketTransaction(crashDir).recover();recoveryLock.release();
 assert.deepEqual(JSON.parse(readFileSync(join(crashDir,ledgerName))),merged);assert.equal(readFileSync(join(crashDir,inverseName),"utf8"),history);
 assert(!existsSync(join(crashDir,journal)));
 // Existing inverse history is never replaced even when a newer source exists.
 const lock=acquireDataLock(crashDir);commitImportedLedger(lock,merged,JSON.stringify({...newInverse(),points:[{t:3}]}),{clock:()=>123});lock.release();
 assert.equal(readFileSync(join(crashDir,inverseName),"utf8"),history);
 console.log("PASS one data-dir writer across subprocess servers/ports/import, fail-closed lock recovery, constructor/normal exit, CLI backups/source preservation, SQLite refusal and SIGKILL journal recovery");
}finally{
 for(const c of children){if(c.p.exitCode===null&&c.p.signalCode===null)c.p.kill("SIGKILL");await c.done.catch(()=>{})}
 rmSync(dir,{recursive:true,force:true});
}
