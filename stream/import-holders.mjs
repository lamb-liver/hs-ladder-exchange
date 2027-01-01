import {existsSync,readdirSync,readFileSync,mkdirSync,copyFileSync,statSync,realpathSync,lstatSync} from "node:fs";
import {resolve,basename} from "node:path";
import {fileURLToPath} from "node:url";
import {createInterface} from "node:readline/promises";
import {createConnection} from "node:net";
import {dataDir} from "./data-dir.mjs";
import {acquireDataLock} from "./data-dir-lock.mjs";
import {createMarketTransaction} from "./market-transaction.mjs";
import {mergeLedgers,totals,validateLedger} from "./migration.mjs";
import {SQLITE_FILES,INCOMPLETE_FILE,INVERSE_FILE as inverseName} from "./storage-layout.mjs";
const portFree=()=>new Promise(resolve=>{const s=createConnection(8789,"127.0.0.1");s.on("connect",()=>{s.destroy();resolve(false)});s.on("error",()=>resolve(true));s.setTimeout(1500,()=>{s.destroy();resolve(false)})});
function assertJsonDirectory(dir){
 for(const name of [...SQLITE_FILES,INCOMPLETE_FILE]){
  try{lstatSync(resolve(dir,name));throw Error("此資料夾含 SQLite 資料庫、日誌或未完成移轉標記；請先安全匯出至獨立 JSON 資料夾。")}catch(e){if(e.code!=="ENOENT")throw e}
 }
}
const files=d=>existsSync(d)&&statSync(d).isDirectory()?readdirSync(d).filter(x=>/^twitch-\d+-multi\.json$/.test(x)).map(f=>resolve(d,f)):[];
const read=f=>JSON.parse(readFileSync(f,"utf8"));

// A single synced intent owns the exact ledger and, if absent, legacy inverse
// history afterimages. The importer must not replay or overwrite a prior intent.
export function commitImportedLedger(lock,out,history,{clock=Date.now,fault}={}){
 lock.assertHeld();const target=lock.dir;assertJsonDirectory(target);
 const tx=createMarketTransaction(target,{fault});tx.requireHealthy();validateLedger(out);
 const name="twitch-"+out.broadcasterId+"-multi.json",dest=resolve(target,name);
 const backup=resolve(target,"backup-"+clock());mkdirSync(backup);
 if(existsSync(dest))copyFileSync(dest,resolve(backup,basename(dest)));
 const images=[{name,text:JSON.stringify(out,null,2)}];
 // Preserve the exact legacy history bytes; never replace existing history.
 if(!existsSync(resolve(target,inverseName))&&history)images.push({name:inverseName,text:history});
 tx.commit(images);
 return dest;
}
export async function runImport({target=dataDir(),input=process.stdin,output=process.stdout,checkPort=portFree}={}){
 const rl=createInterface({input,output});let lock;const sourceLocks=[];
 try{
  // Compatibility guard for running unmodified legacy applications on 8789.
  // Current server/import/migration writer exclusion is directory-based.
  if(!await checkPort())throw Error("請先暫停認購並關閉所有舊版/新版 CMD，再執行匯入。");
  lock=acquireDataLock(target,{purpose:"holder-import"});target=lock.dir;
  assertJsonDirectory(target);createMarketTransaction(target).requireHealthy();
  console.log("皓賢股東安全合併工具｜原始檔不會修改。請勿上傳任何股東資料。");
  const paths=[target],sourceFiles=files(target);
  for(;;){
   const raw=(await rl.question("貼上舊版解壓縮資料夾完整路徑（v5、v6、v4 可分別輸入；輸入完畢 Enter）： ")).trim().replace(/^"|"$/g,"");
   if(!raw)break;
   const p=resolve(raw),candidate=basename(p)===".nagi-local"?p:resolve(p,".nagi-local");
   if(!existsSync(candidate)||!statSync(candidate).isDirectory()){console.log("未找到 twitch-…-multi.json，請確認是實際運作過的版本資料夾。");continue}
   const d=realpathSync(candidate);
   if(paths.includes(d)){console.log("已選過這個資料夾。");continue}
   assertJsonDirectory(d);createMarketTransaction(d).requireHealthy();
   const found=files(d);
   if(!found.length){console.log("未找到 twitch-…-multi.json，請確認是實際運作過的版本資料夾。");continue}
   // No source data is written. Temporarily lock it so another current host
   // cannot change its ledger/history while we prepare and confirm the merge.
   const sourceLock=acquireDataLock(d,{purpose:"holder-import-source"});sourceLocks.push(sourceLock);
   assertJsonDirectory(d);createMarketTransaction(d).requireHealthy();
   paths.push(d);sourceFiles.push(...found);console.log("找到 "+found.length+" 份股東檔。");
  }
  if(paths.length<2)throw Error("沒有選取任何舊版股東資料，不做寫入。");
  const out=mergeLedgers(sourceFiles.map(read));if(!out)throw Error("沒有可合併資料。");
  const dest=resolve(target,"twitch-"+out.broadcasterId+"-multi.json"),before=existsSync(dest)?totals(read(dest)):totals(null);
  // Capture selected source history before confirmation; never edit sources.
  const history=paths.filter(p=>p!==target).map(p=>resolve(p,inverseName)).filter(f=>existsSync(f)).map(f=>{const text=readFileSync(f,"utf8");return {text,d:JSON.parse(text)}}).filter(x=>x.d.version===1&&Array.isArray(x.d.points)).sort((a,b)=>(b.d.series?.lastAt||0)-(a.d.series?.lastAt||0))[0];
  console.log("匯入前："+JSON.stringify(before)+"\n合併後："+JSON.stringify(totals(out)));
  console.log("holders=股東人數；long=皓賢股；inverse=反1；events=全部兌換紀錄。重複 ID 只保留一次。");
  if((await rl.question("確認數量無誤才輸入 YES 寫入（其他輸入取消）： ")).trim()!=="YES")throw Error("已取消，不修改任何資料。");
  if(!await checkPort())throw Error("程式已啟動，請關閉後重新匯入。");
  commitImportedLedger(lock,out,history?.text);
  console.log("成功：舊股東已合併。原檔保留。新資料位置："+target+"\n請啟動 v7 並確認總數，再解除獎勵暫停。");
 }finally{rl.close();try{for(const sourceLock of sourceLocks.reverse())sourceLock.release()}finally{lock?.release()}}
}
if(process.argv[1]&&resolve(process.argv[1])===fileURLToPath(import.meta.url)){
 try{await runImport()}catch(e){console.error(e.message);process.exitCode=1}
}
