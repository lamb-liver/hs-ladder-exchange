import {mkdirSync,realpathSync,openSync,writeFileSync,fsyncSync,closeSync,lstatSync,readFileSync,unlinkSync,renameSync,rmdirSync} from "node:fs";
import {resolve} from "node:path";
import {hostname} from "node:os";
import {randomBytes} from "node:crypto";
import {fileURLToPath} from "node:url";
import {dataDir} from "./data-dir.mjs";

export const LOCK_NAME="nagi-data-writer-v1.lock";
const RECOVERY_NAME=LOCK_NAME+".recovery";
const nonce=()=>randomBytes(16).toString("hex");
const blocked=()=>Error("資料目錄已鎖定或有未確認的舊鎖；請停止所有程式，保留原始資料，並檢查鎖定狀態。");
function present(path){try{lstatSync(path);return true}catch(e){if(e.code==="ENOENT")return false;throw e}}
function owner(path){
 try{
  if(!lstatSync(path).isFile())throw blocked();
  const o=JSON.parse(readFileSync(path,"utf8"));
  if(o?.version!==1||!Number.isSafeInteger(o.pid)||o.pid<=0||typeof o.host!=="string"||!o.host||
   typeof o.token!=="string"||!(/^[a-f0-9]{32}$/).test(o.token)||!Number.isFinite(o.at))throw blocked();
  return o;
 }catch{throw blocked()}
}
function syncDirectory(path){
 if(process.platform==="win32")return;
 const fd=openSync(path,"r");try{fsyncSync(fd)}finally{closeSync(fd)}
}
// Exclusive create is the ownership boundary, not a TCP port or PID file check.
// No automatic reclamation: crashes, foreign hosts and reused PIDs fail closed.
export function acquireDataLock(path,{purpose="writer"}={}){
 mkdirSync(path,{recursive:true});
 const dir=realpathSync(path),lock=resolve(dir,LOCK_NAME),guard=resolve(dir,RECOVERY_NAME);
 if(present(guard))throw blocked();
 const token=nonce(),record={version:1,pid:process.pid,host:hostname(),token,at:Date.now(),purpose};
 let fd;
 try{fd=openSync(lock,"wx",0o600)}catch(e){if(e.code==="EEXIST")throw blocked();throw e}
 try{writeFileSync(fd,JSON.stringify(record));fsyncSync(fd)}finally{closeSync(fd)}
 syncDirectory(dir);
 let released=false;
 function assertHeld(){
  if(released||owner(lock).token!==token)throw blocked();
 }
 function release(){
  if(released)return;
  assertHeld();unlinkSync(lock);released=true;process.removeListener("exit",onExit);syncDirectory(dir);
 }
 function onExit(){try{release()}catch{/* Keep ambiguous lock/evidence untouched. */}}
 process.once("exit",onExit);
 return {dir,assertHeld,release};
}
// Explicit operator recovery only. A same-host ESRCH is necessary, never enough
// to discard a journal: archive the dead writer lock and let normal startup
// perform its existing checked transaction recovery. Guard serializes recovery.
export function recoverDataLock(path){
 const dir=realpathSync(path),lock=resolve(dir,LOCK_NAME),guard=resolve(dir,RECOVERY_NAME);
 try{mkdirSync(guard,{mode:0o700})}catch(e){if(e.code==="EEXIST")throw blocked();throw e}
 try{
  const record=owner(lock);
  if(record.host!==hostname())throw blocked();
  try{process.kill(record.pid,0);throw blocked()}catch(e){if(e.code!=="ESRCH")throw blocked()}
  const evidence=resolve(dir,LOCK_NAME+".stale-"+record.pid+"-"+nonce());
  // No other recovery may run while guard exists; a new writer cannot
  // exclusively create the still-present lock. Preserve exact old evidence.
  if(owner(lock).token!==record.token)throw blocked();
  renameSync(lock,evidence);syncDirectory(dir);
  return evidence;
 }finally{rmdirSync(guard);syncDirectory(dir)}
}
if(process.argv[1]&&resolve(process.argv[1])===fileURLToPath(import.meta.url)){
 try{
  if(process.argv.length!==3||process.argv[2]!=="--recover")throw Error("用法：停止所有程式後執行 node stream/data-dir-lock.mjs --recover（使用目前 NAGI_DATA_DIR）。");
  console.log("已封存確認不存在的程序鎖："+recoverDataLock(dataDir())+"；交易日誌未修改，請正常啟動完成復原。");
 }catch(e){console.error(e.message);process.exitCode=1}
}
