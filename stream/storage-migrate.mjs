import {mkdirSync,existsSync,realpathSync,lstatSync,readdirSync,readFileSync,chmodSync,unlinkSync,openSync,fsyncSync,closeSync} from "node:fs";
import {resolve,dirname,basename,relative,isAbsolute} from "node:path";
import {fileURLToPath} from "node:url";
import {acquireDataLock,LOCK_NAME} from "./data-dir-lock.mjs";
import {SQLITE_FILE,SQLITE_FILES,INCOMPLETE_FILE,JSON_JOURNAL,INVERSE_FILE,REGIONS_FILE,isLedgerFile,isMarketJson,jsonFiles,assertJsonStorage,assertSqliteStorage,assertCompleteStorage} from "./storage-layout.mjs";
import {atomicWrite} from "./market-transaction.mjs";
import {initializeSqliteFile,openSqliteMarketStorage,validateDocument} from "./sqlite-market-storage.mjs";

const readJSON=file=>JSON.parse(readFileSync(file,"utf8"));
const docFor=name=>isLedgerFile(name)?"ledger":name===INVERSE_FILE?"inverse":"regions";
const sourceInside=(source,dest)=>{const rel=relative(source,dest);return !rel||(!rel.startsWith(".."+(process.platform==="win32"?"\\":"/"))&&rel!==".."&&!isAbsolute(rel))};
function syncDirectory(dir){if(process.platform!=="win32"){const fd=openSync(dir,"r");try{fsyncSync(fd)}finally{closeSync(fd)}}}
function readJsonImages(dir){
 assertJsonStorage(dir);
 const files=jsonFiles(dir);if(files.filter(isLedgerFile).length>1)throw Error("多個頻道名冊，請先檢查備份");
 return files.map(name=>{
  const value=readJSON(resolve(dir,name)),doc=docFor(name);validateDocument(doc,value);
  if(doc==="ledger"&&name!=="twitch-"+value.broadcasterId+"-multi.json")throw Error("名冊檔名與頻道不符");
  return {name,text:JSON.stringify(value,null,doc==="ledger"?2:0)};
 });
}
function readSqliteImages(dir){
 assertSqliteStorage(dir);
 // Do not allow read-only migration to trigger SQLite hot-journal recovery.
 if(existsSync(resolve(dir,SQLITE_FILE+"-journal")))throw Error("SQLite 仍有 rollback journal；請先正常啟動復原、關閉程式再移轉。");
 const db=openSqliteMarketStorage(dir,{readOnly:true});
 try{return ["ledger","inverse","regions"].flatMap(doc=>{
  const value=db.read(doc);if(value===undefined)return [];
  validateDocument(doc,value);
  const name=doc==="ledger"?"twitch-"+value.broadcasterId+"-multi.json":doc==="inverse"?INVERSE_FILE:REGIONS_FILE;
  return [{name,text:JSON.stringify(value,null,doc==="ledger"?2:0)}];
 })}finally{db.close()}
}
function copyEntry(from,to,allowDirectory){
 const stat=lstatSync(from);
 if(stat.isDirectory()&&allowDirectory){
  mkdirSync(to,{mode:0o700});
  for(const name of readdirSync(from))copyEntry(resolve(from,name),resolve(to,name),true);
  syncDirectory(to);return;
 }
 if(!stat.isFile())throw Error("資料目錄有非一般檔案，請先整理後移轉："+basename(from));
 // Sidecar credentials, backup and historical files stay byte-identical.
 atomicWrite(to,readFileSync(from));chmodSync(to,0o600);
}
function copySidecars(src,dest){
 for(const name of readdirSync(src)){
  if(isMarketJson(name)||SQLITE_FILES.includes(name)||name===JSON_JOURNAL||name===LOCK_NAME||name.startsWith(LOCK_NAME+".")||name.endsWith(".tmp"))continue;
  // import-holders creates dated backup folders. Preserve their contents,
  // but never follow symlinks or silently copy arbitrary other directories.
  copyEntry(resolve(src,name),resolve(dest,name),/^backup-[A-Za-z0-9._-]+$/.test(name));
 }
}
function createDestination(dest,source){
 const requested=resolve(dest),parent=realpathSync(dirname(requested)),path=resolve(parent,basename(requested));
 if(source&&sourceInside(source,path))throw Error("目的目錄必須在來源目錄之外，且尚未存在。");
 // Never overwrite even an existing empty directory.
 mkdirSync(path,{mode:0o700});
 atomicWrite(resolve(path,INCOMPLETE_FILE),"incomplete");
 return path;
}
export function migrateStorage(mode,source,destination){
 if(!["json-to-sqlite","sqlite-to-json","init-sqlite"].includes(mode))throw Error("未知移轉模式");
 let sourceLock,targetLock,target;
 try{
  let images=[];
  if(mode!=="init-sqlite"){
   const src=realpathSync(source);if(!lstatSync(src).isDirectory())throw Error("來源必須是資料目錄");
   sourceLock=acquireDataLock(src,{purpose:"storage-migration-source"});
   assertCompleteStorage(src);
   if(existsSync(resolve(src,JSON_JOURNAL)))throw Error("尚有未復原 JSON 交易日誌；請正常啟動復原、關閉程式再移轉。");
   images=mode==="json-to-sqlite"?readJsonImages(src):readSqliteImages(src);
  }
  target=createDestination(destination,sourceLock?.dir);
  targetLock=acquireDataLock(target,{purpose:"storage-migration-target"});
  if(sourceLock)copySidecars(sourceLock.dir,target);
  if(mode==="sqlite-to-json"){
   for(const {name,text} of images)atomicWrite(resolve(target,name),text);
   const output=readJsonImages(target);if(output.length!==images.length||images.some(r=>!output.some(o=>o.name===r.name&&o.text===r.text)))throw Error("JSON export verification failed");
  }else{
   initializeSqliteFile(target);
   const db=openSqliteMarketStorage(target);
   try{
    db.commit(images);
    for(const {name,text} of images)if(JSON.stringify(db.read(docFor(name)))!==JSON.stringify(JSON.parse(text)))throw Error("SQLite import verification failed");
   }finally{db.close()}
  }
  // A crash before completion leaves the explicit incomplete marker. Source
  // remains untouched (except the transient shared lock).
  unlinkSync(resolve(target,INCOMPLETE_FILE));syncDirectory(target);syncDirectory(dirname(target));
  return {destination:target,documents:images.length,backend:mode==="sqlite-to-json"?"json":"sqlite"};
 }finally{try{targetLock?.release()}finally{sourceLock?.release()}}
}
if(process.argv[1]&&resolve(process.argv[1])===fileURLToPath(import.meta.url)){
 try{
  const [mode,...paths]=process.argv.slice(2),init=mode==="init-sqlite";
  if(paths.length!==(init?1:2))throw Error("用法：node stream/storage-migrate.mjs json-to-sqlite SOURCE NEW_DEST | sqlite-to-json SOURCE NEW_DEST | init-sqlite NEW_DEST");
  const result=migrateStorage(mode,init?null:paths[0],paths.at(-1));console.log("離線移轉完成："+JSON.stringify(result));
 }catch(e){console.error(e.message);process.exitCode=1}
}
