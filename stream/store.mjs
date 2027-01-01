import {readFileSync,writeFileSync,mkdirSync,existsSync,readdirSync} from "node:fs";
import {resolve} from "node:path";
import {randomBytes} from "node:crypto";
import {assertJsonStorage,assertCompleteStorage} from "./storage-layout.mjs";
import {openSqliteMarketStorage} from "./sqlite-market-storage.mjs";
import {atomicWrite,createMarketTransaction} from "./market-transaction.mjs";
export {atomicWrite} from "./market-transaction.mjs";
import {newLedger} from "./ledger-core.mjs";
import {newInverse} from "./inverse.mjs";
import {newRegions,validateRegionState} from "./regions.mjs";
import {appendReset} from "./sentiment-ledger.mjs";
import {validateLedger} from "./migration.mjs";
import {mergeLegacy} from "./twitch-rewards.mjs";

export const backupFile=(file,tag,now=Date.now())=>atomicWrite(file+"."+tag+"-"+now+".bak",readFileSync(file));
const readJSON=file=>JSON.parse(readFileSync(file,"utf8"));
const random=()=>randomBytes(32).toString("base64url");
// The same on-disk names, formats, backup tags and write ordering are preserved.
// Market files share a recoverable roll-forward transaction.
export function createStore(dir,{warn=console.warn,clock=Date.now,fault,backend=process.env.NAGI_STORAGE_BACKEND??"json"}={}){
 if(!["json","sqlite"].includes(backend))throw Error("不支援的行情儲存模式；請選擇 json 或 sqlite。");
 assertCompleteStorage(dir);
 if(backend==="json"){mkdirSync(dir,{recursive:true});assertJsonStorage(dir)}
 const inverseFile=resolve(dir,"nagi-inverse-quotes-v1.json"),regionalFile=resolve(dir,"nagi-regional-quotes-v1.json"),
 holderSecretFile=resolve(dir,"nagi-holder-lookup-secret-v1.txt"),viewerClientFile=resolve(dir,"nagi-viewer-client-id.txt"),publicKeyFile=resolve(dir,"nagi-public-publish-key.txt");
 let file=null;
 const sqlite=backend==="sqlite"?openSqliteMarketStorage(dir,{fault}):null;
 const transaction=sqlite??createMarketTransaction(dir,{fault});
 const readMarket=(doc,path)=>sqlite?sqlite.read(doc):existsSync(path)?readJSON(path):undefined;
 const ledgerName=l=>{if(!/^\d+$/.test(l?.broadcasterId||""))throw Error("本機股東名冊與授權頻道不符，停止避免清空");return "twitch-"+l.broadcasterId+"-multi.json"};
 function commitMarket({ledger,inverseState,regions}){
  transaction.requireHealthy();
  const images=[];let nextFile=file;
  if(ledger!==undefined){
   const name=ledgerName(ledger);nextFile=resolve(dir,name);
   if(file&&file!==nextFile)throw Error("本機股東名冊與授權頻道不符，停止避免清空");
   images.push({name,text:JSON.stringify(ledger,null,2)});
  }
  if(inverseState!==undefined)images.push({name:"nagi-inverse-quotes-v1.json",text:JSON.stringify(inverseState)});
  if(regions!==undefined)images.push({name:"nagi-regional-quotes-v1.json",text:JSON.stringify(regions)});
  transaction.commit(images);file=nextFile;
 }
 const saveRegions=regions=>commitMarket({regions});
 const saveInverse=inverseState=>commitMarket({inverseState});
 const saveLedger=ledger=>{if(file)commitMarket({ledger})};
 const backupLedger=(tag,now=clock())=>{transaction.requireHealthy();if(file){if(sqlite)atomicWrite(file+"."+tag+"-"+now+".bak",JSON.stringify(sqlite.read("ledger"),null,2));else backupFile(file,tag,now)}};
 const ensureInitialEpoch=l=>{if(l.sentimentResets?.some(r=>r.kind==="initial"))return false;appendReset(l,{id:random(),kind:"initial",reason:"比例人氣首次啟用",at:clock()});return true};
 function readInitialState(){
  transaction.recover();
  let inverseState=newInverse(),regions=newRegions(),ledger=newLedger(),holderSecret=null,viewerClientId="",publicKey="",connection="尚未授權 Twitch";
  let archived;
  try{archived=readMarket("inverse",inverseFile);if(archived!==undefined){inverseState=archived;if(inverseState?.version!==1||!Array.isArray(inverseState.points))throw Error()}}catch{throw Error("反1行情紀錄異常，停止以免覆寫。請保留備份。")}
  if(archived!==undefined&&inverseState.continuity===undefined){try{if(sqlite)atomicWrite(inverseFile+".before-v26-"+clock()+".bak",JSON.stringify(inverseState));else backupFile(inverseFile,"before-v26",clock())}catch{throw Error("無法建立月結升級前行情備份，停止以免覆寫")}}
  try{const r=readMarket("regions",regionalFile);if(r!==undefined)regions=validateRegionState(r)}catch{throw Error("三區基準資料異常，停止避免覆寫。請保留備份。")}
  // Verified US #481 (page 20) is only a search hint, never a quote.
  if(!regions.naHintV14){const t=regions.trackers.US;if(!t.last){t.hint=20;t.scanning=false}regions.naHintV14=true}
  try{if(!existsSync(holderSecretFile))writeFileSync(holderSecretFile,random(),{flag:"wx",mode:0o600});const saved=readFileSync(holderSecretFile,"utf8").trim();if(!/^[A-Za-z0-9_-]{43}$/.test(saved))throw Error("invalid");holderSecret=Buffer.from(saved,"base64url");if(holderSecret.length!==32)throw Error("invalid")}catch{holderSecret=null;warn("個人查詢碼密鑰暫不可用，行情與股東資料不受影響。")}
  try{const x=readFileSync(viewerClientFile,"utf8").trim();if(/^[A-Za-z0-9]{16,100}$/.test(x))viewerClientId=x}catch{}
  if(existsSync(publicKeyFile)){try{const k=readFileSync(publicKeyFile,"utf8").trim();if(/^[A-Za-z0-9_-]{43}$/.test(k))publicKey=k}catch{}}
  try{
   if(sqlite){const saved=sqlite.read("ledger");if(saved!==undefined){ledger=validateLedger(saved);file=resolve(dir,ledgerName(ledger));connection="已載入既有股東；尚未授權 Twitch"}}
   else{const files=readdirSync(dir).filter(x=>/^twitch-\d+-multi\.json$/.test(x));if(files.length>1)throw Error("多個頻道名冊，請先檢查備份");if(files.length===1){file=resolve(dir,files[0]);ledger=validateLedger(readJSON(file));if(files[0]!==ledgerName(ledger))throw Error("名冊檔名與頻道不符");connection="已載入既有股東；尚未授權 Twitch"}}
  }catch(e){throw Error("本機名冊無法安全載入："+e.message)}
  if(ensureInitialEpoch(ledger)&&file){backupLedger("before-v10-epoch");saveLedger(ledger)}
  return {inverseState,regions,ledger,holderSecret,viewerClientId,publicKey,connection};
 }
 function prepareLedger(b,units,products){
  transaction.requireHealthy();if(!/^\d+$/.test(b||""))throw Error("本機股東名冊與授權頻道不符，停止避免清空");
  const p=resolve(dir,"twitch-"+b+"-multi.json");
  if(file&&file!==p)throw Error("本機股東名冊與授權頻道不符，停止避免清空");
  let l=newLedger();
  const saved=readMarket("ledger",p);
  if(saved!==undefined){l=saved;if(l.version!==1||!l.events||typeof l.events!=="object"||Array.isArray(l.events)||l.broadcasterId!==b||!l.rewardUnits||typeof l.rewardUnits!=="object")throw Error("本機資料不符，停止避免覆寫")}
  else{l.broadcasterId=b;l.rewardUnits={};l.importedRewards=[]}
  l.rewardProducts??={};for(const [r,n] of Object.entries(units)){if(Object.hasOwn(l.rewardUnits,r)&&(l.rewardUnits[r]!==n||(l.rewardProducts[r]||"long")!==products[r]))throw Error("既有獎勵股數或商品不符，停止避免重算");l.rewardUnits[r]=n;l.rewardProducts[r]=products[r];if(!l.importedRewards?.includes(r)){const old=resolve(dir,"twitch-"+b+"-"+r+".json");if(existsSync(old)){if(products[r]!=="long")throw Error("反1獎勵不能移轉舊版多方紀錄");mergeLegacy(l,readJSON(old),r,n);}(l.importedRewards??=[]).push(r)}}
  ensureInitialEpoch(l);validateLedger(l);return l;
 }
 function loadLedger(b,units,products){const ledger=prepareLedger(b,units,products);commitMarket({ledger});return ledger}
 return {dir,backend,close:()=>sqlite?.close(),storageStats:()=>sqlite?.stats(),sqliteVersion:sqlite?.sqliteVersion,readInitialState,loadLedger,prepareLedger,commitMarket,saveLedger,saveInverse,saveRegions,hasLedger:()=>!!file,isHealthy:transaction.isHealthy,
  backupLedger,
  savePublicKey:key=>atomicWrite(publicKeyFile,key),saveViewerClientId:id=>atomicWrite(viewerClientFile,id)};
}
