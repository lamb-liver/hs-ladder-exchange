import {createHash} from "node:crypto";
import {marketReadModel} from "./market-read-model.mjs";
import {holderPublishBody,HolderPayloadTooLargeError} from "./holder-feed.mjs";
import {makePublicFeed} from "./public-feed.mjs";
export const PUBLIC_URL="https://nagi-market-live.bloomycocoa1024.chatgpt.site";
// Receiver TTL/write semantics are not available in this repository. Preserve
// the original full holder cadence unless the operator explicitly opts in.
// Never defer the full snapshot for more than one minute.
function configuredRefresh(value){
 const ms=Number(value??0);
 return Number.isSafeInteger(ms)&&ms>=0&&ms<=60000?ms:0;
}
// Account performance includes operations/season closes as of "now". If any
// eligibility boundary is still in the future, fail closed to full publication.
// The entire persisted ledger and quote are included, not just quoteAt or count.
function holderFingerprint(ledger,q,fresh,now){
 const future=t=>Number.isFinite(t)&&t>now;
 for(const e of Object.values(ledger.events||{}))if([e?.referenceAt,e?.fulfilledAt,e?.seenAt].some(future))return null;
 if((ledger.switches||[]).some(s=>future(s?.at))||(q?.continuity?.closes||[]).some(c=>future(c?.closeAt)))return null;
 return createHash("sha256").update(JSON.stringify([ledger,q,fresh])).digest("hex");
}
export function createPublicSync({store,initial,engine,publicUrl=PUBLIC_URL,fetchFn=(...args)=>fetch(...args),clock=Date.now,holderRefreshMs=process.env.NAGI_HOLDER_REFRESH_MS}){
 const refreshMs=configuredRefresh(holderRefreshMs);
 let {publicKey,holderSecret,viewerClientId}=initial,publicStatus=publicKey?"已配對，等待行情同步":"尚未配對，不對外傳送",busy=false,revision=0,lastHolder=null;
 async function publish(){
  if(engine.isHealthy?.()===false){lastHolder=null;return}
  if(!publicKey||busy)return;
  const snapshot=engine.getSnapshot();if(!snapshot.q){lastHolder=null;return}
  busy=true;
  const key=publicKey,clientId=viewerClientId,rev=revision,current=()=>publicKey===key&&revision===rev;
  try{
   const now=clock(),{ledger,q,inverseState}=snapshot,market=marketReadModel(snapshot,now);
   const payload=makePublicFeed(q,inverseState,market.regions,market.activity,market.attribution,market.fresh,market.intraday);
   // Always send the aggregate market heartbeat, even when holder data is unchanged.
   const resp=await fetchFn(publicUrl+"/api/publish",{method:"POST",headers:{"content-type":"application/json","authorization":"Bearer "+key},body:JSON.stringify(payload),signal:AbortSignal.timeout(10000),redirect:"error"});
   if(current())publicStatus=resp.ok?"已同步公開行情："+new Date(clock()).toLocaleTimeString("zh-TW",{timeZone:"Asia/Taipei",hour12:false}):resp.status===401?"配對碼無效":"公開同步暫時失敗（"+resp.status+"）";
   if(!resp.ok){lastHolder=null;return}
   if(holderSecret&&current()&&engine.isHealthy?.()!==false){
    try{
     // Reuse the quote/ledger pair from the market payload even if polling advances during fetch.
     const fingerprint=refreshMs?holderFingerprint(ledger,q,market.fresh,now):null;
     if(fingerprint!==null&&lastHolder?.fingerprint===fingerprint&&now>=lastHolder.at&&now-lastHolder.at<refreshMs){
      publicStatus+=" ｜ 持股來源未變動，等待定期加密同步";
      return;
     }
     lastHolder=null;
     const body=holderPublishBody(holderSecret,ledger,q,{publicKey:key,clientId,now});
     const h=await fetchFn(publicUrl+"/api/publish-holders",{method:"POST",headers:{"content-type":"application/json","authorization":"Bearer "+key},body,signal:AbortSignal.timeout(10000),redirect:"error"});
     if(current()){
      if(h.ok&&fingerprint!==null&&engine.isHealthy?.()!==false)lastHolder={fingerprint,at:now};
      publicStatus+=h.ok?" ｜ 個人持股已加密同步":" ｜ 個人持股同步未完成（"+h.status+"）";
     }
    }catch(e){
     lastHolder=null;
     if(current())publicStatus+=e instanceof HolderPayloadTooLargeError?" ｜ 個人持股資料超過 1.5 MB 上限，未傳送":" ｜ 個人持股同步暫失敗";
    }
   }else lastHolder=null;
  }catch{lastHolder=null;if(current())publicStatus="公開同步暫時失敗；下次自動重試"}finally{busy=false}
 }
 function pair(key){if(!/^[A-Za-z0-9_-]{43}$/.test(key))throw Error("配對碼格式不正確");store.savePublicKey(key);publicKey=key;revision++;lastHolder=null;publicStatus="已設定配對碼，等待驗證同步";publish()}
 function pause(){publicKey="";revision++;lastHolder=null;store.savePublicKey("");publicStatus="已停止公開同步"}
 function setViewerClientId(id){if(viewerClientId!==id){revision++;lastHolder=null}viewerClientId=id;try{store.saveViewerClientId(id)}catch{}}
 return {publish,pair,pause,setViewerClientId,getStatus:()=>publicStatus};
}
