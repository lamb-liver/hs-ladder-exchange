import http from "node:http";
import {resolve} from "node:path";
import {fileURLToPath} from "node:url";
import {randomBytes} from "node:crypto";
import {fetchLeaderboard} from "../worker/leaderboard-service.mjs";
import {holderCode} from "./holder-crypto.mjs";
import {marketReadModel} from "./market-read-model.mjs";
import {freshQuote} from "./quote.mjs";
import {snapshot,snapshotPair} from "./ledger-snapshot.mjs";
import {createSocketManager} from "./twitch-socket.mjs";
import {selectedRewardUnits,selectedRewardProducts} from "./twitch-rewards.mjs";
import {accountNames} from "./twitch-users.mjs";
import {renderAdmin} from "./twitch-admin.mjs";
import {dataDir} from "./data-dir.mjs";
import {acquireDataLock} from "./data-dir-lock.mjs";
import {regionalStatus} from "./regions.mjs";
import {createStore} from "./store.mjs";
import {createTwitchAuth} from "./twitch-auth.mjs";
import {createMarketEngine} from "./market-engine.mjs";
import {createPublicSync,PUBLIC_URL} from "./public-sync.mjs";
import {reply,jump,validHost,form,adminSession,isAdminCurrent,requireAdmin} from "./http-middleware.mjs";
import {renderStatusPage,renderOAuthPage} from "./views/status-page.mjs";
import {readLocalPage,renderOverlayPage} from "./views/local-pages.mjs";

export function createTwitchServer({dir=dataDir(),port=8789,fetchFn=(...args)=>fetch(...args),marketWorker=fetchLeaderboard,clock=Date.now}={}){
 const host="127.0.0.1",origin="http://localhost:"+port,redirect=origin+"/oauth/callback";
 const dashboardHtml=renderOverlayPage({mode:"local-live"}),holderOverlayHtml=renderOverlayPage({mode:"local-live",overlay:true}),quotesHtml=readLocalPage("quotes.html"),tickerHtml=readLocalPage("ticker.html"),trendHtml=readLocalPage("trend.html");
 // Acquire before opening or recovering any storage. The guarded facade
 // prevents a pending HTTP/poll continuation from writing after shutdown.
 const lock=acquireDataLock(dir,{purpose:"twitch-server"});
 let rawStore,closed=false;
 try{
 rawStore=createStore(lock.dir,{clock});
 const store=Object.fromEntries(Object.entries(rawStore).map(([key,value])=>[key,
  typeof value!=="function"?value:key==="isHealthy"?()=>!closed&&rawStore.isHealthy(): (...args)=>{
   if(closed)throw Error("資料目錄已關閉，停止寫入。");
   return rawStore[key](...args);
  }]));
 const initial=store.readInitialState(),holderSecret=initial.holderSecret;
 const controlKey=randomBytes(32).toString("base64url"),auth=createTwitchAuth({redirect,fetchFn}),engine=createMarketEngine({store,initial,worker:marketWorker,origin,clock}),sync=createPublicSync({store,initial,engine,fetchFn,clock});
 let rewards=[],timers=[];
 const sockets=createSocketManager({
  config:engine.getConfig,canRetry:()=>Boolean(auth.hasToken()&&engine.getConfig()&&engine.isHealthy()),
  subscribe:async body=>{const o=await auth.helix("/eventsub/subscriptions",{method:"POST",body:JSON.stringify(body)});return o.data?.[0]},
  onStatus:engine.setConnection,onGap:()=>{},onEvent:engine.recordEvent
 });
 function statusPage(message=""){
  const {connection,ledger,q}=engine.getSnapshot(),{long:snapshotLong,inverse:snapshotInverse}=snapshotPair(ledger,q,{now:clock()});
  return renderStatusPage({connection,hasLedger:store.hasLedger(),snapshotLong,snapshotInverse,rewards,config:engine.getConfig(),clientId:auth.getClientId(),publicStatus:sync.getStatus(),controlKey,publicUrl:PUBLIC_URL,dir,message});
 }
 const readForm=req=>form(req,controlKey);
 const adminForm=req=>requireAdmin({req,auth,engine,store,controlKey});
 const noAdmin=res=>reply(res,"請先使用主播帳號登入並啟動監聽。",403,"text/plain; charset=utf-8");
 function revoke(g,message){if(auth.invalidate(g)){sockets.stop();rewards=[];engine.setConnection(message)}}
 const server=http.createServer(async(req,res)=>{
  const callbackGeneration=auth.getGeneration();
  try{
   if(!validHost(req,port))return reply(res,"Invalid Host",400,"text/plain");
   const u=new URL(req.url,origin);
   if(req.method==="GET"&&u.pathname==="/overlay"&&u.searchParams.get("view")!=="holders")return reply(res,tickerHtml);
   if(req.method==="GET"&&u.pathname==="/")return reply(res,statusPage());
   if(req.method==="GET"&&u.pathname==="/quotes")return reply(res,quotesHtml);
   if(req.method==="GET"&&u.pathname==="/trend")return reply(res,trendHtml);
   if(req.method==="GET"&&u.pathname==="/api/sync-status")return reply(res,JSON.stringify({status:sync.getStatus()}),200,"application/json; charset=utf-8");
   if(req.method==="GET"&&u.pathname==="/api/ticker"){
    const {q,regions,inverseState}=engine.getSnapshot();
    return reply(res,JSON.stringify({quote:q,fresh:freshQuote(q,clock()),regions:regionalStatus(regions),points:inverseState.points.slice(-120).map(({t,season,seriesId,long,inverse})=>({t,season,seriesId,long,inverse}))}),200,"application/json; charset=utf-8");
   }
   if(req.method==="GET"&&u.pathname==="/api/quotes"){
    const current=engine.getSnapshot(),now=clock(),{q,inverseState,ledger,connection}=current,market=marketReadModel(current,now,{includeBreadth:true});
    return reply(res,JSON.stringify({quote:q,regions:market.regions,fresh:market.fresh,points:inverseState.points.slice(-2000),breadthPoints:market.breadthPoints,intraday:market.intraday,dailyBars:inverseState.dailyBars??[],attribution:market.attribution,activity:market.activity,connection,...snapshotPair(ledger,q,{connection,now})}),200,"application/json; charset=utf-8");
   }
   if(req.method==="GET"&&["/dashboard","/overlay"].includes(u.pathname))return reply(res,u.pathname==="/overlay"?holderOverlayHtml:dashboardHtml);
   if(req.method==="GET"&&u.pathname==="/admin"){
    const session=adminSession(req,auth);
    if(!session)return reply(res,statusPage("請先在同一瀏覽器登入 Twitch 授權，再開啟私人名冊。"),403);
    const v=await auth.ensureToken(),config=engine.getConfig();
    if(!isAdminCurrent(auth,session))return reply(res,"授權已失效",403,"text/plain");
    if(!config||v.user_id!==config.broadcasterId)return reply(res,statusPage("請先選擇認購獎勵，載入本機名冊。"),403);
    const current=engine.getSnapshot(),now=clock(),copy=structuredClone(current.ledger),lookup=await accountNames(copy,auth.helix);
    if(!isAdminCurrent(auth,session))return reply(res,"授權已失效",403,"text/plain");
    return reply(res,renderAdmin(copy,current.q,{...lookup,now,lookupCodes:holderSecret?new Map(Object.values(copy.events).filter(e=>e.state==="granted"&&e.reference).map(e=>[e.uid,holderCode(holderSecret,e.uid)])):new Map(),controlKey,dailyLimit:true,notice:u.searchParams.get("switched")==="1"?"換邊成功，原始兌換與總股數均已保留。":u.searchParams.get("reset")==="1"?"人氣週期已重置。所有人的股數、買點與操作歷史保持不變。":u.searchParams.get("confirmed")==="1"?"已確認本期股東立場；股數與買點不變。":""}));
   }
   if(req.method==="POST"&&["/admin/sentiment-reset","/admin/stance"].includes(u.pathname)){
    const proof=await adminForm(req);if(!proof)return noAdmin(res);
    const reset=u.pathname==="/admin/sentiment-reset";const f=proof.f;engine.updateSentiment({confirmed:f.get("confirmed"),requestId:f.get("requestId"),uid:f.get("uid"),reason:f.get("reason"),reset});
    return jump(res,reset?"/admin?reset=1":"/admin?confirmed=1");
   }
   if(req.method==="POST"&&u.pathname==="/admin/switch"){
    const proof=await adminForm(req);if(!proof)return noAdmin(res);const f=proof.f;engine.switchPosition({confirmed:f.get("confirmed"),requestId:f.get("requestId"),uid:f.get("uid"),from:f.get("from"),quantity:f.get("quantity")});return jump(res,"/admin?switched=1");
   }
   if(req.method==="GET"&&u.pathname==="/api/state"){
    const {ledger,q,connection}=engine.getSnapshot();
    return reply(res,JSON.stringify(snapshot(ledger,q,{mode:"live",connection,now:clock(),instrument:u.searchParams.get("instrument")==="inverse"?"inverse":"long"})),200,"application/json; charset=utf-8");
   }
   if(req.method==="POST"&&u.pathname==="/public-pair"){const f=await readForm(req);sync.pair(f.get("publishKey")||"");return jump(res,"/")}
   if(req.method==="POST"&&u.pathname==="/public-pause"){await readForm(req);sync.pause();return jump(res,"/")}
   if(req.method==="POST"&&u.pathname==="/region-hint"){const f=await readForm(req);engine.setHint(f.get("region"),Number(f.get("rank")));return jump(res,"/")}
   if(req.method==="POST"&&u.pathname==="/authorize"){
    const f=await readForm(req),target=auth.begin(f.get("client"));sockets.stop();rewards=[];engine.setConfig(null);
    return reply(res,renderOAuthPage(target));
   }
   if(req.method==="GET"&&u.pathname==="/oauth/callback"){
    const a=auth.consumeCallback(u);if(a.error)return reply(res,statusPage(a.error),400);
    const v=await auth.completeCallback(a),d=await auth.helix("/channel_points/custom_rewards?broadcaster_id="+v.user_id+"&only_manageable_rewards=false");
    if(!auth.isCurrent(a.generation))throw Error("授權已失效，請重新登入");
    rewards=(d.data||[]).filter(r=>/^[0-9a-f-]{36}$/i.test(r.id)&&r.broadcaster_id===v.user_id);
    engine.setConnection("西陵珩帳號已驗證；選擇專用獎勵");const session=auth.establishAdmin(a.generation);
    return jump(res,"/",{"set-cookie":"nagi_admin="+session+"; Path=/admin; HttpOnly; SameSite=Strict"});
   }
   if(req.method==="POST"&&u.pathname==="/select"){
    const f=await readForm(req),units=selectedRewardUnits(rewards,f.getAll("reward")),products=selectedRewardProducts(rewards,f.getAll("reward")),g=auth.getGeneration();
    const v=await auth.ensureToken();if(!auth.isCurrent(g))throw Error("授權已失效，請重新登入");
    sockets.stop();engine.load(v.user_id,units,products);engine.setConfig({broadcasterId:v.user_id,rewardUnits:units,rewardProducts:products,showNames:false,sentiment:true});sync.setViewerClientId(auth.getClientId());sockets.start();return jump(res,"/");
   }
   return reply(res,"Not found",404,"text/plain");
  }catch(e){if(req.url?.startsWith("/oauth/callback"))revoke(callbackGeneration,"授權未完成，請重新登入");return reply(res,statusPage(e instanceof Error?e.message:"操作未完成"),400)}
 });
 function startTimers(){
  if(closed||timers.length)return;
  engine.poll();timers.push(setInterval(engine.poll,60000),setInterval(sync.publish,20000),setInterval(async()=>{if(!auth.hasToken())return;const g=auth.getGeneration();try{await auth.ensureToken()}catch{revoke(g,"Twitch 認證失效，請重新授權")}},30*60*1000));
 }
 function stopTimers(){for(const t of timers)clearInterval(t);timers=[];sockets.stop()}
 function closeStorage(){
  if(closed)return;
  closed=true;stopTimers();auth.invalidate(auth.getGeneration());rawStore.close?.();lock.release();
 }
 function close(){
  closeStorage();
  if(server.listening)server.close();
 }
 server.once("close",closeStorage);
 return {server,origin,host,port,startTimers,stopTimers,close};
 }catch(e){
  rawStore?.close?.();lock.release();throw e;
 }
}
if(process.argv[1]&&resolve(process.argv[1])===fileURLToPath(import.meta.url)){
 try{
  const app=createTwitchServer();
  const shutdown=()=>{try{app.close();process.exit(0)}catch(e){console.error(e.message);process.exit(1)}};
  process.once("SIGINT",shutdown);process.once("SIGTERM",shutdown);
  app.server.once("error",e=>{console.error(e.message);try{app.close()}finally{process.exit(1)}});
  app.startTimers();app.server.listen(app.port,app.host,()=>console.log("NAGI Twitch 官方串接：請在瀏覽器開啟 "+app.origin+" ；OBS "+app.origin+"/overlay"));
 }catch(e){console.error(e.message);process.exit(1)}
}
