import assert from "node:assert/strict";
import {createDecipheriv,createHash} from "node:crypto";
import {newLedger} from "./ledger-core.mjs";
import {newRegions} from "./regions.mjs";
import {createPublicSync} from "./public-sync.mjs";
import {holderFeed,holderPublishBody,HolderPayloadTooLargeError,MAX_HOLDER_BYTES} from "./holder-feed.mjs";
import {holderCode,holderKey,lookupHash,twitchKey} from "./holder-crypto.mjs";

const anchor=Date.parse("2027-01-01T12:00:00+08:00"),publicKey="A".repeat(43),clientId="B".repeat(30),holderSecret=Buffer.alloc(32,1);
function grant(uid,at=anchor-1){return {uid,alias:"PrivateName"+uid,state:"granted",instrument:"long",units:100,reference:{price:100,rank:19,season:158,observedAt:anchor-100},fulfilledAt:at,referenceAt:at,seenAt:at}}
function fixture(n=1){
 const ledger=newLedger();
 for(let i=0;i<n;i++){const uid=String(20000000+i);ledger.events["r:"+uid]=grant(uid)}
 return {ledger,q:{region:"AP",player:"Nagitololz",rank:19,season:158,observedAt:anchor,quoteAt:anchor,isFallback:false,market:{price:110},inverse:{price:90,season:158,seriesId:"158:"+anchor,observedAt:anchor}},inverseState:{points:[]},regions:newRegions()};
}
function open(key,iv,data){const b=Buffer.from(data,"base64url"),d=createDecipheriv("aes-256-gcm",key,Buffer.from(iv,"base64url"));d.setAuthTag(b.subarray(-16));return JSON.parse(Buffer.concat([d.update(b.subarray(0,-16)),d.final()]).toString())}
const uid="20000000",code=holderCode(holderSecret,uid),hash=lookupHash(code);
function decrypt(body,key=publicKey){
 const record=JSON.parse(body).records.find(r=>r.hash===hash);assert(record);
 const payload=open(holderKey(code),record.iv,record.data);
 assert.deepEqual(payload,open(twitchKey(createHash("sha256").update(key).digest("hex"),uid),record.twitchIv,record.twitchData));
 return payload;
}
function harness({refresh=60000,snapshot=fixture(),url="https://unit.invalid"}={}){
 const env={now:anchor,healthy:true,marketStatus:200,holderStatus:200,failHolder:false,failMarket:false},requests=[],saved=[];
 const store={savePublicKey:key=>saved.push(key),saveViewerClientId:id=>saved.push(id)};
 const engine={getSnapshot:()=>snapshot,isHealthy:()=>env.healthy};
 const sync=createPublicSync({store,initial:{publicKey,viewerClientId:clientId,holderSecret},engine,publicUrl:url,clock:()=>env.now,holderRefreshMs:refresh,fetchFn:async(path,opts)=>{
  assert(path.startsWith(url+"/api/"));assert.equal(opts.method,"POST");assert.equal(opts.redirect,"error");
  const holder=path.endsWith("/publish-holders");requests.push({holder,body:opts.body,authorization:opts.headers.authorization});
  if(holder?env.failHolder:env.failMarket)throw Error("mock transport failure");
  const status=holder?env.holderStatus:env.marketStatus;return {ok:status===200,status};
 }});
 return {sync,env,requests,holders:()=>requests.filter(r=>r.holder),market:()=>requests.filter(r=>!r.holder),snapshot,saved};
}
const sample=fixture(2),opts={publicKey,clientId,now:anchor},body=holderPublishBody(holderSecret,sample.ledger,sample.q,opts),old=holderFeed(holderSecret,sample.ledger,sample.q,opts),json=JSON.parse(body);
assert.equal(Buffer.byteLength(body),Buffer.byteLength(JSON.stringify(old)));assert.deepEqual(Object.keys(json),Object.keys(old));assert.equal(json.version,1);assert.equal(json.clientId,clientId);
assert.deepEqual(decrypt(body),decrypt(JSON.stringify(old)));assert(!body.includes("PrivateName")&&!body.includes(uid)&&!body.includes(publicKey));assert(Buffer.byteLength(body)<=MAX_HOLDER_BYTES);

// Disabled/invalid setting preserves full cadence and distinct random IVs.
for(const refresh of [0,60001,"bad"]){const h=harness({refresh});await h.sync.publish();h.env.now+=20000;await h.sync.publish();assert.equal(h.market().length,2);assert.equal(h.holders().length,2);assert.notEqual(h.holders()[0].body,h.holders()[1].body)}
const a=harness();
await a.sync.publish();
for(let i=1;i<=2;i++){a.env.now=anchor+i*20000;await a.sync.publish()}
assert.equal(a.market().length,3);assert.equal(a.holders().length,1);assert.equal(decrypt(a.holders()[0].body).performance.current.endAt,anchor);
a.env.now=anchor+60000;await a.sync.publish();assert.equal(a.holders().length,2);assert.equal(decrypt(a.holders()[1].body).performance.current.endAt,anchor+60000);
// A mutation with identical quoteAt must immediately publish full snapshot.
a.env.now+=1000;a.snapshot.ledger.events["r:"+uid].units=123;await a.sync.publish();assert.equal(a.holders().length,3);assert.equal(decrypt(a.holders().at(-1).body).total.units,123);
a.env.now+=1000;a.snapshot.q.market.price=125;await a.sync.publish();assert.equal(a.holders().length,4);assert.equal(decrypt(a.holders().at(-1).body).total.marketValue,15375);
a.env.now+=1000;a.snapshot.q.market.crowd={epochId:"new-epoch"};await a.sync.publish();assert.equal(a.holders().length,5);
a.env.now=anchor+119000;await a.sync.publish();assert.equal(a.holders().length,5);
a.env.now=anchor+120001;await a.sync.publish();assert.equal(a.holders().length,6);assert.equal(decrypt(a.holders().at(-1).body).fresh,false);assert.equal(JSON.parse(a.market().at(-1).body).fresh,false);
a.env.now=anchor+110000;await a.sync.publish();assert.equal(a.holders().length,7);assert.equal(decrypt(a.holders().at(-1).body).fresh,true);

// Future time boundaries fail closed to complete replay. Once eligible, never
// reuse the previous ineligible valuation or season statement.
const b=harness();b.snapshot.ledger.events["r:"+uid]=grant(uid,anchor+1000);
await b.sync.publish();assert.equal(decrypt(b.holders()[0].body).performance.lifetime.comparableUnits,0);
b.env.now+=2000;await b.sync.publish();assert.equal(b.holders().length,2);assert.equal(decrypt(b.holders()[1].body).performance.lifetime.comparableUnits,100);
b.snapshot.q.continuity={closes:[{season:157,nextSeason:158,closeAt:anchor+3000,openedAt:anchor+3000,observedAt:anchor,long:99,inverse:null}]};
await b.sync.publish();assert.equal(decrypt(b.holders().at(-1).body).performance.statements.length,0);
b.env.now+=2000;await b.sync.publish();assert.equal(decrypt(b.holders().at(-1).body).performance.statements.length,1);

// Failures and local health changes invalidate even before a full refresh is due.
const c=harness();await c.sync.publish();c.env.marketStatus=503;c.env.now++;await c.sync.publish();assert.equal(c.holders().length,1);
c.env.marketStatus=200;c.env.holderStatus=503;c.env.now++;await c.sync.publish();assert.equal(c.holders().length,2);
c.env.holderStatus=200;c.env.failHolder=true;c.env.now++;await c.sync.publish();assert.equal(c.holders().length,3);
c.env.failHolder=false;c.env.now++;await c.sync.publish();assert.equal(c.holders().length,4);
c.env.failMarket=true;c.env.now++;await c.sync.publish();c.env.failMarket=false;c.env.now++;await c.sync.publish();assert.equal(c.holders().length,5);
c.env.healthy=false;await c.sync.publish();c.env.healthy=true;await c.sync.publish();assert.equal(c.holders().length,6);
c.sync.setViewerClientId("D".repeat(30));await c.sync.publish();assert.equal(c.holders().length,7);assert.equal(JSON.parse(c.holders().at(-1).body).clientId,"D".repeat(30));
c.sync.pause();await c.sync.publish();assert.equal(c.holders().length,7);assert.equal(c.sync.getStatus(),"已停止公開同步");
c.sync.pair("E".repeat(43));await new Promise(r=>setImmediate(r));assert.equal(c.holders().length,8);assert.equal(c.holders().at(-1).authorization,"Bearer "+"E".repeat(43));assert.equal(decrypt(c.holders().at(-1).body,"E".repeat(43)).total.units,100);

// Restart/change of destination is a cold full publish, even for the same inputs.
const cold=harness({snapshot:c.snapshot,url:"https://second.invalid"});await cold.sync.publish();assert.equal(cold.holders().length,1);

// A large snapshot must not POST a truncated holder list.
const big=fixture(1600);
assert.throws(()=>holderPublishBody(holderSecret,big.ledger,big.q,opts),HolderPayloadTooLargeError);
const large=harness({snapshot:big});await large.sync.publish();assert.equal(large.market().length,1);assert.equal(large.holders().length,0);assert(large.sync.getStatus().includes("1.5 MB"));
console.log("PASS public sync storage: unchanged market heartbeat; default full cadence; opt-in 3→1 holder publishes/60s; state/freshness/time boundary invalidation; retries, pairing, pause, client/destination change; encrypted parity and 1.5 MB all-or-nothing limit");
