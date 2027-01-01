import {digest,holderCode,holderKey,lookupHash,twitchLookup,twitchKey,seal} from "./holder-crypto.mjs";
import {holderRows} from "./account-projection.mjs";
import {freshQuote} from "./quote.mjs";

// Explicitly whitelist nested values as well as top-level fields. Never copy
// a private account, position or performance object into the publication DTO.
const scalar=v=>v===null||typeof v==="number"||typeof v==="boolean"?v:undefined;
const pick=(data,keys)=>Object.fromEntries(keys.map(k=>[k,scalar(data?.[k])]));
const portfolioKeys=["units","valuedUnits","unvaluedUnits","cost","marketValue","unrealized","pct"];
const performanceKeys=["gain","realized","unrealized","pct","basis","comparableUnits","unvaluedUnits","partial","realizedUnits","realizedMissing","unrealizedUnits","unrealizedMissing"];
const currentKeys=["season","startAt","endAt","observedAt"];
const statementKeys=["season","nextSeason","closeAt","openedAt","observedAt","startAt"];
function performancePayload(p){
 return {version:scalar(p.version),lifetime:pick(p.lifetime,performanceKeys),current:p.current?pick(p.current,[...currentKeys,...performanceKeys]):null,
  statements:(Array.isArray(p.statements)?p.statements:[]).map(s=>pick(s,[...statementKeys,...performanceKeys])),omittedStatements:scalar(p.omittedStatements)};
}
export function buildHolderPayload(account,q,now=Date.now()){
 return {version:1,observedAt:scalar(q?.observedAt)??null,fresh:freshQuote(q,now),
  total:pick(account.portfolio,portfolioKeys),long:pick(account.longPortfolio,portfolioKeys),inverse:pick(account.inversePortfolio,portfolioKeys),
  ...(account.performance?{performance:performancePayload(account.performance)}:{}),
  positions:account.positions.map(p=>({instrument:["long","inverse"].includes(p.instrument)?p.instrument:undefined,...pick(p,["season","shares","avg","cost","current","marketValue","change","pct"])}))};
}
export function encryptHolder(secret,account,q,now=Date.now(),publisherHash=null){
 const code=holderCode(secret,account.uid),payload=buildHolderPayload(account,q,now);
 const record={hash:lookupHash(code),...seal(payload,holderKey(code))};
 // Separate encrypted OAuth lookup; do not put the raw Twitch ID in the feed.
 if(publisherHash){const t=seal(payload,twitchKey(publisherHash,account.uid));record.twitchHash=twitchLookup(publisherHash,account.uid);record.twitchIv=t.iv;record.twitchData=t.data}
 return record;
}
function holderPublication(secret,ledger,q,{publicKey="",clientId="",now=Date.now(),readModel}={}){
 const auth=/^[A-Za-z0-9]{16,100}$/.test(clientId)&&/^[A-Za-z0-9_-]{43}$/.test(publicKey),publisherHash=auth?digest(publicKey).toString("hex"):null;
 return {version:1,clientId:auth?clientId:null,*records(){
  for(const a of holderRows(ledger,q,now,readModel))yield encryptHolder(secret,a,q,now,publisherHash);
 }};
}
export function holderFeed(secret,ledger,q,options){
 const {version,clientId,records}=holderPublication(secret,ledger,q,options);
 return {version,clientId,records:[...records()]};
}
export const MAX_HOLDER_BYTES=1500000;
export class HolderPayloadTooLargeError extends Error{
 constructor(){super("個人持股資料超過 1.5 MB 上限");this.name="HolderPayloadTooLargeError"}
}
// Keep the complete version-1 snapshot contract. Stop encrypting more records
// once the exact UTF-8 JSON size is known to exceed the receiver's limit.
// No partial/chunked snapshot is ever returned or published.
export function holderPublishBody(secret,ledger,q,options){
 const {version,clientId,records}=holderPublication(secret,ledger,q,options),envelope=JSON.stringify({version,clientId,records:[]});
 let bytes=Buffer.byteLength(envelope);
 const parts=[];
 for(const record of records()){
  const json=JSON.stringify(record);
  bytes+=Buffer.byteLength(json)+(parts.length?1:0);
  if(bytes>MAX_HOLDER_BYTES)throw new HolderPayloadTooLargeError();
  parts.push(json);
 }
 return envelope.slice(0,-2)+parts.join(",")+"]}";
}
