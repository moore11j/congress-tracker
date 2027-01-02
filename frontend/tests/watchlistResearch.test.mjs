import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";
import ts from "typescript";

function browser({ consent="a1",gpc=false,host="localhost",stored=new Map(),fail=false }={}) {
  const requests=[], urls=[];
  const globals = {
    document:{ cookie: consent ? "walnut_privacy_consent=v1."+consent+".m0" : "" },
    window:{ location:{hostname:host,protocol:"http:"},history:{replaceState:(_,__,url)=>urls.push(url)},
      localStorage:{getItem:()=>null}, sessionStorage:{
        getItem:key=>stored.get(key), setItem:(key,v)=>stored.set(key,v), removeItem:key=>stored.delete(key),
      } },
    navigator:{globalPrivacyControl:gpc},
    process:{env:{NEXT_PUBLIC_WATCHLIST_LAB:"1",NODE_ENV:"development"}},
    fetch:async (uri,options)=>{if(fail)throw Error("offline");requests.push([uri,JSON.parse(options.body)]);return {status:204}},
  };
  function load(path) {
    const src=readFileSync(new URL("../lib/"+path+".ts",import.meta.url),"utf8");
    const js=ts.transpileModule(src,{compilerOptions:{target:ts.ScriptTarget.ES2020,module:ts.ModuleKind.CommonJS}}).outputText;
    const exports={};
    vm.runInNewContext(js,{...globals,exports,require:load});
    return exports;
  }
  return { ...load("watchlistResearch"), requests,urls,stored,globals };
}

const token="A".repeat(32),hash="events~"+token;
const flush=()=>new Promise(resolve=>setImmediate(resolve));
test("alert selects the stock research tab, strips reference, and posts only first-party events",async()=>{
  const tab=browser();
  assert.equal(tab.resolveAlert("NVDA",hash).tab,"events");
  assert.deepEqual(tab.urls,["#events"]);
  tab.alertResearch("NVDA","ownership","locked");
  tab.alertResearch("NVDA","financials","empty");
  tab.alertResearch("AMD","financials","available");
  tab.alertResearch("NVDA","financials","available");
  await flush();
  assert.deepEqual(tab.requests.map(x=>x[1].stage),["landing","research"]);
  assert.ok(tab.requests.every(([url,data])=>url==="/api/analytics/watchlist-research" && data.token===token));
});
test("login round trip can resume in this tab only for the same stock",()=>{
  const a=browser();
  a.resolveAlert("NVDA",hash);
  const b=browser({stored:a.stored});
  b.resolveAlert("NVDA","events");
  assert.equal(b.requests.length,1);
  b.resolveAlert("AMD","events");
  assert.equal(b.requests.length,1);
  assert.equal(b.stored.size,0);
});
test("consent denied, absent, GPC or preview origin still navigates without measurement",()=>{
  for (const setup of [{consent:"a0"},{consent:""},{gpc:true},{host:"preview.example.test"}]) {
    const tab=browser(setup);
    assert.equal(tab.resolveAlert("NVDA",hash).tab,"events");
    assert.equal(tab.requests.length+tab.stored.size,0);
  }
});
test("no token, invalid input and offline transport leave normal navigation working",async()=>{
  const tab=browser({fail:true});
  assert.equal(tab.resolveAlert("NVDA","financials").direct,false);
  assert.equal(tab.resolveAlert("NVDA","events~x").direct,false);
  assert.equal(tab.resolveAlert("NVDA",hash).tab,"events");
  tab.alertResearch("NVDA","chart","shown");
  await flush();
  assert.equal(tab.requests.length,0);
});
