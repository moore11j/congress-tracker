import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";
import vm from "node:vm";
import ts from "typescript";
import React from "react";
import { jsx, jsxs, Fragment } from "react/jsx-runtime";
import { renderToStaticMarkup as render } from "react-dom/server";

const read = file => fs.readFileSync(file, "utf8");
function load(source, modules = {}, values = {}) {
  const exports = {};
  const js = ts.transpileModule(source, {fileName: "render.tsx", compilerOptions:{
    target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS, jsx: ts.JsxEmit.ReactJSX,
  }}).outputText;
  vm.runInNewContext(js, {exports, ...values, require: name => {
    if (name === "react/jsx-runtime") return {jsx, jsxs, Fragment};
    if (name === "next/link") return {default: ({children, prefetch, ...props}) => React.createElement("a", props, children)};
    assert.ok(name in modules, name);
    return modules[name];
  }});
  return exports;
}
const seo = load(read("lib/tickerSeo.ts"));
const card = i => ({slug:"report-"+i, route:"/research/report-"+i, title:"Report "+i,
  category:"Holdings", tickers:["arqt"], publishedAt:"2026-09-"+String(i%27+1).padStart(2,"0"), readingMinutes:4});
const snapshot = {entity_type:"ticker",entity_key:"ARQT",canonical_path:"/ticker/ARQT",indexable:true,data_as_of:"2026-09-04",
  payload:{symbol:"ARQT",company_name:"Arcutis",sections:[{heading:"Disclosure",body:"Historical evidence"}]}};

test("ticker listings require a matching company, date, canonical path and non-boilerplate evidence", () => {
  assert.equal(seo.listedTickerSnapshot(snapshot),true);
  for (const changes of [{entity_key:"WRONG"},{canonical_path:"/ticker/ARQT?side=all"},{indexable:false},{data_as_of:null},
    {payload:{...snapshot.payload,company_name:"Company details loading"}},
    {payload:{...snapshot.payload,sections:[{heading:"Research Read",body:"Generic introduction"}]}},
    {payload:{...snapshot.payload,sections:[null,{heading:"Empty",body:"  "}]}}]) {
    assert.equal(seo.listedTickerSnapshot({...snapshot,...changes}),false);
  }
});

test("only relevant and public article links appear, newest first without duplicates", () => {
  const cards=[card(1),card(2),card(2),card(4),card(3),{...card(5),premium:true},{...card(6),requiredPlan:"pro"},
    {...card(7),route:"https://unrelated.example/"},{...card(8),tickers:["OTHER"]},{...card(9),publishedAt:"invalid"}];
  assert.deepEqual(Array.from(seo.publicCompanyBriefs(cards,"ARQT"),x=>x.slug),["report-4","report-3","report-2"]);
});

test("public fallback renders the same evidence and links in crawler and browser views without private data", async () => {
  const src=read("app/ticker/[symbol]/page.tsx");
  const section=src.slice(src.indexOf("  const unresolvedPublic ="), src.indexOf("  const contextBundle = contextBundleResult.bundle;"));
  const template=src.slice(src.indexOf("      {publicEvidence}"),src.indexOf("      <Suspense fallback={<DeferredTickerSummarySkeleton />}"));
  const {view}=load('export async function view(publicStalePageCache, browser, contextBundleResult) { const userAgentLooksInteractiveBrowser=()=>browser;'+section+'return <>'+template+'</>}',{},{
    ...seo,normalizedSymbol:"ARQT",profile:{ticker:{identity_status:"loading"}},useAnonymousTickerSsrShell:false,
    relatedResearch:[card(1),{...card(2),premium:true}],cardClassName:"card",ghostButtonClassName:"link",
    loadPublicTickerSnapshot:()=>assert.fail("unexpected lookup"),formatDateShort:x=>x,
    requestHeaders:{get:()=>""},Link:"a",
  });
  for(const browser of [false,true]){
    const html=render(await view(true,browser,{snapshot,privateNote:"never visible"}));
    for(const piece of ["Arcutis","2026-09-04","Historical evidence","https://walnutmarkets.com/research/report-1"])assert.ok(html.includes(piece),piece);
    assert.doesNotMatch(html,/report-2|never visible/);
  }
  assert.equal(render(await view(false,true,{snapshot})).trim(),"");
});

test("homepage and archive expose all 61 articles through ordinary anchors in three clicks or fewer", async () => {
  const homepage=read("app/landing/page.tsx");
  assert.match(homepage,/href="\/research"/);
  for(const path of ["who-is-buying-nvidia-stock-in-the-latest-13f-filings","nbis-vs-crwv-ai-neoclouds","public-companies-winning-nasa-contracts"]) {
    assert.ok(homepage.includes('href="/research/'+path+'"'));
  }
  const cards=Array.from({length:61},(_,i)=>card(i));
  const archive=load(read("lib/researchArchive.ts"),{react:{cache:f=>f},"@/lib/api":{},"@/lib/researchBriefs":{}});
  const {ResearchBriefsSection}=load(read("components/insights/ResearchBriefsSection.tsx"),{
    "@/lib/researchArchive":{...archive,loadResearchArchive:async()=>cards},
    "@/lib/marketingMetadata":{marketingCanonicalUrl:p=>"https://walnutmarkets.com"+p},
    "next/navigation":{notFound:()=>{throw Error("NOT_FOUND")}},
  });
  const html=async page=>render(await ResearchBriefsSection({mode:"archive",page}));
  const hub=await html(1);
  const found=new Set();
  for(let page=1;page<=11;page++){
    if(page>1)assert.ok(hub.includes('href="'+archive.researchArchiveHref(page)+'"'));
    for(const match of (await html(page)).matchAll(/href="https:\/\/walnutmarkets.com\/research\/(report-\d+)"/g))found.add(match[1]);
  }
  assert.equal(found.size,61);
  await assert.rejects(html(12),/NOT_FOUND/);
});
