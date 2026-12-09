import{a as B}from"./chunk-URKFJYMB.js";import{c as P}from"./chunk-FJ2UYPXF.js";import{a as S,b as D}from"./chunk-AAOENTUG.js";import{B as N,E as p,a as d,b as $,c as r,d as c,e as w,h as _,i as k,j as q,p as O,r as g,t as v,u as T,v as j,w as h}from"./chunk-M44ENVYF.js";var E=["local","missing","revision","downloading","no_peers","anomaly","pending"],y=(a,s)=>s==="no_peers"?"\u7B49\u5F85\u8282\u70B9":a.label(s);function L(a){return!a.start_date||!a.end_date?"\u6682\u65E0\u8986\u76D6\u65E5\u671F":a.start_date===a.end_date?a.start_date:`${a.start_date} \u81F3 ${a.end_date}`}function C(a,s,l){let t=l[a]||[];return t.length?`<div class="catalog-months" role="group" aria-label="\u6708\u4EFD">${["",...t].map(i=>`<button type="button" class="catalog-chip" data-month="${r(i)}" aria-pressed="${(s||"")===i}">${i?`${Number(i)} \u6708`:"\u5168\u5E74"}</button>`).join("")}</div>`:""}function K(a,s){let l=E.filter(t=>s.counts[t]);return l.length<2?"":`<div class="catalog-package-stats" aria-label="\u6570\u636E\u96C6\u76EE\u5F55\u5305\u72B6\u6001">${l.map(t=>`<span><i class="catalog-marker ${t}" aria-hidden="true"></i>${y(a,t)}<b>${c(s.counts[t])}</b></span>`).join("")}</div>`}async function M(a,s,l){let{year:t,month:i,catalogStatus:u,catalogOffset:b}=a.state,n=await a.api("browse",{...a.selection(),year:t,month:i,status:u,limit:30,offset:b||0});if(!a.live())return;p(s,`
    <div class="catalog-layout">
      <aside class="catalog-tree" aria-label="\u6570\u636E\u76EE\u5F55\u5C42\u7EA7"></aside>
      <section class="panel catalog-packages">
        <div class="panel-header catalog-package-heading">
          <div><h2>\u6570\u636E\u5305</h2><span class="panel-meta catalog-date">${r(L(l))}</span></div>
          <button type="button" class="button button-primary" id="catalog-range-download"><svg class="ui-icon" aria-hidden="true"><use href="/static/icons.svg#download"/></svg>\u6279\u91CF\u4E0B\u8F7D</button>
        </div>
        ${K(a,l)}
        <div class="catalog-toolbar catalog-period-toolbar">
          <select id="catalog-year" aria-label="\u5E74\u4EFD">${h(n.years.map(e=>[e,`${e} \u5E74`]),t,"\u5168\u90E8\u5E74\u4EFD")}</select>
          ${C(t,i,n.year_months)}
          <select id="catalog-status" aria-label="\u5305\u72B6\u6001\u7B5B\u9009">${h(E.map(e=>[e,y(a,e)]),u,"\u5168\u90E8\u72B6\u6001")}</select>
          <span class="panel-meta" id="catalog-count">${c(n.total)} \u4E2A\u6570\u636E\u5305</span>
        </div>
        ${v(S,n.items,"\u6CA1\u6709\u5339\u914D\u7684\u6570\u636E\u5305","distribution-table")}
        ${n.total>n.limit?T(n,"catalog"):""}
      </section>
    </div>
  `);function o(e,m){a.state.year=e||null,a.state.month=m||null,a.state.catalogOffset=0,a.render()}P(d(".catalog-tree",s),a.summary.datasets,a.selection(),(e,m)=>{a.navigate("detail",{dataset:e,frequency:m,tab:"coverage"})}),d("#catalog-year",s).onchange=e=>o(e.target.value,null),$("button[data-month]",s).forEach(e=>e.onclick=()=>o(t,e.dataset.month)),d("#catalog-status",s).onchange=e=>{a.state.catalogStatus=e.target.value,a.state.catalogOffset=0,a.render()};let f=B(a,d("#download-dialog"),async()=>{await a.reloadSummary(),a.live()&&await a.render()});d("#catalog-range-download",s).onclick=e=>f(l,{...t?{year:Number(t)}:{},...i?{month:Number(i)}:{}},e.currentTarget),j("catalog",n,e=>{a.state.catalogOffset=e,a.render()}),D(a,s)}async function H(a){let s=await a.api("dataset",a.selection());if(!a.live())return;let{schema:l,summary:t}=s,i=a.state.detailTab||"coverage",u=q(t),b=k(t);N.title=u,p(d("#view"),`
    <div class="dataset-identity">
      ${b!==u?`<span>${r(b)}</span>`:""}
      <span class="catalog-frequency">${r(_(t,"frequency"))}</span>
      <code class="catalog-code">${r(t.scope)}</code>${O(t.status,y(a,t.status))}
      <button type="button" class="button button-small" id="detail-query">\u67E5\u8BE2\u6570\u636E</button>
    </div>
    <section class="metric-grid metrics-four catalog-detail-metrics" aria-label="\u6570\u636E\u96C6\u5173\u952E\u6307\u6807">
      ${g(`${c(t.local)} / ${c(t.published)}`,"\u672C\u5730 / \u76EE\u5F55\u6570\u636E\u5305")}
      ${g(t.latest_local||"\u2014","\u672C\u5730\u6700\u65B0\u8BB0\u5F55")}
      ${g(t.latest_magnet||"\u2014","\u78C1\u529B\u6570\u636E\u6700\u65B0\u8BB0\u5F55")}
      ${g(w(t.bytes),"\u672C\u5730\u4F53\u79EF")}
    </section>
    <section class="panel dataset-workbench">
      <div class="tabs" role="tablist" aria-label="\u6570\u636E\u96C6\u5DE5\u4F5C\u533A">${[["coverage","\u6570\u636E\u76EE\u5F55"],["fields","\u5B57\u6BB5"]].map(([o,f])=>`<button class="tab ${i===o?"active":""}" data-detail-tab="${o}" role="tab" aria-selected="${i===o}">${f}</button>`).join("")}</div>
      <div id="detail-body" class="tab-body"></div>
    </section>
    <dialog id="download-dialog" class="drawer" aria-labelledby="download-title"></dialog>`),d("#detail-query").onclick=()=>a.navigate("query",a.selection()),$("[data-detail-tab]").forEach(o=>o.onclick=()=>a.navigate("detail",{tab:o.dataset.detailTab}));let n=d("#detail-body");i==="fields"?p(n,`
      <dl class="facts">
        <div class="fact"><dt>\u76EE\u5F55\u8BB0\u5F55\u884C\u6570</dt><dd>${c(t.published_rows)}</dd></div>
        <div class="fact"><dt>\u6807\u7684\u6570</dt><dd>${t.published_instruments==null?"\u89C1\u5355\u5305":c(t.published_instruments)}</dd></div>
        <div class="fact"><dt>\u6807\u7684\u5217</dt><dd>${r(l.instrument_column)}</dd></div>
        <div class="fact"><dt>\u65F6\u95F4\u5217</dt><dd>${r(l.time_column)}</dd></div>
      </dl>
      ${v([{title:"\u5B57\u6BB5",key:"field"},{title:"\u7C7B\u578B",render:o=>r(o.type||"\u5F85\u6838\u5BF9")}],(l.field_order||Object.keys(l.fields)).map(o=>({field:o,type:l.fields[o]})))}
    `):await M(a,n,t)}export{H as detail};
