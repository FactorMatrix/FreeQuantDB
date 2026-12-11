import{a as D}from"./chunk-GMQEMZ6W.js";import{c as j}from"./chunk-7DD63PSK.js";import{a as S,b as q}from"./chunk-DPJV65UE.js";import{B as T,E as g,a as d,b as f,c as r,d as c,e as y,j as w,p as _,r as b,t as m,u as k,v as O,w as v}from"./chunk-V3WDNGLW.js";var N=["local","missing","revision","downloading","no_peers","anomaly","pending"],$=(a,l)=>l==="no_peers"?"\u7B49\u5F85\u8282\u70B9":a.label(l);function B(a){return!a.start_date||!a.end_date?"\u6682\u65E0\u8986\u76D6\u65E5\u671F":a.start_date===a.end_date?a.start_date:`${a.start_date} \u81F3 ${a.end_date}`}function E(a,l,s){let t=s[a]||[];return t.length?`<div class="catalog-months" role="group" aria-label="\u6708\u4EFD">${["",...t].map(o=>`<button type="button" class="catalog-chip" data-month="${r(o)}" aria-pressed="${(l||"")===o}">${o?`${Number(o)} \u6708`:"\u5168\u5E74"}</button>`).join("")}</div>`:""}function C(a,l){let s=N.filter(t=>l.counts[t]);return s.length<2?"":`<div class="catalog-package-stats" aria-label="\u6570\u636E\u96C6\u76EE\u5F55\u5305\u72B6\u6001">${s.map(t=>`<span><i class="catalog-marker ${t}" aria-hidden="true"></i>${$(a,t)}<b>${c(l.counts[t])}</b></span>`).join("")}</div>`}async function K(a,l,s){let{year:t,month:o,catalogStatus:u,catalogOffset:i}=a.state,n=await a.api("browse",{...a.selection(),year:t,month:o,status:u,limit:30,offset:i||0});if(!a.live())return;g(l,`
    <div class="catalog-layout">
      <aside class="catalog-tree" aria-label="\u6570\u636E\u76EE\u5F55\u5C42\u7EA7"></aside>
      <section class="panel catalog-packages">
        <div class="panel-header catalog-package-heading">
          <div><h2>\u6570\u636E\u5305</h2><span class="panel-meta catalog-date">${r(B(s))}</span></div>
          <button type="button" class="button button-primary" id="catalog-range-download"><svg class="ui-icon" aria-hidden="true"><use href="/static/icons.svg#download"/></svg>\u6279\u91CF\u4E0B\u8F7D</button>
        </div>
        ${C(a,s)}
        <div class="catalog-toolbar catalog-period-toolbar">
          <select id="catalog-year" aria-label="\u5E74\u4EFD">${v(n.years.map(e=>[e,`${e} \u5E74`]),t,"\u5168\u90E8\u5E74\u4EFD")}</select>
          ${E(t,o,n.year_months)}
          <select id="catalog-status" aria-label="\u5305\u72B6\u6001\u7B5B\u9009">${v(N.map(e=>[e,$(a,e)]),u,"\u5168\u90E8\u72B6\u6001")}</select>
          <span class="panel-meta" id="catalog-count">${c(n.total)} \u4E2A\u6570\u636E\u5305</span>
        </div>
        ${m(S,n.items,"\u6CA1\u6709\u5339\u914D\u7684\u6570\u636E\u5305","distribution-table")}
        ${n.total>n.limit?k(n,"catalog"):""}
      </section>
    </div>
  `);function h(e,p){a.state.year=e||null,a.state.month=p||null,a.state.catalogOffset=0,a.render()}j(d(".catalog-tree",l),a.summary.datasets,a.selection(),(e,p)=>{a.navigate("detail",{dataset:e,frequency:p,tab:"coverage"})}),d("#catalog-year",l).onchange=e=>h(e.target.value,null),f("button[data-month]",l).forEach(e=>e.onclick=()=>h(t,e.dataset.month)),d("#catalog-status",l).onchange=e=>{a.state.catalogStatus=e.target.value,a.state.catalogOffset=0,a.render()};let P=D(a,d("#download-dialog"),async()=>{await a.reloadSummary(),a.live()&&await a.render()});d("#catalog-range-download",l).onclick=e=>P(s,{...t?{year:Number(t)}:{},...o?{month:Number(o)}:{}},e.currentTarget),O("catalog",n,e=>{a.state.catalogOffset=e,a.render()}),q(a,l)}async function F(a){let l=await a.api("dataset",a.selection());if(!a.live())return;let{schema:s,summary:t}=l,o=a.state.detailTab||"coverage";T.title=w(t),g(d("#view"),`
    <div class="dataset-identity">
      <code class="catalog-code">${r(t.scope)}</code>${_(t.status,$(a,t.status))}
      <button type="button" class="button button-small" id="detail-query">\u67E5\u8BE2\u6570\u636E</button>
    </div>
    <section class="metric-grid metrics-four catalog-detail-metrics" aria-label="\u6570\u636E\u96C6\u5173\u952E\u6307\u6807">
      ${b(`${c(t.local)} / ${c(t.published)}`,"\u672C\u5730 / \u76EE\u5F55\u6570\u636E\u5305")}
      ${b(t.latest_local||"\u2014","\u672C\u5730\u6700\u65B0\u8BB0\u5F55")}
      ${b(t.latest_magnet||"\u2014","\u78C1\u529B\u6570\u636E\u6700\u65B0\u8BB0\u5F55")}
      ${b(y(t.bytes),"\u672C\u5730\u4F53\u79EF")}
    </section>
    <section class="panel dataset-workbench">
      <div class="tabs" role="tablist" aria-label="\u6570\u636E\u96C6\u5DE5\u4F5C\u533A">${[["coverage","\u6570\u636E\u76EE\u5F55"],["fields","\u5B57\u6BB5"]].map(([i,n])=>`<button class="tab ${o===i?"active":""}" data-detail-tab="${i}" role="tab" aria-selected="${o===i}">${n}</button>`).join("")}</div>
      <div id="detail-body" class="tab-body"></div>
    </section>
    <dialog id="download-dialog" class="drawer" aria-labelledby="download-title"></dialog>`),d("#detail-query").onclick=()=>a.navigate("query",a.selection()),f("[data-detail-tab]").forEach(i=>i.onclick=()=>a.navigate("detail",{tab:i.dataset.detailTab}));let u=d("#detail-body");o==="fields"?g(u,`
      <dl class="facts">
        <div class="fact"><dt>\u76EE\u5F55\u8BB0\u5F55\u884C\u6570</dt><dd>${c(t.published_rows)}</dd></div>
        <div class="fact"><dt>\u6807\u7684\u6570</dt><dd>${t.published_instruments==null?"\u89C1\u5355\u5305":c(t.published_instruments)}</dd></div>
        <div class="fact"><dt>\u6807\u7684\u5217</dt><dd>${r(s.instrument_column)}</dd></div>
        <div class="fact"><dt>\u65F6\u95F4\u5217</dt><dd>${r(s.time_column)}</dd></div>
      </dl>
      ${m([{title:"\u5B57\u6BB5",key:"field"},{title:"\u7C7B\u578B",render:i=>r(i.type||"\u5F85\u6838\u5BF9")}],(s.field_order||Object.keys(s.fields)).map(i=>({field:i,type:s.fields[i]})))}
    `):await K(a,u,t)}export{F as detail};
