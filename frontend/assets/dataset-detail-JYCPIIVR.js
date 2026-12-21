import{a as I}from"./chunk-GMQEMZ6W.js";import{c as M}from"./chunk-7DD63PSK.js";import{a as G,b as H}from"./chunk-DPJV65UE.js";import{B as K,E as j,a as u,b as S,c as d,d as $,e as D,j as F,p as N,r as w,t as z,u as L,v as R,w as O}from"./chunk-V3WDNGLW.js";var J=["local","missing","revision","downloading","no_peers","anomaly","pending"],E=(t,s)=>s==="no_peers"?"\u7B49\u5F85\u8282\u70B9":t.label(s);function V(t){return!t.start_date||!t.end_date?"\u6682\u65E0\u8986\u76D6\u65E5\u671F":t.start_date===t.end_date?t.start_date:`${t.start_date} \u81F3 ${t.end_date}`}function W(t,s,n){let l=n[t]||[];return l.length?`<div class="catalog-months" role="group" aria-label="\u6708\u4EFD">${["",...l].map(a=>`<button type="button" class="catalog-chip" data-month="${d(a)}" aria-pressed="${(s||"")===a}">${a?`${Number(a)} \u6708`:"\u5168\u5E74"}</button>`).join("")}</div>`:""}function X(t,s){let n=J.filter(l=>s.counts[l]);return n.length<2?"":`<div class="catalog-package-stats" aria-label="\u6570\u636E\u96C6\u76EE\u5F55\u5305\u72B6\u6001">${n.map(l=>`<span><i class="catalog-marker ${l}" aria-hidden="true"></i>${E(t,l)}<b>${$(s.counts[l])}</b></span>`).join("")}</div>`}async function Y(t,s,n){let{year:l,month:a,catalogStatus:i,catalogOffset:c}=t.state,o=await t.api("browse",{...t.selection(),year:l,month:a,status:i,limit:30,offset:c||0});if(!t.live())return;j(s,`
    <div class="catalog-layout">
      <aside class="catalog-tree" aria-label="\u6570\u636E\u76EE\u5F55\u5C42\u7EA7"></aside>
      <section class="panel catalog-packages">
        <div class="panel-header catalog-package-heading">
          <div><h2>\u6570\u636E\u5305</h2><span class="panel-meta catalog-date">${d(V(n))}</span></div>
          <button type="button" class="button button-primary" id="catalog-range-download"><svg class="ui-icon" aria-hidden="true"><use href="/static/icons.svg#download"/></svg>\u6279\u91CF\u4E0B\u8F7D</button>
        </div>
        ${X(t,n)}
        <div class="catalog-toolbar catalog-period-toolbar">
          <select id="catalog-year" aria-label="\u5E74\u4EFD">${O(o.years.map(e=>[e,`${e} \u5E74`]),l,"\u5168\u90E8\u5E74\u4EFD")}</select>
          ${W(l,a,o.year_months)}
          <select id="catalog-status" aria-label="\u5305\u72B6\u6001\u7B5B\u9009">${O(J.map(e=>[e,E(t,e)]),i,"\u5168\u90E8\u72B6\u6001")}</select>
          <span class="panel-meta" id="catalog-count">${$(o.total)} \u4E2A\u6570\u636E\u5305</span>
        </div>
        ${z(G,o.items,"\u6CA1\u6709\u5339\u914D\u7684\u6570\u636E\u5305","distribution-table")}
        ${o.total>o.limit?L(o,"catalog"):""}
      </section>
    </div>
  `);function r(e,p){t.state.year=e||null,t.state.month=p||null,t.state.catalogOffset=0,t.render()}M(u(".catalog-tree",s),t.summary.datasets,t.selection(),(e,p)=>{t.navigate("detail",{dataset:e,frequency:p,tab:"coverage"})}),u("#catalog-year",s).onchange=e=>r(e.target.value,null),S("button[data-month]",s).forEach(e=>e.onclick=()=>r(l,e.dataset.month)),u("#catalog-status",s).onchange=e=>{t.state.catalogStatus=e.target.value,t.state.catalogOffset=0,t.render()};let m=I(t,u("#download-dialog"),async()=>{await t.reloadSummary(),t.live()&&await t.render()});u("#catalog-range-download",s).onclick=e=>m(n,{...l?{year:Number(l)}:{},...a?{month:Number(a)}:{}},e.currentTarget),R("catalog",o,e=>{t.state.catalogOffset=e,t.render()}),H(t,s)}function Q(t){let s=Array.isArray(t.fields)?[...t.fields]:[];return t.items&&s.push(t.items),s}function U(t,s=new Set){for(let n of t){let l=Q(n);l.length&&(s.add(n.path),U(l,s))}return s}function P(t,s){if(!s)return t;let n=s.toLowerCase(),l=[];for(let a of t){let c=[a.name,a.path,a.type,a.logical_type,a.description,a.unit,a.group_label].filter(Boolean).join(" ").toLowerCase().includes(n),o=Array.isArray(a.fields)?P(a.fields,s):null,r=a.items&&P([a.items],s)[0]||null;(c||o&&o.length||r)&&l.push({...a,fields:c?a.fields:o,items:c?a.items:r})}return l}function Z(t){let s=t.type||t.physical_type||"\u5F85\u6838\u5BF9",n=t.logical_type?` <span class="pill">${d(t.logical_type)}</span>`:"",l=t.type_verified===!1?` <span class="pill is-failed" title="\u7269\u7406\u7C7B\u578B\uFF1A${d(t.physical_type||"")}">\u7C7B\u578B\u4E0D\u4E00\u81F4</span>`:"";return`<code>${d(s)}</code>${n}${l}`}function T(t,s,n,l){let a="";for(let i of t){let c=Q(i),o=c.length>0,r=l||n.has(i.path),m=s*18,e=o?`<button type="button" class="text-link schema-toggle" data-schema-toggle="${d(i.path)}" aria-expanded="${r}">${r?"\u25BE":"\u25B8"}</button> `:'<span class="schema-leaf-spacer"></span>',p=i.default_value===!0?"true":i.default_value===!1?"false":"\u2014";a+=`<tr data-schema-depth="${s}">
      <td style="padding-left:${12+m}px">${e}<code>${d(i.name)}</code></td>
      <td>${Z(i)}</td>
      <td>${d(i.description||"\u2014")}</td>
      <td>${d(i.unit||"\u2014")}</td>
      <td>${p==="\u2014"?"\u2014":`<code>${p}</code>`}</td>
    </tr>`,o&&r&&(a+=T(c,s+1,n,l))}return a}function x(t,s,n,l,a){let i=Array.isArray(a?.fields)&&a.fields.length?a.fields:(n.field_order||Object.keys(n.fields)).map(h=>({name:h,path:h,type:n.fields[h]||null,physical_type:n.fields[h]||null,description:null,unit:null,default_value:null})),c=a?.groups||{},o=Object.keys(c),r=o.length>0,m=U(i);for(let h of o)m.add(`group:${h}`);let e=s.state.schemaTree??={expanded:new Set,initialized:!1,query:""};if(!e.initialized){for(let h of m)e.expanded.add(h);e.initialized=!0}let p=()=>{let h=e.query.trim(),_=!!h,A=P(i,h),y="";if(!A.length)y='<tr><td colspan="5" class="muted">\u672A\u627E\u5230\u5339\u914D\u7684\u5B57\u6BB5</td></tr>';else if(r){let g=new Map,f=[];for(let b of A)b.group&&c[b.group]?(g.has(b.group)||g.set(b.group,[]),g.get(b.group).push(b)):f.push(b);for(let b of o){let k=g.get(b);if(!k||!k.length)continue;let B=`group:${b}`,C=_||e.expanded.has(B);y+=`<tr class="schema-group-row">
          <td colspan="5">
            <button type="button" class="text-link schema-toggle" data-schema-toggle="${d(B)}" aria-expanded="${C}">${C?"\u25BE":"\u25B8"} <strong>${d(c[b])}</strong></button>
            <span class="muted">\uFF08${k.length} \u4E2A\u5B57\u6BB5\uFF09</span>
          </td>
        </tr>`,C&&(y+=T(k,1,e.expanded,_))}f.length&&(y+=T(f,0,e.expanded,_))}else y=T(A,0,e.expanded,_);let v=[];a?.error&&v.push(`<div class="callout error-callout">${d(a.error)}</div>`),a?.status==="missing"&&v.push('<p class="panel-note">\u5F53\u524D\u6570\u636E\u96C6\u672A\u63D0\u4F9B schema.json\uFF0C\u4EE5\u4E0B\u5C55\u793A\u6765\u81EA index.json \u7684\u57FA\u7840\u5B57\u6BB5\u5217\u8868\u3002</p>'),a?.physical_verified||v.push('<p class="panel-note">\u672C\u5730\u6682\u65E0\u5DF2\u6821\u9A8C Parquet\uFF0C\u5F53\u524D\u4EC5\u5C55\u793A\u76EE\u5F55\u58F0\u660E\uFF0C\u5C1A\u672A\u6838\u5BF9\u7269\u7406\u7C7B\u578B\u3002</p>'),Array.isArray(a?.warnings)&&a.warnings.length&&v.push(`<div class="callout">${a.warnings.map(g=>`<div>${d(g)}</div>`).join("")}</div>`),j(t,`
      <dl class="facts">
        <div class="fact"><dt>\u76EE\u5F55\u8BB0\u5F55\u884C\u6570</dt><dd>${$(l.published_rows)}</dd></div>
        <div class="fact"><dt>\u6807\u7684\u6570</dt><dd>${l.published_instruments==null?"\u89C1\u5355\u5305":$(l.published_instruments)}</dd></div>
        <div class="fact"><dt>\u6807\u7684\u5217</dt><dd>${d(n.instrument_column)}</dd></div>
        <div class="fact"><dt>\u65F6\u95F4\u5217</dt><dd>${d(n.time_column)}</dd></div>
      </dl>
      ${v.join("")}
      <div class="action-row" style="margin: 12px 0;">
        <input id="schema-search" type="search" placeholder="\u641C\u7D22\u5B57\u6BB5\u540D\u3001\u8BF4\u660E\u3001\u7C7B\u578B\u6216\u5355\u4F4D\u2026" value="${d(e.query)}" style="flex:1; max-width:360px;">
        <button type="button" class="button button-small" id="schema-expand-all">\u5168\u90E8\u5C55\u5F00</button>
        <button type="button" class="button button-small" id="schema-collapse-all">\u5168\u90E8\u6298\u53E0</button>
      </div>
      <div class="table-wrap">
        <table class="data-table schema-tree-table">
          <thead><tr><th>\u5B57\u6BB5\u540D\u79F0</th><th>\u6570\u636E\u7C7B\u578B</th><th>\u5B57\u6BB5\u8BF4\u660E</th><th>\u5355\u4F4D</th><th>\u9ED8\u8BA4\u503C</th></tr></thead>
          <tbody>${y}</tbody>
        </table>
      </div>
    `);let q=u("#schema-search",t);q.oninput=()=>{let g=q.selectionStart;e.query=q.value,p();let f=u("#schema-search",t);if(f){f.focus();try{f.setSelectionRange(g,g)}catch{}}},u("#schema-expand-all",t).onclick=()=>{e.expanded=new Set(m),p()},u("#schema-collapse-all",t).onclick=()=>{e.expanded=new Set,p()},S("[data-schema-toggle]",t).forEach(g=>{g.onclick=()=>{let f=g.dataset.schemaToggle;e.expanded.has(f)?e.expanded.delete(f):e.expanded.add(f),p()}})};p()}async function nt(t){let s=await t.api("dataset",t.selection());if(!t.live())return;let{schema:n,schema_definition:l,summary:a}=s,i=t.state.detailTab||"coverage";K.title=F(a),j(u("#view"),`
    <div class="dataset-identity">
      <code class="catalog-code">${d(a.scope)}</code>${N(a.status,E(t,a.status))}
      <button type="button" class="button button-small" id="detail-query">\u67E5\u8BE2\u6570\u636E</button>
    </div>
    <section class="metric-grid metrics-four catalog-detail-metrics" aria-label="\u6570\u636E\u96C6\u5173\u952E\u6307\u6807">
      ${w(`${$(a.local)} / ${$(a.published)}`,"\u672C\u5730 / \u76EE\u5F55\u6570\u636E\u5305")}
      ${w(a.latest_local||"\u2014","\u672C\u5730\u6700\u65B0\u8BB0\u5F55")}
      ${w(a.latest_magnet||"\u2014","\u78C1\u529B\u6570\u636E\u6700\u65B0\u8BB0\u5F55")}
      ${w(D(a.bytes),"\u672C\u5730\u4F53\u79EF")}
    </section>
    <section class="panel dataset-workbench">
      <div class="tabs" role="tablist" aria-label="\u6570\u636E\u96C6\u5DE5\u4F5C\u533A">${[["coverage","\u6570\u636E\u76EE\u5F55"],["fields","\u5B57\u6BB5"]].map(([o,r])=>`<button class="tab ${i===o?"active":""}" data-detail-tab="${o}" role="tab" aria-selected="${i===o}">${r}</button>`).join("")}</div>
      <div id="detail-body" class="tab-body"></div>
    </section>
    <dialog id="download-dialog" class="drawer" aria-labelledby="download-title"></dialog>`),u("#detail-query").onclick=()=>t.navigate("query",t.selection()),S("[data-detail-tab]").forEach(o=>o.onclick=()=>t.navigate("detail",{tab:o.dataset.detailTab}));let c=u("#detail-body");i==="fields"?x(c,t,n,a,l):await Y(t,c,a)}export{nt as detail};
