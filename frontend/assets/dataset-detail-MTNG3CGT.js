import{a as R}from"./chunk-4PVUCIZC.js";import{c as E}from"./chunk-U5UAEWPB.js";import{a as G,b as L}from"./chunk-6Z5UJTTV.js";import{B,E as M,a as g,b as T,c as u,d as k,e as P,j as q,p as D,r as _,t as F,u as N,v as z,w as A}from"./chunk-HMMF76LD.js";var K=["local","missing","revision","downloading","no_peers","anomaly","pending"],C=(t,a)=>a==="no_peers"?"\u7B49\u5F85\u8282\u70B9":t.label(a);function U(t){return!t.start_date||!t.end_date?"\u6682\u65E0\u8986\u76D6\u65E5\u671F":t.start_date===t.end_date?t.start_date:`${t.start_date} \u81F3 ${t.end_date}`}function W(t,a,l){let s=l[t]||[];return s.length?`<div class="catalog-months" role="group" aria-label="\u6708\u4EFD">${["",...s].map(e=>`<button type="button" class="catalog-chip" data-month="${u(e)}" aria-pressed="${(a||"")===e}">${e?`${Number(e)} \u6708`:"\u5168\u5E74"}</button>`).join("")}</div>`:""}function X(t,a){let l=K.filter(s=>a.counts[s]);return l.length<2?"":`<div class="catalog-package-stats" aria-label="\u6570\u636E\u96C6\u76EE\u5F55\u5305\u72B6\u6001">${l.map(s=>`<span><i class="catalog-marker ${s}" aria-hidden="true"></i>${C(t,s)}<b>${k(a.counts[s])}</b></span>`).join("")}</div>`}async function Y(t,a,l){let{year:s,month:e,catalogStatus:n,catalogOffset:r}=t.state,d=t.selection(),c=await t.api("browse",{scope:d.scope,year:s,month:e,status:n,limit:30,offset:r||0});if(!t.live())return;M(a,`
    <div class="catalog-layout">
      <aside class="catalog-tree" aria-label="\u6570\u636E\u76EE\u5F55\u5C42\u7EA7"></aside>
      <section class="panel catalog-packages">
        <div class="panel-header catalog-package-heading">
          <div><h2>\u6570\u636E\u5305</h2><span class="panel-meta catalog-date">${u(U(l))}</span></div>
          <button type="button" class="button button-primary" id="catalog-range-download"><svg class="ui-icon" aria-hidden="true"><use href="/static/icons.svg#download"/></svg>\u6279\u91CF\u4E0B\u8F7D</button>
        </div>
        ${X(t,l)}
        <div class="catalog-toolbar catalog-period-toolbar">
          <select id="catalog-year" aria-label="\u5E74\u4EFD">${A(c.years.map(o=>[o,`${o} \u5E74`]),s,"\u5168\u90E8\u5E74\u4EFD")}</select>
          ${W(s,e,c.year_months)}
          <select id="catalog-status" aria-label="\u5305\u72B6\u6001\u7B5B\u9009">${A(K.map(o=>[o,C(t,o)]),n,"\u5168\u90E8\u72B6\u6001")}</select>
          <span class="panel-meta" id="catalog-count">${k(c.total)} \u4E2A\u6570\u636E\u5305</span>
        </div>
        ${F(G,c.items,"\u6CA1\u6709\u5339\u914D\u7684\u6570\u636E\u5305","distribution-table")}
        ${c.total>c.limit?N(c,"catalog"):""}
      </section>
    </div>
  `);function i(o,h){t.state.year=o||null,t.state.month=h||null,t.state.catalogOffset=0,t.render()}E(g(".catalog-tree",a),t.summary.datasets,t.selection(),(o,h,m)=>{t.navigate("detail",{dataset:o,frequency:h,scope:m,tab:"coverage"})}),g("#catalog-year",a).onchange=o=>i(o.target.value,null),T("button[data-month]",a).forEach(o=>o.onclick=()=>i(s,o.dataset.month)),g("#catalog-status",a).onchange=o=>{t.state.catalogStatus=o.target.value,t.state.catalogOffset=0,t.render()};let p=R(t,g("#download-dialog"),async()=>{await t.reloadSummary(),t.live()&&await t.render()});g("#catalog-range-download",a).onclick=o=>p(l,{...s?{year:Number(s)}:{},...e?{month:Number(e)}:{}},o.currentTarget),z("catalog",c,o=>{t.state.catalogOffset=o,t.render()}),L(t,a)}function H(t){let a=Array.isArray(t.fields)?[...t.fields]:[];return t.items&&a.push(t.items),t.keys&&a.push(t.keys),t.values&&a.push(t.values),a}function I(t,a=new Set){for(let l of t){let s=H(l);s.length&&(a.add(l.path),I(s,a))}return a}function V(t,a="",l=new Set){if(!t||typeof t!="object")return l;for(let[s,e]of Object.entries(t)){let n=a?`${a}.${s}`:s;l.add(`group:${n}`),e&&typeof e=="object"&&e.groups&&V(e.groups,n,l)}return l}function j(t,a){if(!a)return t;let l=a.toLowerCase(),s=[];for(let e of t){let r=[e.name,e.path,e.label,e.type,e.logical_type,e.description,e.unit,e.group_label,e.group].filter(Boolean).join(" ").toLowerCase().includes(l),d=Array.isArray(e.fields)?j(e.fields,a):null,c=e.items&&j([e.items],a)[0]||null,i=e.keys&&j([e.keys],a)[0]||null,p=e.values&&j([e.values],a)[0]||null;(r||d&&d.length||c||i||p)&&s.push({...e,fields:r?e.fields:d,items:r?e.items:c,keys:r?e.keys:i,values:r?e.values:p})}return s}function Z(t){let a=t.type||t.physical_type||"\u672A\u77E5",l=t.logical_type?` <span class="pill">${u(t.logical_type)}</span>`:"",s=t.type_verified===!1?` <span class="pill is-failed" title="\u7269\u7406\u7C7B\u578B\uFF1A${u(t.physical_type||"")}">\u7C7B\u578B\u4E0D\u4E00\u81F4</span>`:"";return`<code>${u(a)}</code>${l}${s}`}function O(t,a,l,s){let e="";for(let n of t){let r=H(n),d=r.length>0,c=s||l.has(n.path),i=a*18,p=d?`<button type="button" class="text-link schema-toggle" data-schema-toggle="${u(n.path)}" aria-expanded="${c}">${c?"\u25BE":"\u25B8"}</button> `:'<span class="schema-leaf-spacer"></span>',o=n.nullable===!0?"\u662F":n.nullable===!1?"\u5426":"\u2014",h=n.default_value===!0?"true":n.default_value===!1?"false":"\u2014";e+=`<tr data-schema-depth="${a}">
      <td style="padding-left:${12+i}px">${p}<code title="${u(n.path)}">${u(n.name)}</code></td>
      <td>${u(n.label||"\u2014")}</td>
      <td>${Z(n)}</td>
      <td>${u(n.unit||"\u2014")}</td>
      <td>${o}</td>
      <td>${u(n.description||"\u2014")}</td>
      <td>${h==="\u2014"?"\u2014":`<code>${h}</code>`}</td>
    </tr>`,d&&c&&(e+=O(r,a+1,l,s))}return e}function J(t,a,l,s,e,n){let r="";for(let[d,c]of Object.entries(t||{})){let i=l?`${l}.${d}`:d,p=typeof c=="string"?c:c?.label||d,o=typeof c=="object"?c?.description:null,h=typeof c=="object"?c?.groups:null,m=a.get(i)||[],v=h&&Q(h,a,i);if(!m.length&&!v)continue;let $=`group:${i}`,y=n||e.has($),S=s*18;r+=`<tr class="schema-group-row" data-schema-depth="${s}">
      <td colspan="7" style="padding-left:${12+S}px">
        <button type="button" class="text-link schema-toggle" data-schema-toggle="${u($)}" aria-expanded="${y}">${y?"\u25BE":"\u25B8"} <strong>${u(p)}</strong></button>
        ${o?`<span class="muted"> \u2014 ${u(o)}</span>`:""}
      </td>
    </tr>`,y&&(m.length&&(r+=O(m,s+1,e,n)),h&&(r+=J(h,a,i,s+1,e,n)))}return r}function Q(t,a,l){for(let[s,e]of Object.entries(t||{})){let n=`${l}.${s}`;if((a.get(n)||[]).length||e&&typeof e=="object"&&e.groups&&Q(e.groups,a,n))return!0}return!1}function x(t,a,l,s,e){let n=Array.isArray(e?.fields)&&e.fields.length?e.fields:(l.field_order||Object.keys(l.fields)).map(o=>({name:o,path:`/${o}`,label:null,type:l.fields[o]||null,physical_type:l.fields[o]||null,description:null,unit:null,nullable:null,default_value:null})),r=e?.groups||{},d=Object.keys(r).length>0,c=I(n);V(r,"",c);let i=a.state.schemaTree??={expanded:new Set,initialized:!1,query:"",viewMode:d?"group":"raw"};if(!i.initialized){for(let o of c)i.expanded.add(o);i.initialized=!0}let p=()=>{let o=i.query.trim(),h=!!o,m=j(n,o),v="";if(!m.length)v='<tr><td colspan="7" class="muted">\u672A\u627E\u5230\u5339\u914D\u7684\u5B57\u6BB5</td></tr>';else if(d&&i.viewMode==="group"){let b=new Map,f=[];for(let w of m)w.group&&e?.group_labels?.[w.group]?(b.has(w.group)||b.set(w.group,[]),b.get(w.group).push(w)):f.push(w);v=J(r,b,"",0,i.expanded,h),f.length&&(v+=O(f,0,i.expanded,h))}else v=O(m,0,i.expanded,h);let $=[];e?.error&&$.push(`<div class="callout error-callout">${u(e.error)}</div>`),e?.status==="missing"&&$.push('<p class="panel-note">\u5F53\u524D\u6570\u636E\u96C6\u672A\u63D0\u4F9B schema.json\uFF0C\u4EE5\u4E0B\u5C55\u793A\u6765\u81EA index.json \u7684\u57FA\u7840\u5B57\u6BB5\u5217\u8868\u3002</p>'),e?.physical_verified||$.push('<p class="panel-note">\u672C\u5730\u6682\u65E0\u5DF2\u6821\u9A8C Parquet\uFF0C\u5F53\u524D\u4EC5\u5C55\u793A\u76EE\u5F55\u58F0\u660E\uFF0C\u5C1A\u672A\u6838\u5BF9\u7269\u7406\u7C7B\u578B\u3002</p>'),Array.isArray(e?.warnings)&&e.warnings.length&&$.push(`<div class="callout">${e.warnings.map(b=>`<div>${u(b)}</div>`).join("")}</div>`),M(t,`
      <dl class="facts">
        <div class="fact"><dt>\u76EE\u5F55\u8BB0\u5F55\u884C\u6570</dt><dd>${k(s.published_rows)}</dd></div>
        <div class="fact"><dt>\u6807\u7684\u6570</dt><dd>${s.published_instruments==null?"\u89C1\u5355\u5305":k(s.published_instruments)}</dd></div>
        <div class="fact"><dt>\u6807\u7684\u5217</dt><dd>${u(l.instrument_column||"\u65E0")}</dd></div>
        <div class="fact"><dt>\u65F6\u95F4\u5217</dt><dd>${u(l.time_column||"\u65E0")}</dd></div>
      </dl>
      ${$.join("")}
      <div class="action-row" style="margin: 12px 0;">
        <input id="schema-search" type="search" placeholder="\u641C\u7D22\u5B57\u6BB5\u8DEF\u5F84\u3001\u540D\u79F0\u3001\u8BF4\u660E\u3001\u7C7B\u578B\u6216\u5355\u4F4D\u2026" value="${u(i.query)}" style="flex:1; max-width:360px;">
        ${d?`<button type="button" class="button button-small" id="schema-view-toggle">${i.viewMode==="group"?"\u6309\u539F\u59CB\u5B57\u6BB5":"\u6309\u5206\u7EC4\u5C55\u793A"}</button>`:""}
        <button type="button" class="button button-small" id="schema-expand-all">\u5168\u90E8\u5C55\u5F00</button>
        <button type="button" class="button button-small" id="schema-collapse-all">\u5168\u90E8\u6298\u53E0</button>
      </div>
      <div class="table-wrap">
        <table class="data-table schema-tree-table">
          <thead><tr><th>\u5B57\u6BB5\u8DEF\u5F84</th><th>\u540D\u79F0</th><th>\u7C7B\u578B</th><th>\u5355\u4F4D</th><th>\u53EF\u7A7A</th><th>\u8BF4\u660E</th><th>\u9ED8\u8BA4\u503C</th></tr></thead>
          <tbody>${v}</tbody>
        </table>
      </div>
    `);let y=g("#schema-search",t);y.oninput=()=>{let b=y.selectionStart;i.query=y.value,p();let f=g("#schema-search",t);if(f){f.focus();try{f.setSelectionRange(b,b)}catch{}}};let S=g("#schema-view-toggle",t);S&&(S.onclick=()=>{i.viewMode=i.viewMode==="group"?"raw":"group",p()}),g("#schema-expand-all",t).onclick=()=>{i.expanded=new Set(c),p()},g("#schema-collapse-all",t).onclick=()=>{i.expanded=new Set,p()},T("[data-schema-toggle]",t).forEach(b=>{b.onclick=()=>{let f=b.dataset.schemaToggle;i.expanded.has(f)?i.expanded.delete(f):i.expanded.add(f),p()}})};p()}async function ot(t){let a=await t.api("dataset",{scope:t.selection().scope});if(!t.live())return;let{schema:l,schema_definition:s,summary:e}=a,n=t.state.detailTab||"coverage";B.title=q(e),M(g("#view"),`
    <div class="dataset-identity">
      <code class="catalog-code">${u(e.scope)}</code>${D(e.status,C(t,e.status))}
      <button type="button" class="button button-small" id="detail-query">\u67E5\u8BE2\u6570\u636E</button>
    </div>
    <section class="metric-grid metrics-four catalog-detail-metrics" aria-label="\u6570\u636E\u96C6\u5173\u952E\u6307\u6807">
      ${_(`${k(e.local)} / ${k(e.published)}`,"\u672C\u5730 / \u76EE\u5F55\u6570\u636E\u5305")}
      ${_(e.latest_local||"\u2014","\u672C\u5730\u6700\u65B0\u8BB0\u5F55")}
      ${_(e.latest_magnet||"\u2014","\u78C1\u529B\u6570\u636E\u6700\u65B0\u8BB0\u5F55")}
      ${_(P(e.bytes),"\u672C\u5730\u4F53\u79EF")}
    </section>
    <section class="panel dataset-workbench">
      <div class="tabs" role="tablist" aria-label="\u6570\u636E\u96C6\u5DE5\u4F5C\u533A">${[["coverage","\u6570\u636E\u76EE\u5F55"],["fields","\u5B57\u6BB5"]].map(([d,c])=>`<button class="tab ${n===d?"active":""}" data-detail-tab="${d}" role="tab" aria-selected="${n===d}">${c}</button>`).join("")}</div>
      <div id="detail-body" class="tab-body"></div>
    </section>
    <dialog id="download-dialog" class="drawer" aria-labelledby="download-title"></dialog>`),g("#detail-query").onclick=()=>t.navigate("query",{scope:t.selection().scope}),T("[data-detail-tab]").forEach(d=>d.onclick=()=>t.navigate("detail",{tab:d.dataset.detailTab}));let r=g("#detail-body");n==="fields"?x(r,t,l,e,s):await Y(t,r,e)}export{ot as detail};
