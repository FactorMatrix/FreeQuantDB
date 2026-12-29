import{D as c,a as n,c as a,d as l,e as j,f as w,h as oe,j as z,o as h,s as M}from"./chunk-OYMIDVPG.js";var G=1e6,we={no_data:"\u6682\u65E0\u53EF\u5171\u4EAB\u6570\u636E",waiting_peers:"\u7B49\u5F85\u8282\u70B9",ready:"\u8282\u70B9\u5DF2\u8FDE\u63A5\uFF0C\u7B49\u5F85\u8BF7\u6C42",sharing:"\u6B63\u5728\u4E0A\u4F20",preparing:"\u6B63\u5728\u51C6\u5907\u672C\u5730\u6570\u636E",checking:"\u6B63\u5728\u6821\u9A8C\u5206\u7247",missing_files:"\u6682\u65E0\u53EF\u5171\u4EAB\u6570\u636E",invalid_data:"\u672C\u5730\u6587\u4EF6\u5F02\u5E38",pending_metadata:"\u7F3A\u5C11\u79CD\u5B50\u5143\u6570\u636E"},I=o=>(Number(o)||0)/G;function ne(o){let t=I(o);return t<=0?"0 MB/s":`${t<.1?t.toFixed(3):t.toFixed(2)} MB/s`}function re(o,t){let k=o.scope?t.get(o.scope)||{scope:o.scope}:null,g=k?z(k):"",p=o.name||(o.identity?o.identity.slice(0,12):"\u672C\u5730\u6570\u636E\u5305");return g?`${g} \xB7 ${p}`:p}async function Pe(o,t){let k=await o.api("runtime");if(!o.live())return;let g=new Map((o.summary?.datasets||[]).map(e=>[oe(e),e]));c(t,`
    <div class="ops-workspace ops-provision">
      <section class="panel" id="provider-status" aria-label="\u5171\u4EAB\u8BBE\u7F6E">
        <div class="panel-header">
          <div class="ops-provider-state"><h2><i class="dot" aria-hidden="true"></i><span id="provider-state"></span></h2><p id="provider-message" class="muted"></p></div>
          <button class="button" type="button" id="provider-toggle" aria-describedby="provider-sharing-note"></button>
        </div>
        <div class="metric-grid" id="provider-metrics">
          <article class="metric-card"><span>\u4E0B\u8F7D\u901F\u5EA6</span><strong id="metric-download-rate">0 MB/s</strong></article>
          <article class="metric-card"><span>\u4E0A\u4F20\u901F\u5EA6</span><strong id="metric-upload-rate">0 MB/s</strong></article>
          <article class="metric-card"><span>\u53EF\u5171\u4EAB\u6570\u636E\u5305</span><strong id="metric-eligible">0</strong></article>
        </div>
        <div class="panel-body ops-provider-limit">
          <form id="provider-limit" class="form-row">
            <label>\u603B\u4E0B\u8F7D\u4E0A\u9650\uFF08MB/s\uFF09<input name="download_limit" type="number" min="0" max="2147.483647" step="0.000001" required aria-describedby="provider-limit-note"></label>
            <label>\u7EAF\u505A\u79CD\u603B\u4E0A\u4F20\u4E0A\u9650\uFF08MB/s\uFF09<input name="limit" type="number" min="0" max="2147.483647" step="0.000001" required aria-describedby="provider-limit-note"></label>
            <button class="button button-primary">\u4FDD\u5B58\u9650\u901F</button>
          </form>
          <small id="provider-limit-note" class="muted">0 \u8868\u793A\u4E0D\u9650\u901F\uFF08\u9ED8\u8BA4\u4E0D\u9650\u901F\uFF1B\u5355\u4F4D MB/s\uFF0C1 MB/s = 1,000,000 B/s\uFF09</small>
          <small>\u5F53\u524D\u603B\u4E0A\u4F20\u4E0A\u9650 <strong id="effective-upload-limit"></strong></small>
          <small id="provider-sharing-note" class="muted">\u63D0\u793A\uFF1AFreeQuantDB \u57FA\u4E8E BT/P2P \u534F\u8BAE\uFF0C\u9ED8\u8BA4\u5F00\u542F\u540E\u53F0\u5171\u4EAB\u4E14\u9ED8\u8BA4\u4E0D\u9650\u901F\u4E0A\u4F20\uFF08\u4E0D\u9650\u5236\u505A\u79CD\u65F6\u95F4\u4E0E\u5206\u4EAB\u7387\uFF09\uFF0C\u5173\u95ED\u7F51\u9875\u6216\u9000\u51FA\u7EC8\u7AEF\u540E\u540E\u53F0\u4ECD\u4F1A\u6301\u7EED\u505A\u79CD\u5E76\u6D88\u8017\u4E0A\u4F20\u6D41\u91CF\u3002\u53EF\u968F\u65F6\u5728\u6B64\u6682\u505C\u5171\u4EAB\u6216\u8C03\u6574\u4E0A\u4F20\u4E0A\u9650\u3002</small>
        </div>
      </section>
      <section class="panel ops-ip-rules">
        <div class="panel-header"><h2>IP \u4E0A\u4F20\u4F18\u5148</h2></div>
        <div class="panel-body">
          <form id="provider-priority" class="form-row">
            <label>\u8282\u70B9 IP<input name="ip" required autocomplete="off" placeholder="IPv4 \u6216 IPv6"></label>
            <button class="button button-primary">\u6DFB\u52A0\u4F18\u5148 IP</button>
          </form>
        </div>
        <div id="provider-rules"></div>
        <p class="panel-note" id="priority-note">\u89C4\u5219\u53D8\u66F4\u5728\u8282\u70B9\u91CD\u8FDE\u540E\u751F\u6548\u3002</p>
      </section>
    </div>
    <section class="panel" id="provider-peers-panel" aria-label="\u4E0B\u8F7D\u8282\u70B9\u770B\u677F">
      <div class="panel-header">
        <div>
          <h2>\u4E0B\u8F7D\u8282\u70B9\u770B\u677F</h2>
          <p class="muted">\u6309\u9700\u67E5\u8BE2\uFF0C\u9ED8\u8BA4\u4E0D\u8BF7\u6C42\u540E\u53F0\u3002</p>
        </div>
      </div>
      <div class="table-scroll">
        <table>
          <thead><tr>
            <th scope="col">\u8282\u70B9\u7C7B\u578B</th>
            <th scope="col">\u6570\u91CF</th>
            <th scope="col">\u6458\u8981</th>
            <th scope="col">\u64CD\u4F5C</th>
          </tr></thead>
          <tbody>
            <tr>
              <td><strong>\u5019\u9009\u8282\u70B9</strong><span class="cell-sub">DHT \u53D1\u73B0\u7684\u53EF\u4F9B\u79CD\u8282\u70B9</span></td>
              <td id="peer-candidates-count">${h("neutral","\u672A\u626B\u63CF")}</td>
              <td id="peer-candidates-meta" class="muted">\u70B9\u51FB\u300C\u626B\u63CF\u300D\u89E6\u53D1\u4E00\u6B21 DHT \u67E5\u8BE2</td>
              <td><div class="action-row">
                <button class="button button-small" type="button" id="peer-candidates-refresh">\u626B\u63CF</button>
                <button class="button button-small" type="button" id="peer-candidates-toggle" hidden>\u6536\u8D77</button>
              </div></td>
            </tr>
            <tr id="peer-sec-candidates" hidden><td colspan="4" id="peer-candidates-body"></td></tr>
            <tr>
              <td><strong>\u6765\u6E90\u8282\u70B9</strong><span class="cell-sub">\u5F53\u524D\u5DF2\u8FDE\u63A5\u3001\u672C\u673A\u53EF\u4E0B\u8F7D</span></td>
              <td id="peer-sources-count">${h("neutral","\u672A\u67E5\u8BE2")}</td>
              <td id="peer-sources-meta" class="muted">\u5C55\u5F00\u6216\u5237\u65B0\u65F6\u8BFB\u53D6\u6D3B\u8DC3\u8FDE\u63A5</td>
              <td><div class="action-row">
                <button class="button button-small" type="button" id="peer-sources-refresh">\u5237\u65B0</button>
                <button class="button button-small" type="button" id="peer-sources-toggle" hidden>\u6536\u8D77</button>
              </div></td>
            </tr>
            <tr id="peer-sec-sources" hidden><td colspan="4" id="peer-sources-body"></td></tr>
            <tr>
              <td><strong>\u4E0B\u8F7D\u673A\u5668</strong><span class="cell-sub">\u5F53\u524D\u6B63\u4ECE\u672C\u673A\u62C9\u53D6\u6570\u636E</span></td>
              <td id="peer-downloaders-count">${h("neutral","\u672A\u67E5\u8BE2")}</td>
              <td id="peer-downloaders-meta" class="muted">\u5C55\u5F00\u6216\u5237\u65B0\u65F6\u8BFB\u53D6\u6D3B\u8DC3\u8FDE\u63A5</td>
              <td><div class="action-row">
                <button class="button button-small" type="button" id="peer-downloaders-refresh">\u5237\u65B0</button>
                <button class="button button-small" type="button" id="peer-downloaders-toggle" hidden>\u6536\u8D77</button>
              </div></td>
            </tr>
            <tr id="peer-sec-downloaders" hidden><td colspan="4" id="peer-downloaders-body"></td></tr>
          </tbody>
        </table>
      </div>
    </section>`);let p=n("#provider-toggle",t),D=n("#provider-limit",t),J=D.elements.limit,K=D.elements.download_limit,N=n("#provider-priority",t),U=n("#provider-rules",t),ae=n("#metric-download-rate",t),de=n("#metric-upload-rate",t),ie=n("#metric-eligible",t),S=n("#peer-sec-candidates",t),P=n("#peer-sec-sources",t),B=n("#peer-sec-downloaders",t),v=n("#peer-candidates-refresh",t),T=n("#peer-sources-refresh",t),C=n("#peer-downloaders-refresh",t),A=n("#peer-candidates-toggle",t),R=n("#peer-sources-toggle",t),L=n("#peer-downloaders-toggle",t),le=n("#peer-candidates-count",t),ce=n("#peer-sources-count",t),pe=n("#peer-downloaders-count",t),ue=n("#peer-candidates-meta",t),me=n("#peer-sources-meta",t),be=n("#peer-downloaders-meta",t),V=n("#peer-candidates-body",t),ge=n("#peer-sources-body",t),fe=n("#peer-downloaders-body",t),u=!1,E=!1,F=!1,H=!1,q=!1,W,X,Z,x=!1;function d(e,r){e.textContent!==r&&(e.textContent=r)}function ee(e){if(!o.live())return;let{provision:r,settings:i}=e;u=e.provider;let m=!u&&i.auto_seed===!1;d(n("#provider-state",t),u?"\u540E\u53F0\u5171\u4EAB\u5DF2\u5F00\u542F":m?"\u540E\u53F0\u5171\u4EAB\u5DF2\u6682\u505C":"\u540E\u53F0\u5171\u4EAB\u672A\u5F00\u542F");let b=n("#provider-message",t),s=m?e.upload_rate>0?"\u4E0B\u8F7D\u4EFB\u52A1\u4ECD\u53EF\u5206\u4EAB\u5DF2\u4E0B\u8F7D\u7684\u5206\u7247\u3002":"":we[r.status]||r.message||"";d(b,s),b.hidden=!s;let $=n("#provider-status .dot",t),te=`dot ${u?"good":"neutral"}`;$.className!==te&&($.className=te),d(ae,ne(e.download_rate)),d(de,ne(e.upload_rate)),d(ie,l(r.eligible)),d(p,u?"\u6682\u505C\u5171\u4EAB":"\u5F00\u542F\u5171\u4EAB"),p.classList.toggle("button-primary",!u),p.disabled=E,F||(J.value=I(i.upload_limit),K.value=I(i.download_limit));let se=e.upload_limit_mode==="downloading",Q=e.effective_upload_limit;d(n("#effective-upload-limit",t),se?"\u4E0D\u9650\u901F\uFF08\u4E0B\u8F7D\u4E2D\uFF09":Q===0?"\u4E0D\u9650\u901F":`${I(Q)} MB/s`);let Y=M([{title:"IP \u5730\u5740",render:f=>`<code>${a(f.ip)}</code>`},{title:"\u4F18\u5148\u7EA7",render:f=>f.enabled?f.level==="high"?"\u9AD8":"\u666E\u901A":"\u5DF2\u505C\u7528"},{title:"\u64CD\u4F5C",render:f=>`<button class="text-link" type="button" data-remove-ip="${a(f.ip)}" aria-label="\u5220\u9664 ${a(f.ip)}">\u5220\u9664</button>`}],i.priority_rules,"\u6682\u65E0\u4F18\u5148 IP");Y!==W&&(c(U,Y),W=Y);let $e=se?"\u4E0B\u8F7D\u671F\u95F4\uFF0CIP \u4F18\u5148\u6548\u679C\u53EF\u80FD\u4E0D\u660E\u663E\u3002":Q===0?"\u8BBE\u7F6E\u4E0A\u4F20\u603B\u9650\u901F\u540E\uFF0C\u4F18\u5148\u7EA7\u53C2\u4E0E\u5E26\u5BBD\u5206\u914D\u3002":"";d(n("#priority-note",t),$e+"\u89C4\u5219\u53D8\u66F4\u5728\u8282\u70B9\u91CD\u8FDE\u540E\u751F\u6548\u3002")}function he(e){let r=Math.max(0,Number(e)||0);return r<60?`${r} \u79D2\u524D`:`${Math.floor(r/60)} \u5206\u949F\u524D`}function y(e,r,i){e.hidden=!i,r.hidden=!1,d(r,i?"\u6536\u8D77":"\u5C55\u5F00")}function ye(e){if(!o.live())return;let r=Array.isArray(e?.download_peers)?e.download_peers:[],i=Array.isArray(e?.peers)?e.peers:[];c(ce,h(r.length?"complete":"neutral",`${l(e?.download_machine_count||0)} \u53F0`)),d(me,r.length?`${l(e.download_connection_count)} \u6761\u8FDE\u63A5 \xB7 \u5408\u8BA1\u4E0B\u8F7D ${w(e.total_download_rate)}`:"\u5F53\u524D\u6CA1\u6709\u5DF2\u8FDE\u63A5\u7684\u6765\u6E90\u8282\u70B9");let m=M([{title:"\u6765\u6E90\u8282\u70B9",render:s=>`<code>${a(s.endpoint||s.ip)}</code>`},{title:"\u6570\u636E\u5305",render:s=>a(re(s,g))},{title:"\u4E0B\u8F7D\u901F\u5EA6",n:!0,render:s=>a(w(s.download_rate))},{title:"\u5DF2\u4E0B\u8F7D",n:!0,render:s=>a(j(s.downloaded))},{title:"\u5BF9\u65B9\u8FDB\u5EA6",n:!0,render:s=>`${Math.floor(Math.min(1,Math.max(0,Number(s.progress)||0))*100)}%`}],r,"\u5F53\u524D\u6CA1\u6709\u5DF2\u8FDE\u63A5\u7684\u6765\u6E90\u8282\u70B9\u3002");m!==X&&(c(ge,m),X=m),c(pe,h(i.length?"complete":"neutral",`${l(e?.machine_count||0)} \u53F0`)),d(be,i.length?`${l(e.connection_count)} \u6761\u8FDE\u63A5 \xB7 \u5408\u8BA1\u4E0A\u4F20 ${w(e.total_upload_rate)}`:"\u5F53\u524D\u6CA1\u6709\u6B63\u5728\u4ECE\u672C\u673A\u4E0B\u8F7D\u7684\u673A\u5668");let b=M([{title:"\u4E0B\u8F7D\u673A\u5668",render:s=>`<code>${a(s.endpoint||s.ip)}</code>`},{title:"\u6570\u636E\u5305",render:s=>a(re(s,g))},{title:"\u4E0A\u4F20\u901F\u5EA6",n:!0,render:s=>a(w(s.upload_rate))},{title:"\u5DF2\u4E0A\u4F20",n:!0,render:s=>a(j(s.uploaded))},{title:"\u5BF9\u65B9\u8FDB\u5EA6",n:!0,render:s=>`${Math.floor(Math.min(1,Math.max(0,Number(s.progress)||0))*100)}%`}],i,"\u5F53\u524D\u6CA1\u6709\u6B63\u5728\u4ECE\u672C\u673A\u4E0B\u8F7D\u7684\u673A\u5668\u3002");b!==Z&&(c(fe,b),Z=b)}function ve(e){if(!o.live())return;let r=Array.isArray(e?.candidates)?e.candidates:[],i=Number(e?.dht_nodes)||0,m=Number(e?.scopes_scanned)||0;c(le,h(r.length?"complete":"neutral",`${l(e?.machine_count||0)} \u53F0`)),d(ue,r.length?`DHT ${l(i)} \u8282\u70B9 \xB7 \u626B\u63CF ${l(m)} \u4E2A\u8303\u56F4 \xB7 ${l(r.length)} \u6761\u8BB0\u5F55`:e?.note||`DHT ${l(i)} \u8282\u70B9 \xB7 \u6682\u672A\u53D1\u73B0\u5019\u9009\u8282\u70B9`);let b=M([{title:"\u5019\u9009\u8282\u70B9\uFF08IP:\u7AEF\u53E3\uFF09",render:s=>`<code>${a(s.endpoint||s.ip)}</code>`},{title:"\u6570\u636E\u96C6\u8303\u56F4",render:s=>{let $=s.scope?g.get(s.scope)||{scope:s.scope}:null;return a($?z($):"\u2014")}},{title:"\u6700\u8FD1\u54CD\u5E94",n:!0,render:s=>a(he(s.age_seconds))}],r,e?.note||"\u672C\u6B21\u626B\u63CF\u672A\u53D1\u73B0\u63D0\u4F9B\u6570\u636E\u7684\u5019\u9009\u8282\u70B9\u3002");c(V,b)}async function O(){if(!H){H=!0,T.disabled=C.disabled=!0;try{let e=await o.api("upload_peers");ye(e)}finally{H=!1,T.disabled=C.disabled=!1}}}async function _e(){if(!q){q=!0,v.disabled=!0,d(v,"\u626B\u63CF\u4E2D\u2026"),x||c(V,'<div class="empty-state"><strong>\u6B63\u5728\u901A\u8FC7 DHT \u626B\u63CF\u5019\u9009\u8282\u70B9\uFF08\u7EA6 2\u20133 \u79D2\uFF09\u2026</strong></div>');try{let e=[...g.keys()].slice(0,16),r=await o.act("scan_supply_peers",{scopes:e});x=!0,ve(r)}finally{q=!1,v.disabled=!1,d(v,"\u626B\u63CF")}}}async function _(){let e=[o.api("runtime").then(r=>ee(r))];(!P.hidden||!B.hidden)&&e.push(O()),await Promise.all(e)}return v.onclick=()=>{y(S,A,!0),o.run(_e)},T.onclick=()=>{y(P,R,!0),o.run(O)},C.onclick=()=>{y(B,L,!0),o.run(O)},A.onclick=()=>y(S,A,S.hidden),R.onclick=()=>y(P,R,P.hidden),L.onclick=()=>y(B,L,B.hidden),p.onclick=()=>o.run(async()=>{let e=u?"provider_stop":"provider_start";E=p.disabled=!0;try{await o.act(e,u?{}:{auto:!0})}finally{E=p.disabled=!1}await _()}),D.oninput=()=>{F=!0},D.onsubmit=e=>{e.preventDefault(),o.run(async()=>{await o.act("settings",{upload_limit:Math.round(J.valueAsNumber*G),download_limit:Math.round(K.valueAsNumber*G)}),F=!1,await _(),o.toast("\u4F20\u8F93\u9650\u901F\u5DF2\u4FDD\u5B58\u3002")})},N.onsubmit=e=>{e.preventDefault(),o.run(async()=>{await o.act("priority_set",{ip:N.elements.ip.value.trim()}),N.reset(),await _()})},U.onclick=e=>{let r=e.target.closest("[data-remove-ip]");r&&o.run(async()=>{await o.act("priority_remove",{ip:r.dataset.removeIp}),await _()})},ee(k),_}export{Pe as mountTransferSettings};
