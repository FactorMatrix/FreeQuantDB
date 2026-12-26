import{E as p,a as n,c as i,d as c,e as K,f as k,j as Q,n as ie,p as h,t as v,x as de}from"./chunk-RAIEIUPI.js";var U=1e6,Te={no_data:"\u6682\u65E0\u53EF\u5171\u4EAB\u6570\u636E",waiting_peers:"\u7B49\u5F85\u8282\u70B9",ready:"\u8282\u70B9\u5DF2\u8FDE\u63A5\uFF0C\u7B49\u5F85\u8BF7\u6C42",sharing:"\u6B63\u5728\u4E0A\u4F20",preparing:"\u6B63\u5728\u51C6\u5907\u672C\u5730\u6570\u636E",checking:"\u6B63\u5728\u6821\u9A8C\u5206\u7247",missing_files:"\u6682\u65E0\u53EF\u5171\u4EAB\u6570\u636E",invalid_data:"\u672C\u5730\u6587\u4EF6\u5F02\u5E38",pending_metadata:"\u7F3A\u5C11\u79CD\u5B50\u5143\u6570\u636E"},Ne={missing_torrent_metadata:"\u7F3A\u5C11\u79CD\u5B50\u5143\u6570\u636E",invalid_torrent_metadata:"\u79CD\u5B50\u5143\u6570\u636E\u6821\u9A8C\u672A\u901A\u8FC7",file_changed_during_check:"\u6587\u4EF6\u5728\u6821\u9A8C\u671F\u95F4\u53D1\u751F\u53D8\u5316",catalog_invalid:"\u672C\u5730\u6E05\u5355\u6821\u9A8C\u672A\u901A\u8FC7",data_invalid:"\u5206\u7247\u6216\u6587\u4EF6\u6821\u9A8C\u672A\u901A\u8FC7",active_download:"\u540C\u4E00\u6570\u636E\u5305\u6B63\u5728\u4E0B\u8F7D"};function Se(s){return s.reason==="published_but_local_missing"?s.entry?.magnet?ie("missing"):"\u6682\u65E0\u672C\u5730\u6587\u4EF6":Ne[s.reason]||de(s.reason)[0]}var T=s=>(Number(s)||0)/U;function le(s){let t=T(s);return t<=0?"0 MB/s":`${t<.1?t.toFixed(3):t.toFixed(2)} MB/s`}function ce(s,t){let D=s.scope?t.get(s.scope)||{scope:s.scope}:null,f=D?Q(D):"",u=s.name||(s.identity?s.identity.slice(0,12):"\u672C\u5730\u6570\u636E\u5305");return f?`${f} \xB7 ${u}`:u}async function Le(s,t){let D=await s.api("runtime");if(!s.live())return;let f=new Map((s.summary?.datasets||[]).map(e=>[[e.dataset,e.frequency].filter(Boolean).join("/"),e]));p(t,`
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
          <small id="provider-limit-note" class="muted">0 \u8868\u793A\u4E0D\u9650\u901F</small>
          <small>\u5F53\u524D\u603B\u4E0A\u4F20\u4E0A\u9650 <strong id="effective-upload-limit"></strong></small>
          <small id="provider-sharing-note" class="muted">\u63D0\u793A\uFF1A\u4E0B\u8F7D\u57FA\u4E8EBT\u534F\u8BAE\uFF0C\u9650\u5236\u4E0A\u4F20\u901F\u5EA6\u4F1A\u5F71\u54CD\u5F53\u524D\u548C\u540E\u7EED\u7684\u4E0B\u8F7D\u901F\u5EA6\uFF0C\u5EFA\u8BAE\u4FDD\u6301\u4E0A\u4F20\uFF0C\u4E0B\u8F7D\u540E\u7EE7\u7EED\u505A\u79CD\u3002</small>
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
    </section>
    <section class="panel" id="provider-issues" hidden>
      <div class="panel-header"><h2>\u5171\u4EAB\u68C0\u67E5</h2><span id="provider-issue-count" class="panel-meta"></span></div>
      <div id="provider-issue-list"></div>
    </section>`);let u=n("#provider-toggle",t),P=n("#provider-limit",t),V=P.elements.limit,W=P.elements.download_limit,N=n("#provider-priority",t),X=n("#provider-rules",t),S=n("#provider-issues",t),pe=n("#provider-issue-list",S),ue=n("#metric-download-rate",t),me=n("#metric-upload-rate",t),be=n("#metric-eligible",t),B=n("#peer-sec-candidates",t),I=n("#peer-sec-sources",t),A=n("#peer-sec-downloaders",t),_=n("#peer-candidates-refresh",t),C=n("#peer-sources-refresh",t),L=n("#peer-downloaders-refresh",t),R=n("#peer-candidates-toggle",t),q=n("#peer-sources-toggle",t),E=n("#peer-downloaders-toggle",t),ge=n("#peer-candidates-count",t),fe=n("#peer-sources-count",t),he=n("#peer-downloaders-count",t),ye=n("#peer-candidates-meta",t),ve=n("#peer-sources-meta",t),_e=n("#peer-downloaders-meta",t),Z=n("#peer-candidates-body",t),$e=n("#peer-sources-body",t),we=n("#peer-downloaders-body",t),m=!1,H=!1,F=!1,O=!1,j=!1,x,ee,te,se,ne=!1;function d(e,a){e.textContent!==a&&(e.textContent=a)}function oe(e){if(!s.live())return;let{provision:a,settings:l}=e;m=e.provider;let b=!m&&l.auto_seed===!1;d(n("#provider-state",t),m?"\u540E\u53F0\u5171\u4EAB\u5DF2\u5F00\u542F":b?"\u540E\u53F0\u5171\u4EAB\u5DF2\u6682\u505C":"\u540E\u53F0\u5171\u4EAB\u672A\u5F00\u542F");let g=n("#provider-message",t),o=b?e.upload_rate>0?"\u4E0B\u8F7D\u4EFB\u52A1\u4ECD\u53EF\u5206\u4EAB\u5DF2\u4E0B\u8F7D\u7684\u5206\u7247\u3002":"":Te[a.status]||a.message||"";d(g,o),g.hidden=!o;let w=n("#provider-status .dot",t),ae=`dot ${m?"good":"neutral"}`;w.className!==ae&&(w.className=ae),d(ue,le(e.download_rate)),d(me,le(e.upload_rate)),d(be,c(a.eligible)),d(u,m?"\u6682\u505C\u5171\u4EAB":"\u5F00\u542F\u5171\u4EAB"),u.classList.toggle("button-primary",!m),u.disabled=H,F||(V.value=T(l.upload_limit),W.value=T(l.download_limit));let re=e.upload_limit_mode==="downloading",z=e.effective_upload_limit;d(n("#effective-upload-limit",t),re?"\u4E0D\u9650\u901F\uFF08\u4E0B\u8F7D\u4E2D\uFF09":z===0?"\u4E0D\u9650\u901F":`${T(z)} MB/s`);let G=v([{title:"IP \u5730\u5740",render:r=>`<code>${i(r.ip)}</code>`},{title:"\u4F18\u5148\u7EA7",render:r=>r.enabled?r.level==="high"?"\u9AD8":"\u666E\u901A":"\u5DF2\u505C\u7528"},{title:"\u64CD\u4F5C",render:r=>`<button class="text-link" type="button" data-remove-ip="${i(r.ip)}" aria-label="\u5220\u9664 ${i(r.ip)}">\u5220\u9664</button>`}],l.priority_rules,"\u6682\u65E0\u4F18\u5148 IP");G!==x&&(p(X,G),x=G);let Ie=re?"\u4E0B\u8F7D\u671F\u95F4\uFF0CIP \u4F18\u5148\u6548\u679C\u53EF\u80FD\u4E0D\u660E\u663E\u3002":z===0?"\u8BBE\u7F6E\u4E0A\u4F20\u603B\u9650\u901F\u540E\uFF0C\u4F18\u5148\u7EA7\u53C2\u4E0E\u5E26\u5BBD\u5206\u914D\u3002":"";d(n("#priority-note",t),Ie+"\u89C4\u5219\u53D8\u66F4\u5728\u8282\u70B9\u91CD\u8FDE\u540E\u751F\u6548\u3002");let Ae=[...Array.isArray(a?.issues)?a.issues:[],...Array.isArray(e.provider_issues)?e.provider_issues:[]],M=[...new Map(Ae.map(r=>[`${r.entry?.info_hash||r.file||""}/${r.reason}`,r])).values()];S.hidden=M.length===0,d(n("#provider-issue-count",S),M.length>50?`\u5171 ${c(M.length)} \u9879\uFF0C\u663E\u793A\u524D 50 \u9879`:"");let J=M.length?v([{title:"\u6587\u4EF6",render:r=>i(r.entry?.file||r.file||"\u672C\u5730\u6570\u636E\u5305")},{title:"\u72B6\u6001",render:r=>i(Se(r))}],M.slice(0,50)):"";J!==ee&&(p(pe,J),ee=J)}function Me(e){let a=Math.max(0,Number(e)||0);return a<60?`${a} \u79D2\u524D`:`${Math.floor(a/60)} \u5206\u949F\u524D`}function y(e,a,l){e.hidden=!l,a.hidden=!1,d(a,l?"\u6536\u8D77":"\u5C55\u5F00")}function ke(e){if(!s.live())return;let a=Array.isArray(e?.download_peers)?e.download_peers:[],l=Array.isArray(e?.peers)?e.peers:[];p(fe,h(a.length?"complete":"neutral",`${c(e?.download_machine_count||0)} \u53F0`)),d(ve,a.length?`${c(e.download_connection_count)} \u6761\u8FDE\u63A5 \xB7 \u5408\u8BA1\u4E0B\u8F7D ${k(e.total_download_rate)}`:"\u5F53\u524D\u6CA1\u6709\u5DF2\u8FDE\u63A5\u7684\u6765\u6E90\u8282\u70B9");let b=v([{title:"\u6765\u6E90\u8282\u70B9",render:o=>`<code>${i(o.endpoint||o.ip)}</code>`},{title:"\u6570\u636E\u5305",render:o=>i(ce(o,f))},{title:"\u4E0B\u8F7D\u901F\u5EA6",n:!0,render:o=>i(k(o.download_rate))},{title:"\u5DF2\u4E0B\u8F7D",n:!0,render:o=>i(K(o.downloaded))},{title:"\u5BF9\u65B9\u8FDB\u5EA6",n:!0,render:o=>`${Math.floor(Math.min(1,Math.max(0,Number(o.progress)||0))*100)}%`}],a,"\u5F53\u524D\u6CA1\u6709\u5DF2\u8FDE\u63A5\u7684\u6765\u6E90\u8282\u70B9\u3002");b!==te&&(p($e,b),te=b),p(he,h(l.length?"complete":"neutral",`${c(e?.machine_count||0)} \u53F0`)),d(_e,l.length?`${c(e.connection_count)} \u6761\u8FDE\u63A5 \xB7 \u5408\u8BA1\u4E0A\u4F20 ${k(e.total_upload_rate)}`:"\u5F53\u524D\u6CA1\u6709\u6B63\u5728\u4ECE\u672C\u673A\u4E0B\u8F7D\u7684\u673A\u5668");let g=v([{title:"\u4E0B\u8F7D\u673A\u5668",render:o=>`<code>${i(o.endpoint||o.ip)}</code>`},{title:"\u6570\u636E\u5305",render:o=>i(ce(o,f))},{title:"\u4E0A\u4F20\u901F\u5EA6",n:!0,render:o=>i(k(o.upload_rate))},{title:"\u5DF2\u4E0A\u4F20",n:!0,render:o=>i(K(o.uploaded))},{title:"\u5BF9\u65B9\u8FDB\u5EA6",n:!0,render:o=>`${Math.floor(Math.min(1,Math.max(0,Number(o.progress)||0))*100)}%`}],l,"\u5F53\u524D\u6CA1\u6709\u6B63\u5728\u4ECE\u672C\u673A\u4E0B\u8F7D\u7684\u673A\u5668\u3002");g!==se&&(p(we,g),se=g)}function De(e){if(!s.live())return;let a=Array.isArray(e?.candidates)?e.candidates:[],l=Number(e?.dht_nodes)||0,b=Number(e?.scopes_scanned)||0;p(ge,h(a.length?"complete":"neutral",`${c(e?.machine_count||0)} \u53F0`)),d(ye,a.length?`DHT ${c(l)} \u8282\u70B9 \xB7 \u626B\u63CF ${c(b)} \u4E2A\u8303\u56F4 \xB7 ${c(a.length)} \u6761\u8BB0\u5F55`:e?.note||`DHT ${c(l)} \u8282\u70B9 \xB7 \u6682\u672A\u53D1\u73B0\u5019\u9009\u8282\u70B9`);let g=v([{title:"\u5019\u9009\u8282\u70B9\uFF08IP:\u7AEF\u53E3\uFF09",render:o=>`<code>${i(o.endpoint||o.ip)}</code>`},{title:"\u6570\u636E\u96C6\u8303\u56F4",render:o=>{let w=o.scope?f.get(o.scope)||{scope:o.scope}:null;return i(w?Q(w):"\u2014")}},{title:"\u6700\u8FD1\u54CD\u5E94",n:!0,render:o=>i(Me(o.age_seconds))}],a,e?.note||"\u672C\u6B21\u626B\u63CF\u672A\u53D1\u73B0\u63D0\u4F9B\u6570\u636E\u7684\u5019\u9009\u8282\u70B9\u3002");p(Z,g)}async function Y(){if(!O){O=!0,C.disabled=L.disabled=!0;try{let e=await s.api("upload_peers");ke(e)}finally{O=!1,C.disabled=L.disabled=!1}}}async function Pe(){if(!j){j=!0,_.disabled=!0,d(_,"\u626B\u63CF\u4E2D\u2026"),ne||p(Z,'<div class="empty-state"><strong>\u6B63\u5728\u901A\u8FC7 DHT \u626B\u63CF\u5019\u9009\u8282\u70B9\uFF08\u7EA6 2\u20133 \u79D2\uFF09\u2026</strong></div>');try{let e=[...f.keys()].slice(0,16),a=await s.act("scan_supply_peers",{scopes:e});ne=!0,De(a)}finally{j=!1,_.disabled=!1,d(_,"\u626B\u63CF")}}}async function $(){let e=[s.api("runtime").then(a=>oe(a))];(!I.hidden||!A.hidden)&&e.push(Y()),await Promise.all(e)}return _.onclick=()=>{y(B,R,!0),s.run(Pe)},C.onclick=()=>{y(I,q,!0),s.run(Y)},L.onclick=()=>{y(A,E,!0),s.run(Y)},R.onclick=()=>y(B,R,B.hidden),q.onclick=()=>y(I,q,I.hidden),E.onclick=()=>y(A,E,A.hidden),u.onclick=()=>s.run(async()=>{let e=m?"provider_stop":"provider_start";H=u.disabled=!0;try{await s.act(e,m?{}:{auto:!0})}finally{H=u.disabled=!1}await $()}),P.oninput=()=>{F=!0},P.onsubmit=e=>{e.preventDefault(),s.run(async()=>{await s.act("settings",{upload_limit:Math.round(V.valueAsNumber*U),download_limit:Math.round(W.valueAsNumber*U)}),F=!1,await $(),s.toast("\u4F20\u8F93\u9650\u901F\u5DF2\u4FDD\u5B58\u3002")})},N.onsubmit=e=>{e.preventDefault(),s.run(async()=>{await s.act("priority_set",{ip:N.elements.ip.value.trim()}),N.reset(),await $()})},X.onclick=e=>{let a=e.target.closest("[data-remove-ip]");a&&s.run(async()=>{await s.act("priority_remove",{ip:a.dataset.removeIp}),await $()})},oe(D),$}export{Le as mountTransferSettings};
