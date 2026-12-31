import{D as p,a as n,c as d,d as c,e as z,f as M,h as se,j as G,o as _,s as B}from"./chunk-ZRJ2IIVE.js";var J=1e6,$e={no_data:"\u6682\u65E0\u53EF\u5171\u4EAB\u6570\u636E",waiting_peers:"\u7B49\u5F85\u8282\u70B9",ready:"\u8282\u70B9\u5DF2\u8FDE\u63A5\uFF0C\u7B49\u5F85\u8BF7\u6C42",sharing:"\u6B63\u5728\u4E0A\u4F20",preparing:"\u6B63\u5728\u51C6\u5907\u672C\u5730\u6570\u636E",checking:"\u6B63\u5728\u6821\u9A8C\u5206\u7247",missing_files:"\u6682\u65E0\u53EF\u5171\u4EAB\u6570\u636E",invalid_data:"\u672C\u5730\u6587\u4EF6\u5F02\u5E38",pending_metadata:"\u7F3A\u5C11\u79CD\u5B50\u5143\u6570\u636E"},I=o=>(Number(o)||0)/J;function ne(o){let t=I(o);return t<=0?"0 MB/s":`${t<.1?t.toFixed(3):t.toFixed(2)} MB/s`}function re(o,t){let T=o.scope?t.get(o.scope)||{scope:o.scope}:null,f=T?G(T):"",u=o.name||(o.identity?o.identity.slice(0,12):"\u672C\u5730\u6570\u636E\u5305");return f?`${f} \xB7 ${u}`:u}async function ke(o,t){let T=await o.api("runtime");if(!o.live())return;let f=new Map((o.summary?.datasets||[]).map(e=>[se(e),e]));p(t,`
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
              <td id="peer-candidates-count">${_("neutral","\u672A\u626B\u63CF")}</td>
              <td id="peer-candidates-meta" class="muted">\u70B9\u51FB\u300C\u626B\u63CF\u300D\u89E6\u53D1\u4E00\u6B21 DHT \u67E5\u8BE2</td>
              <td><div class="action-row">
                <button class="button button-small" type="button" id="peer-candidates-refresh">\u626B\u63CF</button>
                <button class="button button-small" type="button" id="peer-candidates-toggle" hidden>\u6536\u8D77</button>
              </div></td>
            </tr>
            <tr id="peer-sec-candidates" hidden><td colspan="4" id="peer-candidates-body"></td></tr>
            <tr>
              <td><strong>\u6765\u6E90 BT \u8FDE\u63A5</strong><span class="cell-sub">\u6309\u8FDE\u63A5\u7EDF\u8BA1\uFF1B\u8FDC\u7AEF\u8BBE\u5907\u6570\u91CF\u65E0\u6CD5\u786E\u8BA4</span></td>
              <td id="peer-sources-count">${_("neutral","\u672A\u67E5\u8BE2")}</td>
              <td id="peer-sources-meta" class="muted">\u5C55\u5F00\u6216\u5237\u65B0\u65F6\u8BFB\u53D6\u6D3B\u8DC3\u8FDE\u63A5</td>
              <td><div class="action-row">
                <button class="button button-small" type="button" id="peer-sources-refresh">\u5237\u65B0</button>
                <button class="button button-small" type="button" id="peer-sources-toggle" hidden>\u6536\u8D77</button>
              </div></td>
            </tr>
            <tr id="peer-sec-sources" hidden><td colspan="4" id="peer-sources-body"></td></tr>
            <tr>
              <td><strong>BT \u4E0B\u8F7D\u8FDE\u63A5</strong><span class="cell-sub">\u6B63\u5728\u4ECE\u672C\u673A\u83B7\u53D6\u6570\u636E\uFF1B\u8FDC\u7AEF\u8BBE\u5907\u6570\u91CF\u65E0\u6CD5\u786E\u8BA4</span></td>
              <td id="peer-downloaders-count">${_("neutral","\u672A\u67E5\u8BE2")}</td>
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
    </section>`);let u=n("#provider-toggle",t),k=n("#provider-limit",t),Q=k.elements.limit,U=k.elements.download_limit,N=n("#provider-priority",t),V=n("#provider-rules",t),ae=n("#metric-download-rate",t),de=n("#metric-upload-rate",t),ie=n("#metric-eligible",t),S=n("#peer-sec-candidates",t),D=n("#peer-sec-sources",t),P=n("#peer-sec-downloaders",t),w=n("#peer-candidates-refresh",t),C=n("#peer-sources-refresh",t),A=n("#peer-downloaders-refresh",t),R=n("#peer-candidates-toggle",t),L=n("#peer-sources-toggle",t),E=n("#peer-downloaders-toggle",t),le=n("#peer-candidates-count",t),ce=n("#peer-sources-count",t),pe=n("#peer-downloaders-count",t),ue=n("#peer-candidates-meta",t),me=n("#peer-sources-meta",t),be=n("#peer-downloaders-meta",t),W=n("#peer-candidates-body",t),ge=n("#peer-sources-body",t),fe=n("#peer-downloaders-body",t),b=!1,H=!1,F=!1,q=!1,O=!1,X,Z,x,ee=!1;function i(e,s){e.textContent!==s&&(e.textContent=s)}function te(e){if(!o.live())return;let{provision:s,settings:a}=e;b=e.provider;let h=!b&&a.auto_seed===!1;i(n("#provider-state",t),b?"\u540E\u53F0\u5171\u4EAB\u5DF2\u5F00\u542F":h?"\u540E\u53F0\u5171\u4EAB\u5DF2\u6682\u505C":"\u540E\u53F0\u5171\u4EAB\u672A\u5F00\u542F");let g=n("#provider-message",t),l=h?e.upload_rate>0?"\u4E0B\u8F7D\u4EFB\u52A1\u4ECD\u53EF\u5206\u4EAB\u5DF2\u4E0B\u8F7D\u7684\u5206\u7247\u3002":"":$e[s.status]||s.message||"";i(g,l),g.hidden=!l;let m=n("#provider-status .dot",t),r=`dot ${b?"good":"neutral"}`;m.className!==r&&(m.className=r),i(ae,ne(e.download_rate)),i(de,ne(e.upload_rate)),i(ie,c(s.eligible)),i(u,b?"\u6682\u505C\u5171\u4EAB":"\u5F00\u542F\u5171\u4EAB"),u.classList.toggle("button-primary",!b),u.disabled=H,F||(Q.value=I(a.upload_limit),U.value=I(a.download_limit));let oe=e.upload_limit_mode==="downloading",Y=e.effective_upload_limit;i(n("#effective-upload-limit",t),oe?"\u4E0D\u9650\u901F\uFF08\u4E0B\u8F7D\u4E2D\uFF09":Y===0?"\u4E0D\u9650\u901F":`${I(Y)} MB/s`);let j=B([{title:"IP \u5730\u5740",render:y=>`<code>${d(y.ip)}</code>`},{title:"\u4F18\u5148\u7EA7",render:y=>y.enabled?y.level==="high"?"\u9AD8":"\u666E\u901A":"\u5DF2\u505C\u7528"},{title:"\u64CD\u4F5C",render:y=>`<button class="text-link" type="button" data-remove-ip="${d(y.ip)}" aria-label="\u5220\u9664 ${d(y.ip)}">\u5220\u9664</button>`}],a.priority_rules,"\u6682\u65E0\u4F18\u5148 IP");j!==X&&(p(V,j),X=j);let we=oe?"\u4E0B\u8F7D\u671F\u95F4\uFF0CIP \u4F18\u5148\u6548\u679C\u53EF\u80FD\u4E0D\u660E\u663E\u3002":Y===0?"\u8BBE\u7F6E\u4E0A\u4F20\u603B\u9650\u901F\u540E\uFF0C\u4F18\u5148\u7EA7\u53C2\u4E0E\u5E26\u5BBD\u5206\u914D\u3002":"";i(n("#priority-note",t),we+"\u89C4\u5219\u53D8\u66F4\u5728\u8282\u70B9\u91CD\u8FDE\u540E\u751F\u6548\u3002")}function he(e){let s=Math.max(0,Number(e)||0);return s<60?`${s} \u79D2\u524D`:`${Math.floor(s/60)} \u5206\u949F\u524D`}function v(e,s,a){e.hidden=!a,s.hidden=!1,i(s,a?"\u6536\u8D77":"\u5C55\u5F00")}function ye(e){if(!o.live())return;let s=Array.isArray(e?.download_peers)?e.download_peers:[],a=Array.isArray(e?.peers)?e.peers:[],h=e?.download_machine_count_known===!0;p(ce,_(s.length&&!h?"neutral":s.length?"complete":"neutral",h?`${c(e?.download_machine_count||0)} \u53F0\u8BBE\u5907`:"\u8BBE\u5907\u6570\u672A\u77E5")),i(me,s.length?`${c(e.download_connection_count)} \u6761 BT \u8FDE\u63A5 \xB7 \u5408\u8BA1\u4E0B\u8F7D ${M(e.total_download_rate)}`:"\u5F53\u524D\u6CA1\u6709\u5DF2\u8FDE\u63A5\u7684\u6765\u6E90 BT \u8FDE\u63A5");let g=B([{title:"\u8FDE\u63A5\u7AEF\u70B9",render:r=>`<code>${d(r.endpoint||r.ip)}</code>`},{title:"\u6570\u636E\u5305",render:r=>d(re(r,f))},{title:"\u4E0B\u8F7D\u901F\u5EA6",n:!0,render:r=>d(M(r.download_rate))},{title:"\u5DF2\u4E0B\u8F7D",n:!0,render:r=>d(z(r.downloaded))},{title:"\u5BF9\u65B9\u8FDB\u5EA6",n:!0,render:r=>`${Math.floor(Math.min(1,Math.max(0,Number(r.progress)||0))*100)}%`}],s,"\u5F53\u524D\u6CA1\u6709\u5DF2\u8FDE\u63A5\u7684\u6765\u6E90 BT \u8FDE\u63A5\u3002");g!==Z&&(p(ge,g),Z=g);let l=e?.machine_count_known===!0;p(pe,_(a.length&&!l?"neutral":a.length?"complete":"neutral",l?`${c(e?.machine_count||0)} \u53F0\u8BBE\u5907`:"\u8BBE\u5907\u6570\u672A\u77E5")),i(be,a.length?`${c(e.connection_count)} \u6761 BT \u8FDE\u63A5 \xB7 \u5408\u8BA1\u4E0A\u4F20 ${M(e.total_upload_rate)}`:"\u5F53\u524D\u6CA1\u6709\u6B63\u5728\u4ECE\u672C\u673A\u4E0B\u8F7D\u7684 BT \u8FDE\u63A5");let m=B([{title:"\u8FDE\u63A5\u7AEF\u70B9",render:r=>`<code>${d(r.endpoint||r.ip)}</code>`},{title:"\u6570\u636E\u5305",render:r=>d(re(r,f))},{title:"\u4E0A\u4F20\u901F\u5EA6",n:!0,render:r=>d(M(r.upload_rate))},{title:"\u5DF2\u4E0A\u4F20",n:!0,render:r=>d(z(r.uploaded))},{title:"\u5BF9\u65B9\u8FDB\u5EA6",n:!0,render:r=>`${Math.floor(Math.min(1,Math.max(0,Number(r.progress)||0))*100)}%`}],a,"\u5F53\u524D\u6CA1\u6709\u6B63\u5728\u4ECE\u672C\u673A\u4E0B\u8F7D\u7684 BT \u8FDE\u63A5\u3002");m!==x&&(p(fe,m),x=m)}function _e(e){if(!o.live())return;let s=Array.isArray(e?.candidates)?e.candidates:[],a=Number(e?.dht_nodes)||0,h=Number(e?.scopes_scanned)||0;p(le,_(s.length?"complete":"neutral",`${c(e?.candidate_count??s.length)} \u6761\u5730\u5740`)),i(ue,s.length?`DHT ${c(a)} \u8282\u70B9 \xB7 \u626B\u63CF ${c(h)} \u4E2A\u8303\u56F4 \xB7 ${c(s.length)} \u6761\u8BB0\u5F55`:e?.note||`DHT ${c(a)} \u8282\u70B9 \xB7 \u6682\u672A\u53D1\u73B0\u5019\u9009\u8282\u70B9`);let g=B([{title:"\u5019\u9009\u8282\u70B9\uFF08IP:\u7AEF\u53E3\uFF09",render:l=>`<code>${d(l.endpoint||l.ip)}</code>`},{title:"\u6570\u636E\u96C6\u8303\u56F4",render:l=>{let m=l.scope?f.get(l.scope)||{scope:l.scope}:null;return d(m?G(m):"\u2014")}},{title:"\u6700\u8FD1\u54CD\u5E94",n:!0,render:l=>d(he(l.age_seconds))}],s,e?.note||"\u672C\u6B21\u626B\u63CF\u672A\u53D1\u73B0\u63D0\u4F9B\u6570\u636E\u7684\u5019\u9009\u8282\u70B9\u3002");p(W,g)}async function K(){if(!q){q=!0,C.disabled=A.disabled=!0;try{let e=await o.api("upload_peers");ye(e)}finally{q=!1,C.disabled=A.disabled=!1}}}async function ve(){if(!O){O=!0,w.disabled=!0,i(w,"\u626B\u63CF\u4E2D\u2026"),ee||p(W,'<div class="empty-state"><strong>\u6B63\u5728\u901A\u8FC7 DHT \u626B\u63CF\u5019\u9009\u8282\u70B9\uFF08\u7EA6 2\u20133 \u79D2\uFF09\u2026</strong></div>');try{let e=[...f.keys()].slice(0,16),s=await o.act("scan_supply_peers",{scopes:e});ee=!0,_e(s)}finally{O=!1,w.disabled=!1,i(w,"\u626B\u63CF")}}}async function $(){let e=[o.api("runtime").then(s=>te(s))];(!D.hidden||!P.hidden)&&e.push(K()),await Promise.all(e)}return w.onclick=()=>{v(S,R,!0),o.run(ve)},C.onclick=()=>{v(D,L,!0),o.run(K)},A.onclick=()=>{v(P,E,!0),o.run(K)},R.onclick=()=>v(S,R,S.hidden),L.onclick=()=>v(D,L,D.hidden),E.onclick=()=>v(P,E,P.hidden),u.onclick=()=>o.run(async()=>{let e=b?"provider_stop":"provider_start";H=u.disabled=!0;try{await o.act(e,b?{}:{auto:!0})}finally{H=u.disabled=!1}await $()}),k.oninput=()=>{F=!0},k.onsubmit=e=>{e.preventDefault(),o.run(async()=>{await o.act("settings",{upload_limit:Math.round(Q.valueAsNumber*J),download_limit:Math.round(U.valueAsNumber*J)}),F=!1,await $(),o.toast("\u4F20\u8F93\u9650\u901F\u5DF2\u4FDD\u5B58\u3002")})},N.onsubmit=e=>{e.preventDefault(),o.run(async()=>{await o.act("priority_set",{ip:N.elements.ip.value.trim()}),N.reset(),await $()})},V.onclick=e=>{let s=e.target.closest("[data-remove-ip]");s&&o.run(async()=>{await o.act("priority_remove",{ip:s.dataset.removeIp}),await $()})},te(T),$}export{ke as mountTransferSettings};
