// Cookieless. GoatCounter "ignore query strings" OFF.
export const GOATCOUNTER_SITE_CODE=""
const R="/phil8-li/open-resumable-chat-stream",DM="#hero-deck,#demo,.footer-stage",DC=/\/((setup|index)\.md|llms(-full)?\.txt)$/,
D=document,W=window,N=navigator,L=location,U=URLSearchParams,Q=[],S=new Set,P={capture:!0,passive:!0},G="goatcounter",K=["utm_source","utm_medium","utm_campaign","utm_content"],
B=f=>(...a)=>{try{return f(...a)}catch{return!1}},A=(e,f,o,t=D)=>(t.addEventListener(e,f,o),()=>t.removeEventListener(e,f,o)),
l=s=>(s||"").toLowerCase(),k=()=>typeof W[G]?.count=="function",q=s=>D.querySelector(s),ct=clearTimeout,st=setTimeout,H=()=>(W[G]||={}).path=X,
Z=B(()=>[N.doNotTrack,W.doNotTrack,N.msDoNotTrack].includes("1")||N.globalPrivacyControl===!0),
Y=v=>l(v).replace(/^\s*(www\.)?/,"").replace(/[^a-z0-9._-]+/g,"-").replace(/^-+|-+$/g,"").slice(0,32),
X=p=>B(()=>{let s=new U(L.search),m=new U;K.map(u=>{let v=s.get(u)?.trim();v&&m.set(u,v)});return(p||L.pathname).split("?")[0]+(m+""?"?"+m:"")})()||p||"/",
E=B(n=>{n&&!Z()&&(k()?W[G].count({path:n,title:n,event:!0}):C&&Q.length<32&&Q.push(n))}),
J=B((i=0)=>{ct(F);k()?Q.splice(0).map(E):Q.length&&i<12&&(F=st(()=>J(i+1),250))}),
O=n=>n&&!S.has(n)&&(S.add(n),E(n))
let C="",I=0,F=0
export const injectGoatCounter=B((c=GOATCOUNTER_SITE_CODE)=>{if(Z()||!/^[a-z0-9-]+$/i.test(c=(c||"").trim())||q(`script[data-${G}]`))return!1;H();C=c;let s=D.createElement("script");s.defer=s.async=!0;s.src="https://gc.zgo.at/count.js";s.dataset[G]=`https://${c}.${G}.com/count`;s.onload=()=>J();s.onerror=()=>{};D.head.append(s);return!0})
export const initTracking=B((o={})=>{if(I||Z())return!1;I=1;H();injectGoatCounter();let p=new U(L.search),x=p.get(K[0])||B(()=>{let h=new URL(D.referrer).hostname;return h!=L.hostname&&h})();O("source:"+(Y(x)||"direct"));O((x=Y(p.get(K[2])))&&"campaign:"+x);A("click",B(e=>{let t=e.target.closest?.("a[href],[data-copy]");if(!t)return;if(t.href){let h=l(t.pathname).replace(/\/+$/,""),m=h.match(/\.(dmg|zip|tar\.gz|tgz)$/),w;return m?E("download:"+(m[1][0]=="t"?"tarball":m[1])):(w=t.host=="github.com"?(h==R&&!t.hash?"github-repo":(h+"/").startsWith(R+"/releases/")&&"releases"):/\/compare(\/index\.html)?$/.test(h)?"compare":DC.test(h)&&"docs")&&E("click:"+w)}let b=l(t.getAttribute("aria-label")||t.textContent);E("copy:"+(/\binstall\b/.test(b)||/npm install/i.test(t.dataset.copy)?"install-commands":/\b(clone|setup|test|command)/.test(b)?"clone-commands":"snippet"))}),P);let u1,u2,dm=B(e=>{e.target.closest?.(DM)&&(O("demo:interaction"),u1(),u2())});u1=A("pointerdown",dm,P);u2=A("keydown",dm,P);let us=A("scroll",B(()=>{let r=(scrollY+innerHeight)/(D.documentElement.scrollHeight||1);r>=.5&&O("scroll:50");r>=.9&&(O("scroll:90"),us())}),{passive:!0},W),g=o.engageMs??3e4,v=0,a=0,tm,uv,vs=B(()=>{a&&(v+=Date.now()-a,a=0,ct(tm));if(!D.hidden)v>=g?(uv(),O("engaged:30s")):(a=Date.now(),tm=st(vs,g-v))});uv=A("visibilitychange",vs);vs();return!0})
q('script[src*="track.js"]')&&(D.readyState[0]=="c"?initTracking():A("load",initTracking,{once:!0},W))
