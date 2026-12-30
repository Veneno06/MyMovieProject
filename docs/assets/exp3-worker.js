/* 실험 3. 전체 색인은 이 작업 스레드에서만 읽고, 선택한 연도까지 다시 계산한다. */
'use strict';
importScripts('exp1-model.js');
const {FORMULA,CONFIG}=self.Exp1Model;
const text=x=>String(x??'').trim(), year=s=>Number(s.slice(0,4));
const finite=Number.isFinite;
function iso(s){
  const m=/^(\d{4})[-./]?(\d\d)[-./]?(\d\d)$/.exec(text(s));
  if(!m)return '';
  const d=m.slice(1).join('-'),t=Date.parse(d+'T00:00:00Z');
  return finite(t)&&new Date(t).toISOString().startsWith(d)?d:'';
}
function median(v){
  if(!v.length)return null;
  const x=v.slice().sort((a,b)=>a-b),k=x.length>>1;
  return x.length%2?x[k]:(x[k-1]+x[k])/2;
}
// 실험 1과 같은 국내 영화, 중복 코드, 실제 날짜 및 연간 분모. ID 없는 배역은 연결하지 않는다.
function prepare(raw){
  if(!Array.isArray(raw)||!raw.length)throw Error('영화 목록 형식을 확인해 주세요.');
  const uni=new Map(),today=new Date(Date.now()+9*3600000).toISOString().slice(0,10);
  for(const f of raw){
    if(!CONFIG.domesticNations.includes(text(f.nation)))continue;
    const date=iso(f.openDt),id=text(f.movieCd)||('title:'+text(f.movieNm)+'|'+date);
    const au=Number(text(f.audiAcc).replace(/,/g,'')),aud=finite(au)?au:0;
    const cast=Array.isArray(f.actors)?f.actors:[],old=uni.get(id);
    if(!old||aud>old.aud||(!old.cast.length&&cast.length))uni.set(id,{id,date,aud,title:text(f.movieNm)||id,cast});
  }
  const fs=[...uni.values()].filter(f=>f.date&&f.date<=today).sort((a,b)=>a.date.localeCompare(b.date)||a.id.localeCompare(b.id));
  if(!fs.length)throw Error('관측 가능한 국내 영화가 없습니다.');
  const sums=new Map(),years=new Set();
  for(const f of fs){
    const y=year(f.date);years.add(y);
    if(f.aud>0)sums.set(y,(sums.get(y)||0)+f.aud);
    const known=new Map();f.partial=false;
    for(const b of f.cast){
      const id=text(b?.id);
      if(!id){f.partial=true;continue;}
      if(!known.has(id))known.set(id,text(b.name)||id);
    }
    f.cast=[...known].map(([id,name])=>({id,name}));
  }
  for(const f of fs)f.w=FORMULA.market(f.aud,sums.get(year(f.date)));
  return {fs,years:[...years]};
}
// 표준화한 다섯 관계 특성의 상관행렬을 Jacobi 회전으로 대각화한다.
// 가장 큰 두 고윳값의 고유벡터에 사영한다. 관객수·성과 지수는 좌표 학습에서 제외한다.
function project(actors){
  const rows=actors.filter(a=>a.days>=2),n=rows.length,k=5;
  if(n<2)return {n,variance:[0,0],axes:[]};
  const x=rows.map(a=>[Math.log1p(a.peers),Math.log1p(a.days),a.repeat/a.peers,
    a.squares/(a.strength*a.strength),a.neighbor/a.peers]);
  for(let j=0;j<k;j++){
    const m=x.reduce((s,v)=>s+v[j],0)/n,sd=Math.sqrt(x.reduce((s,v)=>s+(v[j]-m)**2,0)/n);
    for(const v of x)v[j]=sd?(v[j]-m)/sd:0;
  }
  const mat=fn=>Array.from({length:k},(_,i)=>Array.from({length:k},(_,j)=>fn(i,j)));
  const c=mat((i,j)=>x.reduce((s,v)=>s+v[i]*v[j],0)/n),e=mat((i,j)=>+(i===j));
  for(let iter=0;iter<200;iter++){
    let p=0,q=1;
    for(let i=0;i<k;i++)for(let j=i+1;j<k;j++)if(Math.abs(c[i][j])>Math.abs(c[p][q])){p=i;q=j;}
    if(Math.abs(c[p][q])<1e-12)break;
    const phi=0.5*Math.atan2(2*c[p][q],c[p][p]-c[q][q]),co=Math.cos(phi),si=Math.sin(phi);
    const turn=(a,b)=>[co*a+si*b,-si*a+co*b];
    for(let i=0;i<k;i++){
      [c[i][p],c[i][q]]=turn(c[i][p],c[i][q]);
      [e[i][p],e[i][q]]=turn(e[i][p],e[i][q]);
    }
    for(let j=0;j<k;j++)[c[p][j],c[q][j]]=turn(c[p][j],c[q][j]);
  }
  const vals=c.map((v,i)=>Math.max(0,v[i])),total=vals.reduce((s,v)=>s+v,0);
  const idx=vals.map((_,i)=>i).sort((i,j)=>vals[j]-vals[i]).slice(0,2);
  const axes=idx.map(j=>{
    const v=e.map(row=>row[j]),peak=v.reduce((a,b)=>Math.abs(a)>=Math.abs(b)?a:b);
    return v.map(t=>peak<0?-t:t);
  });
  rows.forEach((a,i)=>{a.xy=axes.map(ax=>ax.reduce((s,t,j)=>s+t*x[i][j],0));});
  return {n,variance:idx.map(i=>total?vals[i]/total:0),axes};
}
function build(input,end){
  const src=input.fs.filter(f=>!end||year(f.date)<=end);
  if(!src.length)throw Error('종료 연도를 확인해 주세요.');
  const ids=new Map(),actors=[];
  function actor(b){
    if(!ids.has(b.id)){
      ids.set(b.id,actors.length);
      actors.push({id:b.id,name:b.name,films:[],days:0,measured:0,daySum:0,n:0,sum:0,peers:0,
        repeat:0,strength:0,squares:0,neighbor:0,incoming:[],outgoing:[],xy:null});
    }
    return ids.get(b.id);
  }
  const movies=src.map((f,i)=>({id:f.id,title:f.title,date:f.date,w:f.w,partial:f.partial,i,
    cast:f.cast.map(actor),prior:[],edges:0,hits:0,delta:null}));
  const N=actors.length||1;
  if(N*N>Number.MAX_SAFE_INTEGER)throw Error('배우 ID 수가 지원 범위를 넘었습니다.');
  const key=(a,b)=>Math.min(a,b)*N+Math.max(a,b);
  function eachPair(f,fn){
    const v=f.cast;
    for(let i=0;i<v.length-1;i++)for(let j=i+1;j<v.length;j++)fn(key(v[i],v[j]),i,j);
  }
  // 한 번 등장한 쌍은 객체로 보관하지 않는다. 같은 날의 중복도 이후 날짜별로 다시 합친다.
  let keys=new Float64Array(movies.reduce((s,f)=>s+f.cast.length*(f.cast.length-1)/2,0)),pos=0;
  for(const f of movies)eachPair(f,k=>{keys[pos++]=k;});
  keys.sort();
  const tracked=new Map();let distinct=0;
  for(let i=0;i<keys.length;){
    const k=keys[i],a=Math.floor(k/N),b=k%N;let j=i+1;
    while(j<keys.length&&keys[j]===k)j++;
    actors[a].peers++;actors[b].peers++;distinct++;
    if(j>i+1)tracked.set(k,{a,b,n:0,sum:0,history:[]});
    i=j;
  }
  for(const a of actors)a.strength=a.squares=a.peers;
  for(let i=0;i<keys.length;i++)if(!i||keys[i]!==keys[i-1]){
    const a=actors[Math.floor(keys[i]/N)],b=actors[keys[i]%N];
    a.neighbor+=Math.log1p(b.peers);b.neighbor+=Math.log1p(a.peers);
  }
  keys=null;
  function score(p,a){
    if(!p.n||a.n<=p.n)return null;
    const z=FORMULA.synergy(p.sum/p.n,(a.sum-p.sum)/(a.n-p.n));
    return finite(z)?z:null;
  }
  for(let i=0;i<movies.length;){
    const date=movies[i].date,daily=new Map(),joint=new Map();
    let j=i;
    // 이 날짜의 모든 영화를 먼저 관찰한 뒤 과거 이력에 한 번에 넣는다.
    for(;j<movies.length&&movies[j].date===date;j++){
      const f=movies[j],hits=new Set(),gap=[];
      for(const id of f.cast){
        actors[id].films.push(j);
        if(!daily.has(id))daily.set(id,{co:false,n:0,sum:0});
        const t=daily.get(id);
        if(f.cast.length>1)t.co=true;
        if(f.w!=null){t.n++;t.sum+=f.w;}
      }
      eachPair(f,k=>{
        const p=tracked.get(k);if(!p)return;
        if(!joint.has(k))joint.set(k,{date,films:[],n:0,sum:0});
        const r=joint.get(k);r.films.push(j);
        if(f.w!=null){r.n++;r.sum+=f.w;}
        if(!p.history.length)return;
        if(!('sa' in r)){
          r.sa=score(p,actors[p.a]);r.sb=score(p,actors[p.b]);
          r.with=p.n;r.withoutA=actors[p.a].n-p.n;r.withoutB=actors[p.b].n-p.n;
        }
        hits.add(p.a);hits.add(p.b);f.edges++;
        f.prior.push([p.a,p.b,r.sa,r.sb,p.history.length]);
        if(r.sa!=null&&r.sb!=null)gap.push(Math.abs(r.sa-r.sb));
      });
      f.hits=hits.size;f.delta=median(gap);
    }
    for(const [k,r] of joint){
      const p=tracked.get(k);
      p.history.push({date,films:r.films,w:r.n?r.sum/r.n:null,sa:r.sa??null,sb:r.sb??null,
        with:r.with??0,withoutA:r.withoutA??null,withoutB:r.withoutB??null});
      p.n+=r.n;p.sum+=r.sum;
    }
    for(const [id,t] of daily){
      const a=actors[id];
      if(t.co)a.days++;
      if(t.n){a.measured++;a.daySum+=t.sum/t.n;a.n+=t.n;a.sum+=t.sum;}
    }
    i=j;
  }
  const pairs=[];
  for(const p of tracked.values()){
    const n=p.history.length;if(n<2)continue;
    const r=p.history[n-1],A=actors[p.a],B=actors[p.b];
    const valid=p.history.slice(1).filter(h=>h.w!=null);
    p.i=pairs.length;p.w=valid.length?valid.reduce((s,h)=>s+h.w,0)/valid.length:null;
    p.sa=r.sa;p.sb=r.sb;p.lastW=r.w;p.last=r.date;p.count=n-1;
    pairs.push(p);
    for(const a of [A,B]){
      a.repeat++;a.strength+=n-1;a.squares+=n*n-1;
      if(r.sa!=null&&r.sb!=null){
        a.incoming.push(a===A?r.sa:r.sb);a.outgoing.push(a===A?r.sb:r.sa);
      }
    }
  }
  const pca=project(actors);
  for(const [i,a] of actors.entries()){
    a.i=i;a.w=a.measured?a.daySum/a.measured:null;
    a.both=a.incoming.length;a.received=median(a.incoming);a.given=median(a.outgoing);
    delete a.incoming;delete a.outgoing;
  }
  return {movies,actors,pairs,pca,distinct,years:input.years,end:src.at(-1).date};
}
let source;
self.onmessage=async({data})=>{
  try{
    if(!source){
      const res=await fetch(new URL('../data/search_index.json',self.location.href),{cache:'no-cache'});
      if(!res.ok)throw Error('영화 목록을 불러오지 못했습니다. HTTP '+res.status);
      source=prepare(await res.json());
    }
    self.postMessage(build(source,data.end));
  }catch(err){self.postMessage({error:String(err.message||err)});}
};
