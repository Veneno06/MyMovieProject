/* 실험 3 화면. 자료는 분석용 worker에서 전달하며 원자료와 기존 페이지를 수정하지 않는다. */
(() => {
'use strict';
const $=id=>document.getElementById(id),num=x=>x.toLocaleString('ko-KR'),ok=Number.isFinite;
const fmt=(x,d=3)=>!ok(x)?'—':x&&Math.abs(x)<10**(-d)?x.toExponential(2):x.toLocaleString('ko-KR',{maximumFractionDigits:d});
const pct=w=>ok(w)?fmt(100*w,4)+'%':'—',sg=x=>ok(x)?(x>0?'+':'')+fmt(x)+'%':'—';
const pc=(n,d)=>d?fmt(100*n/d,2)+'%':'—';
const mean=xs=>xs.length?xs.reduce((s,x)=>s+x,0)/xs.length:null;
const mid=xs=>{const a=xs.filter(ok).sort((x,y)=>x-y),n=a.length;return n?(a[n>>1]+a[(n-1)>>1])/2:null;};
const norm=s=>String(s??'').toLowerCase().replace(/\s/g,'');
const wrap=(v,tag='span')=>{const e=document.createElement(tag);e.textContent=String(v??'—');return e;};
function el(tag,cls,...items){
  const e=document.createElement(tag);if(cls)e.className=cls;
  for(const s of items)e.append(s??'—');return e;
}
const para=(...v)=>el('p','',...v),note=(...v)=>el('p','note',...v);
function button(title,fn,cls='btn'){
  const e=el('button',cls,title);e.type='button';e.onclick=fn;return e;
}
const pick=(s,fn)=>button(s,fn,'click');
const link=(s,url)=>{const a=el('a','',s);a.href=url;return a;};
const details=(s,...items)=>el('details','',el('summary','',s),...items);
const keys=(...labels)=>el('div','keys',...labels.map(v=>wrap(v)));
function grid(head,rows){
  const row=(vs,t)=>el('tr','',...vs.map(v=>el(t,'',v)));
  return el('div','flow',el('table','',el('thead','',row(head,'th')),el('tbody','',...rows.map(r=>row(r,'td')))));
}
function download(name,rows){
  const quote=v=>{
    let s=String(v??'');
    if(typeof v==='string'&&/^\s*[=+\-@]/.test(v))s="'"+s;
    return '"'+s.replace(/"/g,'""')+'"';
  };
  const blob=new Blob(['\ufeff',rows.map(r=>r.map(quote).join(',')).join('\r\n')],{type:'text/csv;charset=utf-8'});
  const a=el('a');a.href=URL.createObjectURL(blob);a.download=name+'-'+data.end+'.csv';a.click();
  setTimeout(()=>URL.revokeObjectURL(a.href),30000);
}
function list(target,rows,head,show,search,filename,csv,opts={}){
  const query=el('input'),bar=el('div','pager'),body=el('div'),out=el('div','pager');
  query.type='search';query.placeholder=opts.placeholder||'이름 또는 배우 ID 검색';query.setAttribute('aria-label',query.placeholder);
  const size=10;let view=rows,page=0;
  const run=()=>{
    const n=Math.ceil(view.length/size);
    const prev=button('이전',()=>{page--;run();}),next=button('다음',()=>{page++;run();});
    prev.disabled=!page;next.disabled=page+1>=n;
    out.replaceChildren(wrap(num(view.length)+'건  ·  '+(n?page+1:0)+' / '+num(n)),prev,next);
    body.replaceChildren(view.length?grid(head,view.slice(page*size,page*size+size).map(show)):note('일치하는 기록이 없습니다.'));
  };
  query.oninput=()=>{const q=norm(query.value);view=q?rows.filter(r=>norm(search(r)).includes(q)):rows;page=0;run();};
  bar.append(query,button('검색 결과 CSV',()=>download(filename,[csv[0],...view.map(csv[1])])));
  target.replaceChildren(bar,body,out);run();
}
function ranks(x){
  const order=x.map((_,i)=>i).sort((i,j)=>x[i]-x[j]),r=[];
  for(let i=0;i<order.length;){
    let j=i+1;while(j<order.length&&x[order[j]]===x[order[i]])j++;
    const rank=(i+j-order.length)/2;
    for(;i<j;i++)r[order[i]]=rank;
  }
  return r;
}
function rho(rows,x,y,cells=null){
  const valid=rows.filter(r=>ok(x(r))&&ok(y(r)));
  const a=ranks(valid.map(x)),b=ranks(valid.map(y));let aa=0,bb=0,ab=0;
  let count=a.length;
  if(cells){
    const groups=new Map();count=0;
    valid.forEach((r,i)=>{
      const key=cells(r);
      if(!groups.has(key))groups.set(key,[]);
      groups.get(key).push(i);
    });
    for(const ids of groups.values()){
      if(ids.length>1)count+=ids.length;
      const ma=mean(ids.map(i=>a[i])),mb=mean(ids.map(i=>b[i]));
      for(const i of ids){a[i]-=ma;b[i]-=mb;}
    }
  }
  for(let i=0;i<a.length;i++){aa+=a[i]*a[i];bb+=b[i]*b[i];ab+=a[i]*b[i];}
  return (aa*bb?fmt(ab/Math.sqrt(aa*bb),3):'—')+' (유효 '+num(count)+'건)';
}
const modes={actor:0,person:0,pair:0,film:0};
function tabs(id,names,action){
  const box=$(id+'Modes');
  const redraw=()=>box.replaceChildren(...names.map((s,i)=>{
    const b=button(s,()=>{modes[id]=i;redraw();action();});
    b.setAttribute('aria-pressed',String(modes[id]===i));return b;
  }));redraw();
}
// 2차원 좌표. 점수는 백분율로, 점이 몰리는 축은 로그 간격으로 그리되 눈금에는 원래 값을 쓴다.
const gradient=['#adc7e4','#79aad4','#427ec5','#3052a7','#543399','#872a7e'];
function axis(values,type){
  let lo=Infinity,hi=-Infinity;
  for(const a of values){lo=Math.min(lo,a);hi=Math.max(hi,a);}
  const signed=x=>Math.sign(x)*Math.log10(1+Math.abs(x));
  const fn=type==='w'?Math.log10:['n','s'].includes(type)?signed:v=>v;
  let ticks=[];
  if(type==='r'){lo=0;hi=100;ticks=[0,25,50,75,100];}
  else if(type==='w'){
    lo=Math.floor(Math.log10(lo));hi=Math.ceil(Math.log10(hi));
    if(lo===hi)hi++;
    for(let i=lo;i<=hi;i++)ticks.push(10**i);
    lo=10**lo;hi=10**hi;
  }else if(type==='n'){
    lo=0;hi=Math.max(1,hi);ticks=[0];
    for(let i=1;i<=hi;i*=10)for(const m of (hi>60?[1]:[1,2,5]))if(i*m<=hi)ticks.push(i*m);
  }else if(type==='s'){
    const bound=Math.max(10,10**Math.ceil(Math.log10(Math.max(Math.abs(hi),Math.abs(lo)))));
    lo=-bound;hi=bound;ticks=[0];
    for(let i=10;i<=hi;i*=100)ticks.push(-i,i);
    ticks.sort((a,b)=>a-b);
  }else{
    if(hi===lo){hi++;lo--;}
    const step=Math.max(1,Math.ceil((hi-lo)/5));lo=Math.floor(lo);hi=Math.ceil(hi);
    for(let i=lo;i<=hi;i+=step)ticks.push(i);
  }
  const l=fn(lo),h=fn(hi);
  return {scale:v=>(fn(v)-l)/(h-l),ticks,lo,hi};
}
const compact=x=>!x?'0':Math.abs(x)<.0001||Math.abs(x)>=100000?x.toExponential(0).replace('+',''):fmt(x,5);
const plots={};
function plot(id,rows,opt){
  const root=$(id+'Plot'),frame=el('div','plot'),canvas=el('canvas'),tip=el('div','tip');
  const points=[];
  for(const r of rows){
    const x=opt.x(r),y=opt.y(r);
    if(ok(x)&&ok(y))points.push({x,y,r,c:opt.c?.(r)});
  }
  const count=num(points.length)+' / '+num(rows.length)+'개 표시';
  if(!points.length){delete plots[id];root.replaceChildren(note(count+' · 두 축에 쓸 수 있는 자료가 없습니다. 결측 자료도 명단에는 남습니다.'));return;}
  const xs=axis(points.map(p=>p.x),opt.xt),ys=axis(points.map(p=>p.y),opt.yt);
  const grad=el('span','grad'),legend=el('div','legend',wrap(count));
  if(opt.c){
    grad.style.background='linear-gradient(90deg,'+gradient.join(',')+')';
    legend.append('색상 · '+opt.cTitle+' 낮음',grad,'높음  /  회색은 결측');
  }
  const cs=points.map(p=>p.c).filter(x=>ok(x)&&x>0);
  const colors=cs.length?axis(cs,'w'):null;
  for(const p of points){
    p.nx=xs.scale(p.x);p.ny=ys.scale(p.y);
    p.color=opt.c?(colors&&p.c>0?gradient[Math.min(5,Math.max(0,Math.floor(colors.scale(p.c)*6))) ]:'#98a3b0'):'#1865bd';
  }
  canvas.setAttribute('aria-label',opt.xlabel+' 및 '+opt.ylabel+' 분포. '+count+'. 상세 수치는 아래 표를 참조하세요.');
  tip.hidden=true;frame.append(canvas,tip);root.replaceChildren(frame,legend);
  let selected=opt.selected;
  function draw(){
    const w=canvas.clientWidth,h=canvas.clientHeight;
    if(!w||!h)return;
    const d=Math.min(2,window.devicePixelRatio||1);
    canvas.width=Math.round(w*d);canvas.height=Math.round(h*d);
    const ctx=canvas.getContext('2d');ctx.scale(d,d);
    const l=opt.yt==='w'?59:47,t=35,b=h-53,right=w-29;
    const xx=v=>l+6+v*(right-l-12),yy=v=>b-6-v*(b-t-12);
    ctx.font='12px system-ui,sans-serif';ctx.fillStyle='#354961';ctx.fillText(opt.ylabel,4,17);
    ctx.textAlign='center';ctx.fillText(opt.xlabel,(l+right)/2,h-5);
    const rule=(x,y,x2,y2,col)=>{ctx.strokeStyle=col;ctx.beginPath();ctx.moveTo(x,y);ctx.lineTo(x2,y2);ctx.stroke();};
    ctx.font='11px system-ui,sans-serif';ctx.fillStyle='#536882';
    let last=-100;
    for(const tick of xs.ticks){
      const x=xx(xs.scale(tick));if(x-last<41)continue;last=x;
      rule(x,t,x,b,tick===0?'#c2cfde':'#e8edf4');ctx.fillText(compact(tick),x,b+17);
    }
    ctx.textAlign='right';last=1e6;
    for(const tick of ys.ticks){
      const y=yy(ys.scale(tick));if(last-y<21)continue;last=y;
      rule(l,y,right,y,tick===0?'#c2cfde':'#e8edf4');ctx.fillText(compact(tick),l-6,y+4);
    }
    if(opt.equal){
      const lo=Math.max(xs.lo,ys.lo),hi=Math.min(xs.hi,ys.hi);
      ctx.setLineDash([4,4]);rule(xx(xs.scale(lo)),yy(ys.scale(lo)),xx(xs.scale(hi)),yy(ys.scale(hi)),'#536882');ctx.setLineDash([]);
    }
    const radius=points.length>4000?2.15:points.length>1000?2.8:4;
    ctx.globalAlpha=points.length>4000?.46:.75;
    let marked;
    for(const p of points){
      p.px=xx(p.nx);p.py=yy(p.ny);if(p.r===selected)marked=p;
      ctx.fillStyle=p.color;ctx.beginPath();ctx.arc(p.px,p.py,radius,0,2*Math.PI);ctx.fill();
    }
    ctx.globalAlpha=1;
    if(marked){
      const x=marked.px,y=marked.py;
      for(const [width,c] of [[5,'#fff'],[2.6,'#d94d06']]){
        ctx.beginPath();ctx.arc(x,y,7,0,2*Math.PI);ctx.lineWidth=width;ctx.strokeStyle=c;ctx.stroke();
      }
      const label=opt.label(marked.r).slice(0,23),tw=ctx.measureText(label).width+15;
      const tx=Math.max(l,Math.min(x+11,w-tw-3)),ty=y<65?y+13:y-32;
      ctx.fillStyle='#193451';ctx.fillRect(tx,ty,tw,22);
      ctx.fillStyle='white';ctx.textAlign='left';ctx.fillText(label,tx+7,ty+15);
    }
  }
  function nearest(e){
    const box=canvas.getBoundingClientRect(),x=e.clientX-box.left,y=e.clientY-box.top;
    let best=null,dist=e.pointerType==='touch'?360:145;
    for(const p of points){const d=(p.px-x)**2+(p.py-y)**2;if(d<=dist){best=p;dist=d;}}
    return best;
  }
  canvas.onpointermove=e=>{
    const p=nearest(e);tip.hidden=!p;if(!p)return;
    tip.textContent=opt.title(p.r);
    tip.style.left=Math.max(0,Math.min(p.px+12,frame.clientWidth-tip.offsetWidth))+'px';
    tip.style.top=Math.max(0,p.py-tip.offsetHeight-10)+'px';
  };
  canvas.onpointerleave=()=>{tip.hidden=true;};
  canvas.onclick=e=>{const p=nearest(e);if(p){tip.hidden=true;opt.choose(p.r);}};
  plots[id]={draw,select:r=>{selected=r;draw();}};draw();
}
let resize;
window.addEventListener('resize',()=>{clearTimeout(resize);resize=setTimeout(()=>Object.values(plots).forEach(p=>p.draw()),120);});
let data,A,F,P,people,films,focus,friend,duo,movie,partners=[],byPair,allowed;
const pairKey=(a,b)=>Math.min(a,b)*A.length+Math.max(a,b);
const personName=a=>a.name+' ('+a.id+')',match=a=>a.name+' '+a.id;
const asW=r=>ok(r.w)?r.w*100:null;
function activateActor(a){
  focus=a;$('suggestions').replaceChildren();$('query').value=a.name;
  plots.actor?.select(a);
  const entry=link('시계열에서 보기 →','experiments-exp1.html?actor='+encodeURIComponent(a.id));
  $('focus').replaceChildren(el('div','row',el('h3','',personName(a)),entry),
    keys('공동출연 동료 '+num(a.peers)+'명','재출연 동료 '+(a.days>=2?num(a.repeat)+'명':'판정 불가'),
      '동료 확인 '+a.days+'일','평균 W_market '+pct(a.w)),
    note('마지막 재회 전 양쪽 지수를 모두 구할 수 있는 동료 '+num(a.both)+'명 · 받은 지수 중앙값 '+sg(a.received)+' / 상대가 받은 지수 중앙값 '+sg(a.given)));
  const m=new Map();
  for(const fi of a.films){
    const f=F[fi];
    for(const i of f.cast)if(i!==a.i){
      if(!m.has(i))m.set(i,{a:a.i,b:i,dates:new Map()});
      const r=m.get(i);if(!r.dates.has(f.date))r.dates.set(f.date,[]);
      r.dates.get(f.date).push(fi);
    }
  }
  partners=[...m.values()].map(r=>{
    const p=byPair.get(pairKey(r.a,r.b)),rev=p&&p.a!==a.i;
    const history=p?p.history.map(h=>rev?{...h,sa:h.sb,sb:h.sa,withoutA:h.withoutB,withoutB:h.withoutA}:h):
      [...r.dates].map(([date,fs])=>({date,films:fs,w:mean(fs.map(i=>F[i].w).filter(ok)),sa:null,sb:null}));
    const last=history.at(-1);
    return {a:r.a,b:r.b,history,count:history.length-1,w:mean(history.map(h=>h.w).filter(ok)),sa:last.sa,sb:last.sb,last:last.date};
  }).sort((a,b)=>b.count-a.count||b.last.localeCompare(a.last)||A[a.b].name.localeCompare(A[b.b].name,'ko'));
  $('personTitle').textContent=a.name+' 배우가 다시 만난 동료';
  friend=null;personView();
}
function actorView(){
  const mode=modes.actor,v=data.pca.variance;
  const x=mode===0?a=>a.xy?.[0]:mode===1?a=>a.peers:a=>a.repeat;
  const y=mode===0?a=>a.xy?.[1]:asW;
  $('actorText').textContent=mode===0?'동료를 확인한 개봉일이 2일 이상인 배우를 다섯 가지 관계 특성으로 배치합니다. 주황색 테두리는 선택한 배우입니다.':
    '가로축은 서로 다른 '+(mode===1?'공동출연 동료':'재출연 동료')+' 수, 세로축은 배우의 유효 개봉일별 평균 점유율입니다. 두 축 모두 큰 값의 간격을 줄인 로그 눈금입니다.';
  plot('actor',people,{x,y,xt:mode?'n':'p',yt:mode?'w':'p',
    xlabel:mode===0?'첫째 축  ('+pct(v[0])+')':mode===1?'공동출연 동료 수 (명)':'재출연 동료 수 (명)',
    ylabel:mode===0?'둘째 축  ('+pct(v[1])+')':'평균 W_market (%)',
    c:mode?null:asW,cTitle:'평균 점유율',label:a=>a.name,selected:focus,choose:activateActor,
    title:a=>personName(a)+'\n동료 '+num(a.peers)+'명 · 재출연 '+a.repeat+'명\n평균 점유율 '+pct(a.w)+' · 받은 지수 중앙값 '+sg(a.received)});
  $('actorStats').textContent=mode?'두 값의 순위 상관 '+rho(people,x,y)+' · 관객수 결측으로 평균을 구할 수 없는 배우는 명단에만 남습니다.':
    '두 축이 다섯 특성의 전체 변동 중 '+fmt(100*(v[0]+v[1]),2)+'%를 나타냅니다. 색은 관객 비중이며 좌표를 정하는 데 쓰이지 않습니다.';
}
function duoName(r){return A[r.a].name+' · '+A[r.b].name;}
function pairBox(id,r){
  const box=$(id+'Detail');
  if(!r){box.replaceChildren(note('현재 조건에서 표시할 동료가 없습니다.'));return;}
  const a=A[r.a],b=A[r.b],last=r.history.at(-1);
  const traces=r.history.map((h,i)=>[h.date,i?'재회 '+i:'첫 관측',h.films.map(k=>F[k].title).join(' / '),pct(h.w),sg(h.sa),sg(h.sb)]);
  box.replaceChildren(el('div','row',el('h3','', 'A '+personName(a)+'  /  B '+personName(b)),
      pick('B를 중심으로 보기',()=>{activateActor(b);$('map').scrollIntoView();})),
    keys('공동출연 '+r.history.length+'일','재출연 '+r.count+'일','B→A '+sg(r.sa),'A→B '+sg(r.sb),
      '차이 크기 '+(ok(r.sa)&&ok(r.sb)?fmt(Math.abs(r.sa-r.sb),2)+'%p':'—'),'마지막 점유율 '+pct(last.w)),
    note(r.count?'마지막 재회 '+r.last+' 직전의 유효 작품 수 · 함께 '+last.with+'편 / A만 '+last.withoutA+'편 / B만 '+last.withoutB+'편. ‘A만’은 B 없이 출연한 작품입니다.':'두 날짜 이상 함께한 기록이 없습니다.'),
    grid(['개봉일','구분','공동출연 작품','W_market','B→A','A→B'],traces));
}
function pairList(id,rows){
  const single=id==='person',name=r=>single?A[r.b].name:duoName(r);
  const choose=r=>{if(single)friend=r;else duo=r;plots[id]?.select(r);pairBox(id,r);};
  list($(id+'Table'),rows,[single?'동료 B':'A · B','재출연일 수','마지막 개봉일',single?'공동작 평균':'재회작 평균','B→A','A→B'],
    r=>[pick(name(r),()=>choose(r)),r.count,r.last,pct(r.w),sg(r.sa),sg(r.sb)],
    r=>(single?'':match(A[r.a])+' ')+match(A[r.b]),'exp3-'+id,
    [['a_id','a_name','b_id','b_name','repeat_days','last_day',single?'mean_all_w':'mean_return_w','last_B_to_A_pct','last_A_to_B_pct','last_w','abs_gap_pp','films_by_date'],
      r=>[A[r.a].id,A[r.a].name,A[r.b].id,A[r.b].name,r.count,r.last,r.w,r.sa,r.sb,r.history.at(-1).w,ok(r.sa)&&ok(r.sb)?Math.abs(r.sa-r.sb):null,
        r.history.map(h=>h.date+' '+h.films.map(k=>F[k].title).join(' / ')).join(' | ')]]);
  return choose;
}
function personView(){
  const rows=modes.person?partners:partners.filter(r=>r.count);
  if(!rows.includes(friend))friend=rows.find(r=>ok(r.w)&&ok(r.sa)&&ok(r.sb))||rows[0];
  const choose=pairList('person',rows);
  plot('person',rows,{x:r=>r.count,y:asW,xt:'n',yt:'w',xlabel:'재출연일 수 (일, 로그 간격)',ylabel:'공동작 평균 W_market (%, 로그 간격)',
    label:r=>A[r.b].name,selected:friend,choose,title:r=>personName(A[r.b])+'\n재출연 '+r.count+'일 · 공동작 평균 '+pct(r.w)+'\nB→A '+sg(r.sa)+' / A→B '+sg(r.sb)});
  $('personStats').textContent=focus.days<2?'동료를 확인한 개봉일이 2일 미만이라 재출연 여부를 판정할 수 없습니다.':
    '서로 다른 동료 '+num(focus.peers)+'명 중 '+num(focus.repeat)+'명과 재출연 ('+pc(focus.repeat,focus.peers)+') · 표시 범위의 재출연일 수와 점유율 순위 상관 '+rho(rows,r=>r.count,asW);
  pairBox('person',friend);
}
function pairView(){
  const sy=modes.pair===1, gap=modes.pair===2;
  const delta=r=>ok(r.sa)&&ok(r.sb)?Math.abs(r.sa-r.sb):null;
  const lastScore=r=>ok(r.lastW)?100*r.lastW:null;
  const choose=pairList('pair',P),both=P.filter(p=>ok(p.sa)&&ok(p.sb));
  $('pairText').textContent=gap?'가로는 마지막 재회 직전 두 지수 차이의 절댓값입니다. 세로는 마지막 재회일의 점유율입니다. 두 방향 중 하나라도 없거나 그날 점유율이 없으면 그래프에서 제외합니다.':sy?'두 축은 마지막 재회 직전의 지수입니다. 점선 위쪽은 B가 받은 지수, 아래쪽은 A가 받은 지수가 큽니다. 색은 마지막 재회일의 W_market입니다. 0을 중심으로 양쪽 간격을 로그로 줄였습니다.':
    '가로는 첫 공동출연일을 뺀 재출연일 수입니다. 세로는 첫날을 제외한 유효 재회일의 평균 W_market입니다. 관객수가 없는 날도 횟수에는 들어갑니다.';
  if(!duo||(gap&&(!ok(delta(duo))||!ok(duo.lastW)))||(sy&&!ok(delta(duo)))||(!gap&&!sy&&!ok(duo.w)))duo=both.find(r=>ok(r.lastW)&&r.count>1)||both[0]||P[0];
  plot('pair',P,{x:gap?delta:sy?r=>r.sa:r=>r.count,y:gap?lastScore:sy?r=>r.sb:asW,xt:sy?'s':'n',yt:sy?'s':'w',equal:sy,
    xlabel:gap?'두 지수의 차이 크기 (%p, 로그 간격)':sy?'B→A  ·  A가 받은 지수 (%)':'재출연일 수 (일, 로그 간격)',ylabel:gap?'마지막 W_market (%, 로그 간격)':sy?'A→B  ·  B가 받은 지수 (%)':'재회작 평균 W_market (%, 로그 간격)',
    c:sy?r=>ok(r.lastW)?100*r.lastW:null:null,cTitle:'마지막 점유율',label:duoName,selected:duo,choose,
    title:r=>duoName(r)+'\n재출연 '+r.count+'일 · 재회작 평균 '+pct(r.w)+'\nB→A '+sg(r.sa)+' / A→B '+sg(r.sb)+'\n차이 크기 '+(ok(delta(r))?fmt(delta(r),2)+'%p':'—')+' · 마지막 점유율 '+pct(r.lastW)});
  const change=mid(both.map(p=>Math.abs(p.sa-p.sb)));
  $('pairStats').textContent=gap?'지수 차이 크기와 마지막 재회의 점유율 순위 상관 '+rho(P,delta,lastScore)+' · 방향을 구분하지 않는 비교이며 인과 효과를 뜻하지 않습니다.':sy?'양쪽 지수 계산 가능 '+num(both.length)+'쌍 · 두 지수 차이의 절댓값 중앙값 '+(ok(change)?fmt(change,2)+'%p':'—')+' · 한쪽 이상 결측 '+num(P.length-both.length)+'쌍':
    '재출연일 수와 재회작 평균 점유율의 순위 상관 '+rho(P,p=>p.count,asW)+' · 한 쌍은 한 점으로 표시합니다.';
  pairBox('pair',duo);
}
const pairTotal=f=>f.cast.length*(f.cast.length-1)/2;
const density=f=>100*f.edges/pairTotal(f),coverage=f=>100*f.hits/f.cast.length;
function filmBox(f){
  movie=f;const box=$('filmDetail');plots.film?.select(f);
  if(!f){box.replaceChildren(note('이 조건에 해당하는 영화가 없습니다.'));return;}
  const hit=new Set(f.prior.flatMap(r=>[r[0],r[1]])),bits=f.cast.map(a=>Number(hit.has(a)));
  const info=el('div'),rows=[];
  for(let i=0;i<f.cast.length;i++)for(let j=i+1;j<f.cast.length;j++){
    const a=f.cast[i],b=f.cast[j],p=byPair.get(pairKey(a,b));
    const r=p?.history.find(h=>h.date===f.date);
    const rev=p?.a!==a;
    rows.push({a,b,prior:r?p.history.indexOf(r):0,sa:rev?r?.sb:r?.sa,sb:rev?r?.sa:r?.sb});
  }
  rows.sort((a,b)=>b.prior-a.prior);
  const valid=rows.filter(r=>ok(r.sa)&&ok(r.sb));
  const names=f.cast.map((a,i)=>A[a].name+' '+bits[i]).join('  /  ');
  const group=el('div','tuple','배우별 기록 ('+bits.join(', ')+')');
  const v=f.cast.length<=6?'배우 쌍별 기록 ('+rows.slice().sort((x,y)=>f.cast.indexOf(x.a)-f.cast.indexOf(y.a)||f.cast.indexOf(x.b)-f.cast.indexOf(y.b)).map(r=>Number(r.prior>0)).join(', ')+')':'';
  box.replaceChildren(el('h3','',f.title+'  ·  '+f.date+'  ·  '+pct(f.w)),
    keys('재회한 배우 '+f.hits+' / '+f.cast.length+'명 ('+pc(f.hits,f.cast.length)+')',
      '재회한 쌍 '+f.edges+' / '+pairTotal(f)+'쌍 ('+pc(f.edges,pairTotal(f))+')'),
    f.partial?note('ID가 없는 출연 기록이 있습니다. 식별된 배우만으로 계산하므로 실제 관계가 빠질 수 있습니다.'):note('아래 순서는 자료의 출연진 순서입니다. 기록에 없는 공동출연은 알 수 없습니다.'),
    group,f.cast.length>10?details('배우별 이름과 0·1 확인',para(names)):para(names),
    v?note(v+' · 출연 순서상 첫 배우와 나머지 배우부터 순서대로 비교합니다.'):note('배우 쌍별 기록은 아래 표에서 확인하세요.'),
    note('두 방향 모두 계산 가능한 재출연 '+valid.length+'쌍 · 지수 차이 절댓값의 중앙값 '+(ok(f.delta)?fmt(f.delta,2)+'%p':'—')+' · 지수는 이 영화의 개봉일 직전 기준입니다.'),info);
  list(info,rows,['A · B','재회 여부','과거 공동출연일 수','B→A','A→B'],
    r=>[duoName(r),r.prior?1:0,r.prior,sg(r.sa),sg(r.sb)],r=>match(A[r.a])+' '+match(A[r.b]),'exp3-film-'+f.id,
    [['film','date','A_id','A','B_id','B','repeat','prior_days','B_to_A_pct','A_to_B_pct'],
      r=>[f.id,f.date,A[r.a].id,A[r.a].name,A[r.b].id,A[r.b].name,Number(r.prior>0),r.prior,r.sa,r.sb]]);
}
function filmView(){
  const market=modes.film===1;
  allowed=films.filter(f=>($('size').value==='all'||f.cast.length===Number($('size').value))&&(!$('complete').checked||!f.partial));
  if(!allowed.includes(movie))movie=allowed.find(f=>f.id==='20119971')||allowed.find(f=>f.edges&&ok(f.w))||allowed[0];
  $('filmText').textContent='점 하나는 한 영화입니다. 가로는 이전에 함께한 쌍의 비율입니다. '+(market?'세로는 이 영화의 W_market입니다.':'세로는 재회한 배우의 비율입니다. 오른쪽 위는 모든 쌍에 공동출연 이력이 있는 상태입니다. 점이 겹치면 아래 작품명으로 검색하세요.');
  plot('film',allowed,{x:density,y:market?asW:coverage,xt:'r',yt:market?'w':'r',xlabel:'재회한 배우 쌍 비율 (%)',
    ylabel:market?'W_market (%, 로그 간격)':'재회한 배우 비율 (%)',c:market?null:asW,cTitle:'점유율',selected:movie,
    label:f=>f.title,title:f=>f.title+' · '+f.date+'\n배우 '+f.hits+'/'+f.cast.length+'명 · 쌍 '+f.edges+'/'+pairTotal(f)+'\nW_market '+pct(f.w),choose:filmBox});
  const three=allowed.filter(f=>f.cast.length===3);
  $('filmStats').textContent='출연진 전원이 한 명 이상과 재회한 영화 '+num(allowed.filter(f=>f.cast.length===f.hits).length)+'편 · 모든 쌍이 재회한 영화 '+num(allowed.filter(f=>f.edges===pairTotal(f)).length)+'편 · 쌍 비율과 점유율 순위 상관 '+rho(allowed,density,asW);
  $('filmStats').append(note('개봉 연도와 배우 수가 같은 영화끼리 비교한 순위 상관 '+rho(allowed,density,asW,f=>f.date.slice(0,4)+'-'+f.cast.length)));
  if(!market&&three.length)$('filmStats').append(note('배우 3명인 영화 '+three.length+'편 중 재회한 쌍이 0 / 1 / 2 / 3쌍인 영화는 각각 '+[0,1,2,3].map(i=>three.filter(f=>f.edges===i).length+'편').join(' / ')+'입니다.'));
  list($('filmTable'),allowed,['영화','개봉일','재회 배우','재회 쌍','W_market','지수 차이 중앙값'],
    f=>[pick(f.title,()=>filmBox(f)),f.date,f.hits+' / '+f.cast.length,f.edges+' / '+pairTotal(f),pct(f.w),ok(f.delta)?fmt(f.delta,2)+'%p':'—'],
    f=>f.title+' '+f.id+' '+f.date,'exp3-movies',
    [['movie_id','title','date','w_market','identified','returning_actors','possible_pairs','returning_pairs','partial_ids','median_abs_gap_pp'],
    f=>[f.id,f.title,f.date,f.w,f.cast.length,f.hits,pairTotal(f),f.edges,f.partial,f.delta]],{placeholder:'영화 제목·코드·날짜 검색'});
  filmBox(movie);
}
function lookup(commit){
  const q=norm($('query').value),box=$('suggestions');box.replaceChildren();if(!q)return;
  const hits=A.filter(a=>norm(a.name).includes(q)||a.id.includes(q)).sort((a,b)=>
    Number(b.id===q||norm(b.name)===q)-Number(a.id===q||norm(a.name)===q)||b.days-a.days);
  const exact=hits.filter(a=>norm(a.name)===q||a.id===q);
  if(commit&&(hits.length===1||exact.length===1)){activateActor(exact[0]||hits[0]);return;}
  box.append(note(hits.length?num(hits.length)+'명 · 이름과 ID를 확인하고 선택하세요.':'일치하는 배우가 없습니다.'));
  let offset=0;
  function more(){
    const part=hits.slice(offset,offset+50);
    for(const a of part)box.append(pick(personName(a)+' · 동료 확인 '+a.days+'일',()=>activateActor(a)));
    offset+=part.length;
    if(offset<hits.length){const b=button('다음 검색 결과 보기',()=>{b.remove();more();});box.append(b);}
  }
  more();
}
$('query').oninput=()=>lookup(false);
$('query').onkeydown=e=>{if(e.key==='Escape')$('suggestions').replaceChildren();};
$('searchForm').onsubmit=e=>{e.preventDefault();lookup(true);};
$('jump').onclick=()=>$('person').scrollIntoView();
$('size').onchange=$('complete').onchange=()=>filmView();
function render(d){
  const old=focus?.id||new URLSearchParams(location.search).get('actor')||'10062134';
  data=d;A=d.actors;P=d.pairs;F=d.movies;
  people=A.filter(a=>a.days>=2);
  films=F.filter(f=>f.cast.length>=2).reverse();
  byPair=new Map(P.map(p=>[pairKey(p.a,p.b),p]));
  const yes=people.filter(a=>a.repeat>0).length;
  $('scope').textContent=F[0].date+' ~ '+d.end+'  ·  국내 개봉작 '+num(F.length)+'편  ·  영화 색인에서 자동 계산';
  $('year').replaceChildren(...d.years.slice().reverse().map((v,i)=>new Option(i===0?'최신까지':v+'년까지',v)));
  $('year').value=String(Number(d.end.slice(0,4)));
  $('counts').replaceChildren(...[
    ['재출연 확인',pc(yes,people.length),num(yes)+' / '+num(people.length)+'명'],
    ['등록 배우',num(A.length)+'명','판정 불가 '+num(A.length-people.length)+'명'],
    ['재출연 배우 쌍',num(P.length)+'쌍','전체 '+num(d.distinct)+'쌍 중'],
    ['영화별 분석',num(films.length)+'편','배우 ID 2명 이상']
  ].map(([s,v,n])=>el('div','',s,el('strong','',v),n)));
  const cols=['로그(1 + 동료 수)','로그(1 + 동료 확인일 수)','재출연 동료 비율','동료 집중도','동료들의 로그 동료 수 평균'];
  $('loadings').replaceChildren(grid(['관계 특성','첫째 축 계수','둘째 축 계수'],cols.map((s,i)=>[s,...[0,1].map(j=>fmt(d.pca.axes[j]?.[i]))])));
  $('results').hidden=false;$('status').hidden=true;
  tabs('actor',['배우 지도 (PCA)','동료 수와 점유율','재출연 동료 수와 점유율'],actorView);
  tabs('person',['재출연 동료','전체 동료'],personView);
  tabs('pair',['재출연 횟수와 점유율','양방향 시너지 지수','지수 차이와 마지막 점유율'],pairView);
  tabs('film',['배우 비율과 쌍 비율','재회한 쌍과 점유율'],filmView);
  focus=A.find(a=>a.id===old)||people[0]||A[0];duo=movie=null;
  list($('actorTable'),A,['배우','ID','동료','재출연 동료','평균 W_market','받은 지수 중앙값','준 지수 중앙값'],
    a=>[pick(a.name,()=>activateActor(a)),a.id,num(a.peers),a.days>=2?a.repeat:'—',pct(a.w),sg(a.received),sg(a.given)],
    match,'exp3-actors',[['id','name','coactor_days','degree','repeated_degree','eligible','mean_w','PC1','PC2','both_valid','received_median_pct','given_median_pct'],
    a=>[a.id,a.name,a.days,a.peers,a.days>=2?a.repeat:null,a.days>=2,a.w,a.xy?.[0],a.xy?.[1],a.both,a.received,a.given]]);
  actorView();if(focus)activateActor(focus);pairView();filmView();$('year').disabled=false;
}
function fail(message){
  $('status').hidden=false;
  $('status').replaceChildren(para('계산을 완료하지 못했습니다. '+message),button('다시 시도',()=>location.reload()));
}
try{
  const worker=new Worker('assets/exp3-worker.js');
  worker.onerror=()=>fail('exp3-worker.js와 exp1-model.js의 배포 여부를 확인하세요.');
  worker.onmessage=e=>{
    if(e.data.error)return fail(e.data.error);
    try{render(e.data);}catch(err){fail(err.message);console.error(err);}
  };
  $('year').onchange=()=>{
    $('results').hidden=true;$('status').hidden=false;$('status').textContent='선택한 연도까지 다시 계산하고 있습니다…';
    $('year').disabled=true;worker.postMessage({end:Number($('year').value)});
  };
  worker.postMessage({});
}catch(err){fail(err.message);}
})();
