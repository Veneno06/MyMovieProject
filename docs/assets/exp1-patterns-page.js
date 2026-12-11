/* Presentation of whole-cohort patterns; calculation lives in exp1-patterns.js. */
(() => {
  'use strict';
  const finite=Number.isFinite;
  const n=(x,d=0)=>finite(x)?x.toLocaleString('ko-KR',{maximumFractionDigits:d}):'—';
  const value=x=>!finite(x)?'계산 불가':x!==0&&Math.abs(x)<0.0001?x.toExponential(3):n(x,6);
  const sign=x=>finite(x)?(x>0?'+':'')+value(x):'계산 불가';
  const rate=(x,total)=>total?n(100*x/total,2)+'%':'—';
  const shape={trough:'하락 → 상승',peak:'상승 → 하락',up:'상승 지속',down:'하락 지속',flat:'수평 포함',start:'이전 구간 없음'};
  function h(tag,attrs={},...children){
    const e=document.createElement(tag);
    for(const [k,v] of Object.entries(attrs))if(v!=null&&v!==false){
      if(k.startsWith('on'))e.addEventListener(k.slice(2),v);else e.setAttribute(k,String(v));
    }
    e.append(...children.flat(Infinity).filter(x=>x!=null&&x!==false));return e;
  }
  const p=text=>h('p',{class:'help'},text);
  const button=(text,fn,attrs={})=>h('button',{type:'button',class:'btn',onclick:fn,...attrs},text);
  const table=(heads,rows,label)=>h('div',{class:'scroller',tabindex:0,'aria-label':label},h('table',{},
    h('thead',{},h('tr',{},heads.map(x=>h('th',{scope:'col'},x)))),
    h('tbody',{},rows.map(row=>h('tr',{},row.map(x=>h('td',{},x)))))));
  const details=(title,render)=>{
    const e=h('details',{class:'support'},h('summary',{},title));
    e.addEventListener('toggle',()=>{if(e.open&&e.childElementCount===1)e.append(...render());});return e;
  };
  let callbacks={};
  const configure=c=>{callbacks=c;};
  function whole(s){
    const box=document.getElementById('patterns');box.hidden=false;
    const selector=h('select',{'aria-label':'공동출연 패턴 분석 범위',onchange:e=>callbacks.scope(e.target.value)},
      [['all','모든 인접 구간'],['trough','모든 하락 → 상승'],['peak','모든 상승 → 하락']].map(([v,t])=>h('option',{value:v},t)));
    selector.value=s.scope;
    const hit=s.groups.filter(g=>['positive','zero','negative','unscored'].includes(g.key)).reduce((a,g)=>a+g.n,0);
    box.replaceChildren(h('h2',{id:'patterns-title'},'전체 배우의 방향 전환·공동출연 패턴'),
      p('측정일 2개 이상 '+n(s.totalActors)+'명 · 모든 인접 구간 '+n(s.totalIntervals)+'개. 이 중 측정일 3개 이상은 '+n(s.threeDateActors)+'명입니다. 아래 분석에는 상위 비율·자동 경계를 적용하지 않습니다. SP 보조 모드에서도 이 표는 모든 인접 구간을 사용합니다.'),
      h('div',{class:'search-tools'},h('label',{},'분석 범위 ',selector),
        button('현재 범위 구간 CSV',()=>callbacks.export('intervals',s.scope)),button('현재 범위 배우 CSV',()=>callbacks.export('actors',s.scope))),
      h('p',{class:'point-summary'},'현재 범위 '+n(s.actors)+'명 · '+n(s.intervals)+'개 구간 · 뒤 측정일 재출연 확인 '+n(hit)+' / '+n(s.intervals)+' ('+rate(hit,s.intervals)+')'),
      p('재출연은 앞 측정일 t₀보다 이전에 함께한 동료가 뒤 측정일 t₁에 다시 등장했는지 확인합니다. t₀에서 처음 만난 동료는 이 구간의 과거 동료에 포함하지 않습니다. 판정 불가도 전체 분모에 남습니다.'),
      table(['경로','구간 수','배우 수'],s.shapeCounts.map(g=>[g.label,n(g.n),n(g.actors)]),'모든 구간의 경로'),
      p('하락→상승·상승→하락은 세 측정값의 차이 부호가 반대인 모든 지점입니다. 큰 변화나 통계적 변화점이라고 자동 판정하는 기준이 아닙니다. 수평은 엄격한 전환에서 제외합니다. 방향별 범위는 결과의 부호로 구분하므로 인과효과 비교 집단이 아닙니다.'),
      h('h3',{},'재출연 동료의 과거 시너지 지수와 이후 변화'),
      p('중심 배우 A에 대한 동료 B의 지수 B→A를 사용합니다. 뒤 측정일에 재출연한 동료 중 지수 계산이 가능한 동료의 산술평균으로 아래 행을 나눕니다. 지수 부호로 배우를 제외하지 않으며, 계산 불가를 0으로 대체하지 않습니다.'),
      table(['재출연·지수 상태','구간 수','배우 수','Δ 중앙값','|Δ| 중앙값','지수 결측 동료 포함 구간'],
        s.groups.map(g=>[g.label,n(g.n),n(g.actors),sign(g.medianChange),value(g.medianAbsChange),n(g.partialIndices)]),'시너지 지수 상태별 변화'),
      bars(s),
      p('Δ = 뒤 측정값 − 앞 측정값 ('+s.metric+'). |Δ|는 방향을 없앤 크기이며, 이 그래프는 각 상태의 중앙값을 비교합니다. 같은 구간이 여러 배우에게 나타날 수 있습니다.'),
      table(['비교','Spearman ρ','자료 수'],[
        ['평균 B→A ↔ Δ',value(s.correlation.rho),n(s.correlation.n)+'개 구간'],
        ['평균 B→A ↔ 뒤 측정값',value(s.levelCorrelation.rho),n(s.levelCorrelation.n)+'개 구간'],
        ['배우별 평균 B→A ↔ 배우별 평균 Δ',value(s.actorCorrelation.rho),n(s.actorCorrelation.n)+'명']
      ],'시너지 지수와 성과의 순위 상관'),
      p('ρ는 값의 순위 간 상관(동률은 평균 순위)입니다. 양수·음수는 함께 변하는 방향을 나타내며 원인이나 예측력을 증명하지 않습니다. 배우별 행은 유효 구간을 배우 안에서 평균해 배우마다 한 점을 줍니다. 반복 배우·동일 영화의 의존성을 고려한 검정은 아직 수행하지 않았으므로 p값은 제시하지 않습니다.'),
      h('p',{class:'help'},h('a',{href:'https://www.itl.nist.gov/div898/software/dataplot/refman2/ch2/rankcorr.pdf',target:'_blank',rel:'noopener noreferrer'},'순위 상관 정의: NIST')),
      details('과거 공동출연 횟수별 패턴 · 정확한 횟수 전체',()=>[
        p('단위는 배우 A–재출연 동료 B–구간의 조합입니다. 한 구간에 동료가 여러 명이면 여러 번 집계되므로 위 구간 수와 합계가 다릅니다. 과거 횟수에는 개봉일·ID가 확인되는 관객수 결측 작품도 포함합니다.'),
        table(['과거 공동출연 횟수','조합 수','중심 배우 수','Δ 중앙값'],s.frequency.map(g=>[n(g.pastJoint),n(g.n),n(g.actors),sign(g.medianChange)]),'과거 협업 빈도별 변화')]),
      details('분석 범위·시너지 지수 계산식과 한계',()=>[
        p('S(B→A) = 100 × [B와 함께한 A의 과거 작품 평균 / B 없이 출연한 A의 과거 작품 평균 − 1]. S(A→B)는 A와 함께한 B의 평균을 B의 단독 비교 집합 평균으로 나눈 지수입니다. 두 방향은 일반적으로 다릅니다.'),
        p('모든 과거 기록은 t₀ 직전까지 고정하며 t₀·t₁ 작품은 지수 계산에 넣지 않습니다. 함께·따로의 측정 작품 수를 명단에서 확인하세요. 한 편뿐이거나 분모가 작으면 지수가 불안정할 수 있습니다.'),
        p('이 패턴 표의 출연진은 해당 날짜의 평균 점수에 실제 포함된 작품으로 한정합니다. 같은 날 결측 작품이 함께 있는 뒤 측정일은 '+n(s.partialDays)+'구간입니다. 기존 재출연 표는 실제 개봉한 전체 작품을 확인하므로 집계가 다를 수 있습니다.'),
        p('출연진 식별이 불완전할 수 있는 뒤 측정일 '+n(s.incompleteCast)+'구간 · 평균 지수 계산 불가 '+n(s.noIndex)+'구간. 처음 관측된 협업은 실제 생애 첫 협업이라는 뜻이 아닙니다.'),
        p('W_market은 수집된 적격 국내 영화의 누적관객 합을 분모로 하는 사후 비중입니다. 연간 미수집 관객, 배급·예산·장르 등의 차이는 보정하지 않았으며 공동출연 자체의 인과적 기여도를 뜻하지 않습니다. 사건·여론 정보는 이번 분석에 사용하지 않습니다.')]),
      actorList(s.actorRows));
  }
  function bars(s){
    const rows=s.groups.filter(g=>g.n),max=Math.max(0,...rows.map(g=>g.medianAbsChange||0));
    return h('figure',{class:'pattern-bars','aria-label':'재출연·지수 상태별 절대 변화량 중앙값'},
      h('figcaption',{},'상태별 |Δ| 중앙값 ('+s.metric+')'),rows.map(g=>h('div',{class:'pattern-bar-row'},
        h('span',{},g.label),h('span',{class:'pattern-bar-track'},h('span',{class:'pattern-bar-fill',style:'width:'+(max?100*g.medianAbsChange/max:0)+'%'})),
        h('span',{},value(g.medianAbsChange)))));
  }
  function actorList(rows){
    return details('분석 대상 배우 전체 목록 ('+n(rows.length)+'명)',()=>{
      let page=0,filtered=rows;const body=h('div'),pager=h('div',{class:'pager'});
      const paint=()=>{
        page=Math.max(0,Math.min(page,Math.ceil(filtered.length/30)-1));
        body.replaceChildren(table(['배우','ID','구간 수','하락→상승','상승→하락','재출연 구간 / 전체','재출연 동료 수'],
          filtered.slice(page*30,(page+1)*30).map(a=>[button(a.name,()=>callbacks.choose(a.id,a.firstTurn||a.maxDate),{class:'text-btn'}),a.id,n(a.intervals),n(a.troughs),n(a.peaks),n(a.reunionIntervals)+' / '+n(a.intervals)+' ('+rate(a.reunionIntervals,a.intervals)+')',n(a.uniqueReunion)]),'분석 가능한 전체 배우'));
        pager.replaceChildren(button('이전',()=>{page--;paint();},{disabled:page===0}),
          h('span',{},n(filtered.length)+'명 · '+n(page+1)+' / '+n(Math.max(1,Math.ceil(filtered.length/30)))),
          button('다음',()=>{page++;paint();},{disabled:(page+1)*30>=filtered.length}));
      };
      const input=h('input',{type:'search',placeholder:'이름 또는 배우 ID','aria-label':'패턴 배우 목록 검색',oninput:e=>{
        const q=e.target.value.trim().toLocaleLowerCase();filtered=rows.filter(a=>(a.name+' '+a.id).toLocaleLowerCase().includes(q));page=0;paint();}});
      paint();return [p('현재 범위에 포함되는 배우를 모두 표시합니다. 각 배우 행의 횟수는 해당 배우의 전체 인접 구간 기준이며, 동료 수는 배우 ID의 중복을 제거합니다. 이름을 누르면 개별 그래프로 이동합니다.'),input,body,pager];
    });
  }
  function turns(a,selectDate){
    const rows=a.pattern?.rows||[],turns=rows.filter(r=>['trough','peak'].includes(r.shape));
    const box=h('section',{class:'section'},h('h3',{},'모든 방향 전환 ('+n(turns.length)+'곳)'),
      p('하락 → 상승 '+n(turns.filter(r=>r.shape==='trough').length)+'곳 · 상승 → 하락 '+n(turns.filter(r=>r.shape==='peak').length)+'곳. 상위 비율·경계 선별을 하지 않습니다. 날짜를 누르면 그 시점과 뒤 측정일의 출연진이 표시됩니다.'));
    box.append(details('전체 전환 날짜·변화량 펼치기',()=>[table(['직전 측정일','전환일 t₀','뒤 측정일 t₁','방향','앞 Δ','뒤 Δ','D (지표/년)'],
      turns.map(r=>[r.prevDate,button(r.fromDate,()=>selectDate(r.fromDate),{class:'text-btn'}),r.toDate,shape[r.shape],sign(r.beforeChange),sign(r.change),sign(r.D)]),'모든 방향 전환')]));
    if(rows.length)box.append(button('이 배우의 전체 공동출연 명단 CSV',()=>callbacks.export('coactors','all',a.id)));
    return box;
  }
  function interval(area,a,date){
    const r=a.pattern?.rows.find(r=>r.fromDate===date);
    area.replaceChildren(h('h3',{},'선택 구간의 공동출연 패턴'));
    if(!r){area.append(p('이 날짜에서 시작하는 유효한 다음 측정 구간이 없습니다. 다른 측정일을 선택하세요.'));return;}
    area.append(h('p',{class:'point-summary'},r.fromDate+' → '+r.toDate+' · '+shape[r.shape]+' · Δ '+sign(r.change)),
      p('지수·협업 이력의 마감: '+r.fromDate+' 직전. 이 날짜에 처음 함께한 동료는 뒤 측정일에서도 이 구간의 재출연 동료로 세지 않습니다.'),
      p('뒤 측정일 재출연 확인 동료 '+n(r.reunionCount)+' / 공동출연 동료 '+n(r.coactors)+'명 ('+rate(r.reunionCount,r.coactors)+'). 재출연 동료 중 B→A 계산 가능 '+n(r.indexCount)+'명 · 평균 지수 '+(finite(r.meanToA)?sign(r.meanToA)+'%':'계산 불가')+'. ID가 없는 동료는 인원에서 제외합니다.'));
    if(r.status==='unknown')area.append(p('재출연 판정 불가: 기준일 이전 비교 이력이 없거나 출연진 식별 자료가 부족합니다. 확인 0명을 실제 재출연 없음으로 해석하지 않습니다.'));
    for(const [label,target] of [['앞 측정일 '+r.fromDate,r.front],['뒤 측정일 '+r.toDate,r.target]]){
      const sorted=target.list.slice().sort((a,b)=>b.pastJoint-a.pastJoint||a.name.localeCompare(b.name,'ko')||a.id.localeCompare(b.id));
      area.append(details(label+' 공동출연 명단 ('+n(sorted.length)+'명)',()=>[
        p('점수에 포함된 작품: '+target.scoredFilms.map(f=>f.title||f.id).join(', ')+(target.excludedFilms?' · 결측 작품 '+n(target.excludedFilms)+'편의 출연진은 이 표에서 제외':'')),
        p('과거 공동출연 횟수순 표시이며 전원을 포함합니다. 함께 / 따로는 점수 계산 가능한 과거 작품 수입니다. 계산 불가는 효과가 0이라는 뜻이 아닙니다.'),
        table(['동료 B','ID','관측 상태','과거 공동출연 (편)','B→A (%)','A→B (%)','A 함께 / 따로','B 함께 / 따로'],
          sorted.map(b=>[button(b.name,()=>callbacks.choose(b.id),{class:'text-btn'}),b.id,b.pastJoint?'재출연':'이전 협업 미관측',n(b.pastJoint),sign(b.toA),sign(b.fromA),n(b.withA)+' / '+n(b.withoutA),n(b.withB)+' / '+n(b.withoutB)]),label+'의 공동출연진')
      ]));
    }
  }
  window.Exp1PatternsPage={configure,whole,turns,interval};
})();
