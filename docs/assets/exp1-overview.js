/* Bottom-of-page summary for W_market simple. All eligible actors remain visible. */
(() => {
  'use strict';
  const finite=x=>typeof x==='number'&&Number.isFinite(x);
  const num=(x,d=0)=>finite(x)?x.toLocaleString('ko-KR',{maximumFractionDigits:d}):'—';
  const val=x=>!finite(x)?'계산 불가':x!==0&&Math.abs(x)<0.0001?x.toExponential(3):num(x,4);
  const signed=x=>finite(x)?(x>0?'+':'')+val(x):'계산 불가';
  const percent=(a,b)=>b?num(100*a/b,2)+'%':'산출 불가';
  const fraction=(a,b)=>num(a)+' / '+num(b)+' ('+percent(a,b)+')';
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
  let callbacks={},data=null,selectedId=null,revealSelected=false;
  function configure(c){callbacks=c;}
  function bars(title,rows,total){
    return h('figure',{class:'overview-bars','aria-label':title},h('figcaption',{},title),
      rows.map(r=>h('div',{class:'overview-bar-row'},h('span',{},r.label),
        h('span',{class:'overview-track'},h('span',{class:'overview-fill '+r.key,style:'width:'+(total?100*r.n/total:0)+'%'})),
        h('span',{},num(r.n)+' · '+percent(r.n,total)))),p('모든 막대의 전체 길이 = '+num(total)+'. 집단은 서로 겹치지 않습니다.'));
  }
  function indexBars(title,down,up,downCount,upCount){
    const max=Math.max(...[down,up].filter(finite).map(Math.abs),0);
    return h('figure',{class:'overview-bars','aria-label':title},h('figcaption',{},title),
      [['하락 구간','down',down,downCount],['상승 구간','up',up,upCount]].map(([label,key,x,count])=>{
        const width=finite(x)&&max?50*Math.abs(x)/max:0;
        return h('div',{class:'overview-bar-row'},h('span',{},label+' · '+count),
          h('span',{class:'overview-signed-track'},h('span',{class:'overview-zero'}),finite(x)?h('span',{
            class:'overview-signed-fill '+key,style:'left:'+(x<0?50-width:50)+'%;width:'+width+'%'}):null),
          h('span',{},finite(x)?signed(x)+'%':'계산 불가'));
      }),p('가운데 선은 지수 0입니다. 음수는 왼쪽, 양수는 오른쪽입니다. 두 막대는 같은 축척을 쓰며 계산 불가를 0으로 그리지 않습니다.'));
  }
  function render(s,base){
    const box=document.getElementById('market-overview');
    data=s;box.hidden=!s;
    if(!s){box.replaceChildren();return;}
    const c=base.coverage,unknown=s.reunionMissing.reduce((n,r)=>n+r.n,0),missing=s.indexMissing.reduce((n,r)=>n+r.n,0);
    const reasons=h('details',{class:'support'},h('summary',{},'계산 불가의 이유별 수치'),
      h('h4',{},'재출연 판정 불가 구간'),table(['이유','구간 수'],s.reunionMissing.map(r=>[r.label,num(r.n)]),'재출연 판정 불가 이유'),
      h('h4',{},'구간 평균 시너지 지수 계산 불가'),table(['이유','구간 수'],s.indexMissing.map(r=>[r.label,num(r.n)]),'평균 지수 계산 불가 이유'),
      p('위 이유는 각 표 안에서 서로 겹치지 않습니다. 재출연 미관측과 비교 이력 없음은 자료로 지수를 정의할 수 없는 상태이며, 실제 효과가 0이라는 뜻이 아닙니다. 두 표는 서로 다른 계산의 결측이므로 합산하지 않습니다.'),
      p('일부 동료 지수만 계산된 구간은 '+num(s.partialIndexIntervals)+'개입니다. 이 구간의 평균은 계산 가능한 동료만 사용하며, 계산 불가 동료를 0으로 넣지 않습니다.'));
    box.replaceChildren(h('div',{class:'overview-heading'},h('span',{class:'kicker'},'W_market simple · 전체 배우 요약'),
      h('h2',{id:'market-overview-title'},'재출연 후 상승 비율과 배우별 시너지 지수')),
      p('이 표는 위쪽 배우 선택·방향 필터·임시 후보 목록과 관계없이 전체 분석 가능 배우를 사용합니다. 기준일 이전 공동출연이 1회 이상 확인된 동료가 뒤 측정일에 다시 등장하면 재출연으로 셉니다.'),
      h('h3',{},'1. 분석 대상과 계산 기준'),
      table(['구분','수','기준'],[
        ['등록된 국내 영화 출연 배우',num(s.totalActors)+'명','안정적인 배우 ID가 있는 전체 대상. 배우 국적을 확인한 집단은 아닙니다.'],
        ['분석 가능한 배우',num(s.eligibleActors)+'명','W_market이 유효한 서로 다른 개봉일 2개 이상'],
        ['전체 분석 구간',num(s.intervals)+'개','결측 날짜를 제외한 인접 측정일 쌍. 같은 날은 유효 작품 평균.'],
        ['유효 측정일 1개인 배우',num(s.oneMeasuredDate)+'명','날짜 간 변화를 계산할 수 없어 구간 분석에서 제외'],
        ['유효 측정일 0개인 배우',num(s.noMeasuredDates)+'명','유효 개봉일 기록 없음 '+num(s.noDatedCredits)+'명 / 날짜는 있으나 유효 점수 없음 '+num(s.noScoredDatedCredits)+'명']
      ],'분석 대상과 선정 기준'),
      p('W_market = 작품 누적관객 / 해당 개봉연도의 수집된 적격 국내 영화 누적관객 합. Δ = 뒤 측정일 값 − 앞 측정일 값. Δ>0은 상승, Δ<0은 하락, Δ=0은 동일이며 기울기 전환 여부와 무관하게 모든 인접 구간을 포함합니다.'),
      h('h3',{},'2. 전체 수와 결측·계산 불가'),
      table(['계산 항목','전체 분모','유효 / 확인 가능','결측·계산 불가','이유'],[
        ['국내 영화 개봉일',num(c.inWindowFilms)+'편',num(c.datedFilms)+'편',num(c.undatedFilms)+'편','개봉일 누락 또는 유효하지 않은 날짜'],
        ['개봉일 있는 영화의 W_market',num(c.datedFilms)+'편',num(c.scoredFilms)+'편',num(c.unscoredDatedFilms)+'편','양의 관객수 없음: 누락·유효하지 않은 값·0 이하 포함'],
        ['배우의 날짜 간 변화',num(s.totalActors)+'명',num(s.eligibleActors)+'명',num(s.totalActors-s.eligibleActors)+'명','유효 측정일 0개 또는 1개'],
        ['구간별 재출연 판정',num(s.intervals)+'개',num(s.intervals-unknown)+'개',num(unknown)+'개','이전 공동출연 이력 또는 출연진 식별 자료 부족'],
        ['구간 평균 B→A 지수',num(s.intervals)+'개',num(s.validIndexIntervals)+'개',num(missing)+'개','함께 / 따로의 과거 유효 점수 등 비교 자료 부족']
      ],'전체 수와 결측 이유'),
      p('영화·배우·구간은 서로 다른 단위입니다. 위 행의 결측 수를 더하면 안 됩니다. 원자료만으로 API 미제공인지 아직 미수집인지 구분할 수 없어 결측의 원인을 단정하지 않습니다.'),reasons,
      h('h3',{},'3. 재출연했을 때 이전보다 상승한 배우의 비율'),
      table(['비율의 의미','분자 / 분모','결과'],[
        ['전체 분석 배우 중 재출연·상승을 한 번 이상 확인',num(s.risingActors)+' / '+num(s.eligibleActors)+'명',percent(s.risingActors,s.eligibleActors)],
        ['재출연 확인 배우 중 상승을 한 번 이상 확인',num(s.risingActors)+' / '+num(s.reunionActors)+'명',percent(s.risingActors,s.reunionActors)],
        ['재출연 확인 구간 중 상승한 구간 (보조)',num(s.risingIntervals)+' / '+num(s.reunionIntervals)+'개',percent(s.risingIntervals,s.reunionIntervals)]
      ],'배우 단위와 구간 단위 상승 비율'),
      p('“한 번 이상 상승”은 항상 상승하거나 평균적으로 상승한다는 뜻이 아닙니다. 같은 배우가 상승·하락을 모두 겪을 수 있으므로 아래 막대에서 별도 집단으로 구분합니다. 판정 불가 배우도 전체 분석 배우 분모에 남습니다.'),
      bars('전체 분석 배우의 재출연·변화 관측 상태',s.actorGroups,s.eligibleActors),
      bars('재출연 확인 구간의 변화 방향',[
        {key:'up',label:'상승',n:s.risingIntervals},{key:'down',label:'하락',n:s.fallingIntervals},{key:'flat',label:'동일',n:s.flatIntervals}],s.reunionIntervals),
      h('h3',{},'4. 배우별 상승·하락 시점의 시너지 지수 평균'),
      p('각 구간의 뒤 측정일 출연진을 확인하고, 앞 측정일 직전까지의 이력으로 B→A 지수를 구합니다. 먼저 동료 지수를 구간 안에서 평균하고, 다음으로 같은 방향의 유효 구간을 배우 안에서 동일 가중 평균합니다. 이 표는 상승·하락 구간 전체를 사용하며 지수 부호로 동료를 선별하지 않습니다.'),
      p('S(B→A) = 100 × [B와 함께한 A의 과거 작품 평균 / B 없이 출연한 A의 과거 작품 평균 − 1]. 기준일에 처음 만난 동료는 과거 공동출연 지수를 계산할 수 없습니다. 계산 불가는 0과 구별합니다. 이 지수의 %는 W_market 증가율이 아니며, 과거 비교 평균이 작으면 지수가 커져 전체 평균에 큰 영향을 줄 수 있습니다.'),
      indexBars('양쪽 평균이 모두 있는 같은 배우 '+num(s.paired.actors)+'명의 비교',s.paired.downMean,s.paired.upMean,
        num(s.paired.actors)+'명',num(s.paired.actors)+'명'),
      p('위 비교 막대는 상승·하락 평균을 모두 계산할 수 있는 동일 배우 집합에서 배우별 평균을 다시 평균합니다. 각 배우의 가중치는 같습니다. 한쪽 또는 양쪽 계산이 불가능한 배우도 아래 전체 명단에 남습니다.'),
      h('div',{class:'search-tools'},button('전체 배우 요약 CSV',()=>callbacks.export('overview','all')),button('전체 구간·결측 이유 CSV',()=>callbacks.export('intervals','all'))),
      actorTable(s.rows),h('section',{id:'overview-actor',class:'section','aria-label':'하단 선택 배우 상세'}),
      p('이 결과는 관측된 성과와 공동출연 이력의 관계입니다. 제작비·배급·장르·시기·자료 결측을 통제한 인과효과가 아닙니다. 연도별 관객 분모도 현재 자료의 사후 집계입니다.'));
    selectedId=null;
    const initial=s.rows.find(a=>a.id==='10062134')||s.rows[0];
    if(initial)select(initial.id);else document.getElementById('overview-actor').append(p('분석 가능한 배우가 없습니다.'));
  }
  function actorTable(rows){
    let page=0,filtered=rows;const box=h('div'),body=h('div'),pager=h('div',{class:'pager'}),pageSize=25;
    const meanCell=d=>h('div',{},h('strong',{},finite(d.meanIndex)?signed(d.meanIndex)+'%':'계산 불가'),
      h('div',{class:'meta'},'계산 '+num(d.valid)+' / '+num(d.points)+'구간 · 불가 '+num(d.missing)));
    function paint(){
      const pages=Math.max(1,Math.ceil(filtered.length/pageSize));page=Math.max(0,Math.min(page,pages-1));
      body.replaceChildren(table(['배우 / ID','전체 구간','재출연 상승 / 재출연 전체','하락 시 평균 B→A','상승 시 평균 B→A','재출연 판정 불가'],
        filtered.slice(page*pageSize,(page+1)*pageSize).map(a=>[
          h('div',{},button(a.name,()=>select(a.id,true),{class:'text-btn'}),h('div',{class:'meta'},a.id)),num(a.intervals),
          fraction(a.up.reunion,a.hitIntervals),meanCell(a.down),meanCell(a.up),num(a.unknownIntervals)+'구간'
        ]),'배우별 상승 하락 평균 시너지 지수'));
      pager.replaceChildren(button('이전',()=>{page--;paint();},{disabled:page===0}),
        h('span',{class:'meta'},num(filtered.length)+'명 · '+num(page+1)+' / '+num(pages)+'페이지'),
        button('다음',()=>{page++;paint();},{disabled:page>=pages-1}));
    }
    box.append(p('배우 이름을 누르면 바로 아래에 그 배우의 비교 막대와 모든 날짜별 지수가 나옵니다. 검색·페이지 이동은 명단 표시만 바꾸며 위 전체 비율과 그래프에는 영향을 주지 않습니다.'),
      h('input',{type:'search',placeholder:'이름 또는 배우 ID','aria-label':'하단 전체 배우 검색',oninput:e=>{
        const q=e.target.value.trim().normalize('NFKC').toLocaleLowerCase();filtered=rows.filter(a=>(a.name+' '+a.id).normalize('NFKC').toLocaleLowerCase().includes(q));page=0;paint();}}),body,pager);
    paint();return box;
  }
  function select(id,reveal=false){
    selectedId=id;revealSelected=reveal;document.getElementById('overview-actor').replaceChildren(p('선택한 배우의 상승·하락 구간을 불러오는 중…'));
    callbacks.actor(id);
  }
  function actor(detail){
    if(!detail||detail.summary.id!==selectedId||!data)return;
    const a=detail.summary,box=document.getElementById('overview-actor');
    const reasons=Object.fromEntries(data.indexMissing.map(r=>[r.key,r.label]));
    const meanCell=r=>finite(r.meanToA)?signed(r.meanToA)+'%':reasons[r.indexMissingReason]||'계산 불가';
    const dates=h('details',{class:'support'},h('summary',{},'모든 상승·하락·동일 구간 ('+num(detail.rows.length)+'개)'));
    dates.addEventListener('toggle',()=>{
      if(!dates.open||dates.childElementCount>1)return;
      dates.append(table(['앞 → 뒤 측정일','변화 방향','Δ W_market','평균 B→A','재출연 확인 동료','지수 계산 가능 / 재출연 동료'],
        detail.rows.map(r=>[button(r.fromDate+' → '+r.toDate,()=>callbacks.choose(a.id,r.fromDate),{class:'text-btn'}),
          r.change>0?'상승':r.change<0?'하락':'동일',signed(r.change),meanCell(r),num(r.reunionCount)+'명',num(r.indexCount)+' / '+num(r.reunionCount)+'명']),
        '선택 배우의 모든 구간별 평균 지수'));
    });
    box.replaceChildren(h('h3',{},a.name+' · 상승·하락 시점 비교'),p('배우 ID '+a.id+' · 재출연 상승 '+fraction(a.up.reunion,a.hitIntervals)+' · 재출연 판정 불가 '+num(a.unknownIntervals)+'구간'),
      indexBars(a.name+'의 방향별 평균 시너지 지수',a.down.meanIndex,a.up.meanIndex,
        '계산 '+num(a.down.valid)+' / '+num(a.down.points)+'구간','계산 '+num(a.up.valid)+' / '+num(a.up.points)+'구간'),
      p('계산 구간이 0개이면 평균은 계산 불가입니다. 전체 구간 표에서 날짜를 누르면 기존 배우 그래프와 해당 날짜의 공동출연 명단으로 이동합니다.'),dates);
    if(revealSelected){box.scrollIntoView({behavior:'smooth',block:'start'});revealSelected=false;}
  }
  window.Exp1Overview={configure,render,actor};
})();
