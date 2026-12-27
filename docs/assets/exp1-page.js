(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const finite = v => typeof v === 'number' && Number.isFinite(v);
  const number = (v, digits=2) => finite(v) ? v.toLocaleString('ko-KR',{maximumFractionDigits:digits}) : '—';
  const signed = (v, config=appliedConfig) => {
    if (!finite(v)) return '—';
    if (v === 0) return '0';
    const label = Math.abs(v) < 0.001 ? v.toExponential(3) : number(v,config?.metric && config.metric !== 'sp' ? 8 : 3);
    return (v > 0 ? '+' : '') + label;
  };
  const axisNumber = v => v > 0 && (v < 0.001 || v >= 100000) ? v.toExponential(2) : number(v,6);
  const cutoffNumber = v => v > 0 && v < 0.001 ? v.toExponential(3) : number(v,8);
  const fmtSP = v => finite(v) ? (v !== 0 && Math.abs(v) < 1e-8 ? v.toExponential(5) : number(v,appliedConfig?.metric && appliedConfig.metric !== 'sp' ? 8 : 6)) : '산출 불가';
  const exact = v => finite(v) ? String(v) : '산출 불가';
  const normalize = s => String(s ?? '').normalize('NFKC').toLocaleLowerCase().replace(/\s+/g,'');
  const count = n => number(n,0);
  function h(tag,attrs={},...children) {
    const node=document.createElement(tag);
    Object.entries(attrs).forEach(([k,v])=>{
      if(v===null||v===undefined||v===false)return;
      if(k==='class')node.className=v;
      else if(k.startsWith('on')&&typeof v==='function')node.addEventListener(k.slice(2),v);
      else node.setAttribute(k,String(v));
    });
    children.flat(Infinity).forEach(c=>{if(c!==undefined&&c!==null&&c!==false)node.append(c);});
    return node;
  }
  const p = (s,c='help') => h('p',{class:c},s);
  const btn = (s,fn,attrs={}) => h('button',{type:'button',class:'btn',onclick:fn,...attrs},s);
  const detail = (s,...kids) => h('details',{class:'support'},h('summary',{},s),...kids);
  function table(headers,rows,label) {
    return h('div',{class:'scroller',tabindex:'0','aria-label':label},h('table',{'aria-label':label},
      h('thead',{},h('tr',{},headers.map(x=>h('th',{scope:'col'},x)))),
      h('tbody',{},rows.map(cells=>h('tr',{},cells.map(x=>h('td',{},x)))))));
  }
  const typedDate = d => /^\d{4}-\d{2}-\d{2}$/.test(d||'') ? Date.parse(d+'T00:00:00Z') : NaN;
  const simple = () => appliedConfig?.metric === 'simple';
  const classOf = delta => delta===0 ? '' : delta>0 ? 'up' : 'down';
  const direction = delta => simple() ? (delta>0?'상승':delta<0?'하락':'동일') : delta>0 ? '하락 → 상승' : '상승 → 하락';
  const status = (str) => { $('load-status').textContent=str; $('load-status').hidden=!str; };
  const storeKey='exp1-temporary-candidates-v1';
  let shortlist=new Set();
  try { const a=JSON.parse(sessionStorage.getItem(storeKey)||'[]'); if(Array.isArray(a))shortlist=new Set(a.filter(i=>typeof i==='string')); } catch (_) {}
  function persistList(){try {sessionStorage.setItem(storeKey,JSON.stringify([...shortlist]));}catch(_){}}
  let worker,roster=[],byId=new Map(),unlinked=[],summary=null,registryAvailable=false;
  let isExample=false,selectedId=null,current=null,sequence=0,desiredDate='',openResults=false,resultPage=0,actorRows=[],disposeChart=()=>{};
  let appliedConfig=null, previousResult=null, calculationRequest=null;
  let calculating=false, resultsWereOpen=false, patternRequest=0, exportRequest=0, patternScroll=false;
  const patterns=window.Exp1PatternsPage;
  const overview=window.Exp1Overview;
  let overviewRequest=0;
  const metricSymbol = (config=appliedConfig) => config?.metric && config.metric !== 'sp' ? 'W_market' : 'SP';
  const rateUnit = (config=appliedConfig) => metricSymbol(config)+'/년';
  const chartTitle = () => appliedConfig?.metric && appliedConfig.metric !== 'sp' ? '개봉일별 W_market' : '개봉일별 스타 파워';
  function syncMetricControls(){
    const market=appliedConfig.metric !== 'sp';
    $('metric-sp').setAttribute('aria-pressed',String(!market));
    $('metric-market').setAttribute('aria-pressed',String(appliedConfig.metric === 'market'));
    $('metric-simple').setAttribute('aria-pressed',String(simple()));
    $('criteria').hidden=simple();
    $('overview-link').hidden=!simple();
    $('cohort-title').textContent=simple()?'보조 분석 · 앞 측정일 이전 동료의 재출연 확인 비중':'선정된 배우·전환점의 재출연 확인 비중 (보조 분석)';
    const scope=$('actor-mode');
    scope.querySelector('[value=rise]').textContent=simple()?'상승 구간이 있는 배우':'하락 → 상승 후보';
    scope.querySelector('[value=fall]').textContent=simple()?'하락 구간이 있는 배우':'상승 → 하락 후보';
    scope.querySelector('[value=flat]').hidden=!simple();
    if (!simple() && scope.value==='flat') scope.value='all';
    $('study-description').textContent='개봉일별 '+(market?'W_market':'스타 파워(SP)')+'가 하락에서 상승으로, 또는 상승에서 하락으로 바뀐 작품을 확인.';
    if (simple()) $('study-description').textContent='배우별로 인접한 모든 측정일의 시장 점유율 변화와 과거 동료의 재출연을 확인합니다.';
    const metricNote=market
      ? 'W_market = 작품 누적관객 ÷ 해당 개봉연도 적격 국내 영화의 누적관객 합. 원래 비율로 표시하며 출연 순서·과거 이력 가중치와 10,000배는 적용하지 않습니다.'
      : 'SP = 10,000 × W_market × W_role × W_history. 지표를 바꾸면 모든 결과를 다시 계산하고 변곡점 기준은 자동으로 돌아갑니다.';
    $('metric-help').textContent=metricNote+(simple()?' 모든 분석 가능 배우의 인접 측정 구간을 포함합니다.':' 현재 모드는 경계로 선정한 전환점의 보조 분석입니다. 전체 인접 구간은 W_market simple에서 확인하세요.');
  }
  function maximumChangeSection(change,selectDate){
    const box=h('section',{class:'section max-change','aria-label':'배우별 최대 변화 구간'},h('h3',{},'배우별 최대 변화 구간'));
    box.append(p('결측을 제외한 인접 측정일의 변화량 |Δ|가 가장 큰 구간 1개입니다. 선정에는 개봉 간격을 쓰지 않으며, 동률이면 가장 이른 구간을 표시합니다.'));
    if(!change){box.append(p('값이 있는 서로 다른 개봉일이 2개 이상 필요합니다.'));return box;}
    const value=v=>h('span',{title:exact(v)},fmtSP(v));
    box.append(table(['시점','개봉일',metricSymbol()],[
      ['t₀',btn(change.fromDate,()=>selectDate(change.fromDate),{class:'text-btn'}),value(change.fromValue)],
      ['t₁',btn(change.toDate,()=>selectDate(change.toDate),{class:'text-btn'}),value(change.toValue)]
    ],'최대 변화 구간의 두 측정일'));
    box.append(h('p',{class:'point-summary'},'변화량 Δ = ',h('strong',{title:exact(change.change)},signed(change.change)),
      ' '+metricSymbol()+' · 개봉 간격 '+count(change.days)+'일 · Δ ÷ 일수 = ',
      h('strong',{title:exact(change.perDay)},signed(change.perDay)),' '+metricSymbol()+'/일'),
      p(simple()?'Δ = 뒤 측정값 − 앞 측정값입니다.':'Δ = t₁의 값 − t₀의 값입니다. 아래 D는 두 기울기의 차이로, 이 구간의 변화량 Δ와는 다릅니다.'));
    if(change.skippedDates)box.append(p('사이에 있는 결측 개봉일 '+count(change.skippedDates)+'개는 계산에서 제외했고 실제 날짜 간격은 유지했습니다.'));
    return box;
  }
  const pageSize=6;
  function toggleResults(open){
    openResults=open;
    $('actor-results').hidden=!open;
    $('results-toggle').setAttribute('aria-expanded',String(open));
    $('results-toggle').textContent=open?'배우 목록 닫기':'배우 목록 보기';
    if(open)renderRows();
  }
  function syncListLabel(){
    $('actor-mode').querySelector('option[value="list"]').textContent='임시 후보 목록 ('+count(shortlist.size)+')';
  }
  function findRows(){
    const q=normalize($('actor-query').value), mode=$('actor-mode').value;
    const matches=x=>!q||normalize(x.name).includes(q)||normalize(x.id).includes(q);
    if(['rise','fall','flat'].includes(mode)){
      return (summary?.candidates?.[mode]||[]).filter(matches).map(c=>({record:byId.get(String(c.id)),date:c.date,change:c.change})).filter(x=>x.record);
    }
    const list=mode==='list' ? [...shortlist].map(id=>byId.get(id)).filter(Boolean) : roster;
    const rows=list.filter(matches).map(record=>({record}));
    if(q&&mode==='all')unlinked.forEach(record=>{if(normalize(record.name).includes(q))rows.push({record,unlinked:true});});
    return rows;
  }
  function updateRows(){resultPage=0;actorRows=findRows();toggleResults(true);}
  function renderRows(){
    const box=$('results-list'),pager=$('results-pages'),mode=$('actor-mode').value;
    const pages=Math.ceil(actorRows.length/pageSize);
    resultPage=Math.max(0,Math.min(resultPage,pages-1));
    const start=resultPage*pageSize, end=Math.min(start+pageSize,actorRows.length);
    const unit=mode==='all'?'건':'명';
    const note=['rise','fall','flat'].includes(mode) ? (simple()?' · 첫 해당 구간의 앞 개봉일 순':' · 배우별 해당 방향의 첫 전환일 순') : mode==='list'?' · 이 탭에서만 보관':'';
    $('results-count').textContent=actorRows.length?'검색 결과 '+count(actorRows.length)+unit+' · '+count(start+1)+'–'+count(end)+note:
      (mode==='list'&&!shortlist.size?'아직 임시 후보가 없습니다. 배우를 연 뒤 ‘임시 후보에 추가’를 누르세요.':'조건에 맞는 배우 또는 출연 기록이 없습니다.');
    box.replaceChildren();pager.replaceChildren();
    actorRows.slice(start,end).forEach(item=>{
      const a=item.record;
      const sub=item.unlinked ? 'ID 미기재 · '+(a.title||'제목 미상')+' · '+(a.date||'개봉일 미상') :
        'ID '+a.id+' · 성별 '+(a.gender||'미기재')+' · '+ (item.date?item.date+' · '+signed(item.change):'국내 '+count(a.filmCount)+'편 · '+metricSymbol()+' '+count(a.scoredCount)+'편');
      box.append(btn('',()=>{item.unlinked?showUnlinked(a):choose(a.id,item.date);},{
        class:'btn result','aria-current':!item.unlinked&&String(a.id)===selectedId?'true':null
      }));
      box.lastChild.append(h('strong',{},a.name||'이름 미기재'),h('span',{class:'meta'},sub));
    });
    if(pages>1)pager.append(
      btn('이전',()=>{resultPage--;renderRows();},{disabled:resultPage===0}),
      h('span',{class:'meta'},count(resultPage+1)+' / '+count(pages)),
      btn('다음',()=>{resultPage++;renderRows();},{disabled:resultPage>=pages-1}));
  }
  function choose(id,date,close=true,example=false){
    id=String(id);
    if(calculating||!byId.has(id))return;
    if(close)toggleResults(false);
    selectedId=id;desiredDate=date||'';isExample=example;
    if(current?.id===id){renderActor(current);return;}
    current=null;disposeChart();$('actor-panel').hidden=true;
    status((byId.get(id).name||'선택한 배우')+'의 출연 기록을 불러오는 중…');
    worker.postMessage({type:'actor',request:++sequence,id});
  }
  function showUnlinked(a){
    ++sequence; selectedId=null;current=null;disposeChart();status('');toggleResults(false);
    const panel=$('actor-panel');panel.hidden=false;
    panel.replaceChildren(h('h2',{},(a.name||'이름 미기재')+' · ID 없는 출연 기록'),
      p('배우 ID가 없어 다른 작품의 동명 인물과 연결하지 않았습니다. 이 기록만으로는 개인 시계열·선정 전환점·재출연을 판정할 수 없습니다.'),
      h('p',{},filmName({id:a.filmId,title:a.title}),' · '+(a.date||'개봉일 미상')));
  }
  function filmName(f) {
    const name=f.title||'제목 미상';
    return /^\d+$/.test(String(f.id||''))?h('a',{href:'detail.html?movieCd='+encodeURIComponent(f.id)},name):h('span',{},name);
  }
  function makeListButton(a){
    const refresh=el=>{const on=shortlist.has(String(a.id));el.textContent=on?'임시 후보에서 빼기':'임시 후보에 추가';el.setAttribute('aria-pressed',String(on));};
    const b=btn('',()=>{const id=String(a.id);if(shortlist.has(id))shortlist.delete(id);else shortlist.add(id);
      persistList();syncListLabel();refresh(b);if($('actor-mode').value==='list'){actorRows=findRows();if(openResults)renderRows();}
    },{class:'btn small'});refresh(b);return b;
  }
  function windowDetails(windows, selectDate) {
    const box = detail('모든 측정 구간의 D (' + count(windows.length) + '개)');
    box.addEventListener('toggle', () => {
      if (!box.open || box.childElementCount > 1) return;
      if (!windows.length) {
        box.append(p('D를 계산하려면 '+metricSymbol()+' 값이 있는 서로 다른 개봉일이 3개 이상 필요합니다.'));
        return;
      }
      const cell = value => h('span', {title: exact(value)}, signed(value));
      const rows = windows.map(w => {
        let shape = '방향 유지';
        if (w.turn === 'rise' || w.turn === 'fall') shape = direction(w.change);
        else if (!w.beforeSlope || !w.afterSlope) shape = '수평 구간 포함';
        return [
          btn(w.date, () => selectDate(w.date), {class:'text-btn', title:w.prevDate+' → '+w.date+' → '+w.nextDate}),
          count(w.beforeDays)+' / '+count(w.afterDays), cell(w.beforeSPChange), cell(w.afterSPChange),
          cell(w.beforeSlope), cell(w.afterSlope), cell(w.change), shape, w.selected ? '선정' : '—'
        ];
      });
      box.append(p(metricSymbol()+' 값이 있는 연속 세 개봉일마다 가운데 날짜를 표시합니다. Δ는 값의 차이, G와 D는 연 단위 변화율과 그 차이입니다.'),
        table(['가운데 날짜', '앞 / 뒤 일수', '앞 Δ'+metricSymbol(), '뒤 Δ'+metricSymbol(), 'G₀ ('+rateUnit()+')', 'G₁ ('+rateUnit()+')', 'D ('+rateUnit()+')', '경로', '후보'], rows, '배우의 전체 D'));
    });
    return box;
  }
  function pairDetails(points,selectDate) {
    const box=detail('모든 인접 측정일의 변화량 ('+count(points.length)+'개)');
    box.addEventListener('toggle',()=>{
      if (!box.open || box.childElementCount>1) return;
      if (!points.length) {box.append(p('측정 가능한 서로 다른 개봉일이 2개 이상 필요합니다.'));return;}
      box.append(table(['앞 개봉일','뒤 개봉일','앞 W_market','뒤 W_market','Δ (뒤−앞)','방향','간격(일)','사이 결측일 수'],
        points.map(w=>[btn(w.date,()=>selectDate(w.date),{class:'text-btn'}),w.nextDate,fmtSP(w.sp),fmtSP(w.nextSp),
          signed(w.change),direction(w.change),count(w.days),count(w.skippedDates)]),'모든 인접 구간'));
    });
    return box;
  }
  const oxLabel=v=>v==='NA'?'판정 불가':v;
  const oxRate=(n,d)=>d?(100*n/d).toFixed(2)+'%':'—';
  function oxChange(x,d=4){
    return finite(x)?(x>0?'+':'')+(100*x).toFixed(d)+'%p':'—';
  }
  function oxComparison(data){
    const {hit,miss}=data;
    const items=[['상승률','up'],['하락률','down'],['평균 시장 점유율 변화','change'],
      ['평균 절대 변화량','abs'],['변화량 중앙값','median']];
    const rows=items.map(([name,key],i)=>{
      const x=hit[key],y=miss[key];
      const format=v=>!finite(v)?'—':i<2?oxRate(v,1):key==='abs'?(100*v).toFixed(4)+'%p':oxChange(v);
      return [name,format(x),format(y),finite(x)&&finite(y)?oxChange(x-y,i<2?2:4):'—'];
    });
    return table(['지표','재출연 구간','미관측 구간','차이 (재출연 − 미관측)'],
      [['구간 수',count(hit.n),count(miss.n),'—'],...rows],'재출연과 미관측 구간의 성과 비교');
  }
  function renderOX(s){
    const box=$('actor-ox');
    box.replaceChildren();
    box.hidden=!s;
    if(!s)return;
    const metric=(label,value,sub)=>h('div',{},h('span',{},label),h('strong',{},value),h('span',{},sub));
    const cards=h('div',{class:'ox-cards'},
      metric('재출연율',oxRate(s.yes,s.eligible),'판정 가능 '+count(s.eligible)+'명 기준'),
      metric('O · 재출연 확인',count(s.yes)+'명','재출연 동료 중앙값 '+count(s.medianPartners)+'명'),
      metric('X · 재출연 미관측',count(s.no)+'명','판정 가능 배우 중 '+oxRate(s.no,s.eligible)),
      metric('판정 불가',count(s.excluded)+'명','전체 '+count(s.total)+'명 중 제외'));
    const chart=h('div',{class:'ox-share','aria-hidden':'true'},h('i',{}));
    chart.firstChild.style.width=(s.eligible?100*s.yes/s.eligible:0)+'%';
    chart.hidden=!s.eligible;
    box.append(h('h2',{},'배우 단위 재출연 O/X'),cards,chart,
      p('같은 동료와 서로 다른 개봉일에 두 번 이상 함께 출연하면 O입니다. 동료 ID를 확인한 날이 2일 이상이지만 같은 동료가 다시 보이지 않으면 X로 셉니다. 배우 한 명을 한 번만 집계합니다.'),
      p('관객수 결측 작품도 이력에 포함합니다. 동료 ID가 확인된 날짜가 2일 미만이면 판정할 수 없습니다. X는 현재 자료에서의 미관측을 뜻합니다.'),
      h('h3',{},'같은 배우의 재출연 구간과 미관측 구간 비교'),
      p('두 종류의 구간을 모두 경험한 배우 '+count(s.paired)+'명 · 배우별로 지표를 계산한 뒤 같은 비중으로 평균했습니다.','point-summary'),
      oxComparison(s),
      p('앞 측정일과 뒤 측정일은 W_market을 계산할 수 있는 연속 두 개봉일입니다. 뒤 측정일의 측정 작품에 그날 이전에 함께한 동료가 있으면 재출연입니다. 앞 측정일이나 중간 결측일에 처음 함께한 동료도 포함합니다.'),
      p('과거 동료가 없거나 출연진 정보 부족으로 재출연을 판단할 수 없는 구간은 제외합니다. 차이는 관측된 연관성이며 인과효과로 해석할 수 없습니다.'));
    const list=detail('전체 배우 O/X 명단 · 이름 또는 ID로 찾기');
    const query=h('input',{type:'search',placeholder:'배우 이름 또는 ID','aria-label':'재출연 명단에서 검색'});
    const filter=h('select',{'aria-label':'재출연 여부'},[['','전체'],['O','O · 확인'],['X','X · 미관측'],['NA','판정 불가']].map(([value,text])=>h('option',{value},text)));
    const target=h('div',{}),pager=h('div',{class:'pager'});
    let page=0;
    function draw(){
      const q=normalize(query.value);
      const rs=s.rows.filter(r=>(!filter.value||filter.value===r.status)&&(!q||normalize(r.name).includes(q)||r.id.includes(q)));
      const start=25*page;
      target.replaceChildren(rs.length?table(['배우','배우 ID','O/X','동료 확인일 수','재출연 동료 수','첫 재출연일'],
        rs.slice(start,start+25).map(r=>[btn(r.name,()=>{patternScroll=true;choose(r.id);},{class:'text-btn'}),r.id,oxLabel(r.status),count(r.creditDays),r.status==='NA'?'—':count(r.returns),r.firstReturn||'—']),'전체 배우 재출연 명단'):p('검색 결과가 없습니다.'));
      pager.replaceChildren(btn('이전',()=>{page--;draw();},{disabled:!page}),
        h('span',{},count(rs.length)+'명 · '+count(rs.length?page+1:0)+' / '+count(Math.ceil(rs.length/25))),
        btn('다음',()=>{page++;draw();},{disabled:start+25>=rs.length}));
    }
    query.oninput=filter.onchange=()=>{page=0;draw();};
    list.addEventListener('toggle',()=>{if(list.open)draw();});
    list.append(h('div',{class:'search-tools'},query,filter),target,pager);
    box.append(btn('전체 배우 O/X CSV',()=>{if(!calculating&&simple())worker.postMessage({type:'export',request:++exportRequest,kind:'actor-ox'});},{class:'btn small'}),list);
  }
  function careerView(a){
    const c=a.pattern.career;
    const title=h('h3',{},(a.name||a.id)+' · 재출연 '+oxLabel(c.status));
    const box=h('section',{class:'section ox-person'},title);
    box.append(p('동료 ID가 확인된 개봉일 '+count(c.creditDays)+'개 · 공동출연 동료 '+count(c.partners)+'명 · 재출연 동료 '+(c.status==='NA'?'판정 불가':count(c.returns)+'명')+' · 첫 재출연일 '+(c.firstReturn||'—'),'point-summary'));
    if(c.hit.n||c.miss.n)box.append(oxComparison(c),p('판정 불가 '+count(c.unknown)+'구간. 양쪽 구간이 모두 있어야 차이를 계산합니다.'));
    const rows=c.coactors.filter(b=>b.days.length>=2);
    if(rows.length){
      const list=detail('재출연 동료별 개봉일과 작품 전체 보기 ('+count(rows.length)+'명)');
      list.addEventListener('toggle',()=>{
        if(!list.open||list.childElementCount>1)return;
        list.append(table(['동료','배우 ID','공동출연일 수','개봉일과 작품'],rows.map(b=>[
          b.name,b.id,b.days.length,b.days.map(d=>d.date+' '+d.titles.join(', ')).join(' → ')
        ]),'배우별 재출연 이력'));
      });
      box.append(list);
    }
    return box;
  }
  function reunionViews(a,selectDate){
    const {rows,uniqueReunion,stats,population,skipped}=a.pattern;
    const title=a.name||a.id;
    const first=h('section',{class:'section rv'},h('h3',{},'보조 분석 1. 재출연 배우들의 출연 이력'));
    const second=h('section',{class:'section rv'},h('h3',{},'보조 분석 2. 비대칭 시너지와 재출연 성과'));
    const wrap=h('div',{},first,second);
    const percent=(x,y)=>y?number(100*x/y,2)+'%':'—';
    const pp=x=>finite(x)?(x>0?'+':'')+number(100*x,4)+'%p':'—';
    const index=x=>finite(x)?(x>0?'+':'')+number(x,3)+'%':'—';
    const hitRows=rows.filter(r=>r.reunionCount);
    const max=Math.max(0,...rows.map(r=>r.reunionCount));
    const track=h('div',{class:'rv-track'});
    const labels=h('div',{class:'rv-labels'});
    const info=h('div',{'aria-live':'polite'});
    const buttons=new Map();
    for(const r of rows){
      const label=r.toDate+' · '+r.target.scoredFilms.map(f=>f.title).join(', ')+' · 재출연 '+r.reunionCount+'명 · '+pp(r.change);
      const b=btn('',()=>selectDate(r.fromDate),{class:'rv-column',title:label,'aria-label':label,'aria-pressed':'false'});
      const mark=h('i',{class:r.change>0?'rv-pos':r.change<0?'rv-neg':'rv-gray'});
      mark.style.height=r.reunionCount?Math.max(4,100*r.reunionCount/max)+'%':'2px';
      if(!r.reunionCount)mark.className='rv-gray';
      b.append(mark);track.append(b);buttons.set(r.fromDate,b);
    }
    if(rows.length)labels.append(h('span',{},rows[0].toDate),h('span',{},rows.at(-1).toDate));
    first.append(p(title+' · 재출연 동료 '+count(uniqueReunion)+'명(중복 제외) · 재출연 확인 '+count(hitRows.length)+' / '+count(rows.length)+'구간','point-summary'),
      p('여기부터는 시너지 계산 시점에 맞춰 앞 측정일 직전까지 함께한 동료만 추적합니다. 주 분석과 인원수가 다를 수 있습니다. 막대 높이는 뒤 측정일의 재출연 인원입니다. 개봉 순서대로 나열하며 처음에는 최근 재출연 구간을 표시합니다.'),
      h('div',{class:'rv-key'},h('b',{},'▲ 점유율 상승'),h('b',{},'▼ 하락'), '회색은 동일 또는 재출연 미확인 · 최고 '+max+'명'));
    if(rows.length)first.append(track,labels);
    first.append(info);
    const history=new Map();
    for(const d of a.days)for(const f of d.films)for(const b of f.cast){
      if(!b.id||b.id===a.id)continue;
      if(!history.has(b.id))history.set(b.id,[]);
      history.get(b.id).push({date:d.date,title:f.title||f.id,valid:finite(f.sp)});
    }
    const selected=h('div',{class:'rv-selected'});
    second.append(p('A는 분석 대상 배우, B는 과거 동료입니다. 화살표의 도착점이 성과를 측정하는 배우입니다. B→A는 B와 함께했을 때 A의 과거 평균 점유율이 B 없이 출연했을 때보다 몇 % 달랐는지 나타냅니다. A→B는 B의 점유율로 계산합니다.'),
      p('두 지수 모두 앞 측정일 직전까지의 작품으로 계산합니다. 지수의 대소는 상대 비교이며 양쪽 모두 음수일 수도 있습니다.'));
    const groups=['B→A > A→B','B→A < A→B','두 지수 동일','한쪽 이상 결측'];
    function summary(label,data){
      const scale=Math.max(...data.map(g=>g.n?g.hits/g.n:0),0.000001);
      const meter=(x,y,max,color)=>{
        const bar=h('i',{class:color});
        bar.style.width=(y?100*x/y/max:0)+'%';
        return h('div',{class:'rv-meter'},percent(x,y),h('div',{},bar));
      };
      return h('div',{},h('h4',{},label),
        table(['지수 비교','재출연 / 비교 건수','재출연율','상승 / 재출연','상승률','평균 Δ 점유율'],
          data.map((g,i)=>[groups[i],count(g.hits)+' / '+count(g.n),meter(g.hits,g.n,scale,'rv-blue'),
            count(g.up)+' / '+count(g.hits),meter(g.up,g.hits,1,'rv-pos'),pp(g.hits?g.sum/g.hits:null)]),label));
    }
    function gap(g){
      const [l,r]=g;
      const diff=(a,b,den1,den2,places)=>den1&&den2?oxChange(a/den1-b/den2,places):'—';
      return p('B→A가 더 큰 경우와 A→B가 더 큰 경우의 차이 · 재출연율 '+diff(l.hits,r.hits,l.n,r.n,2)+
        ' · 재출연 시 상승률 '+diff(l.up,r.up,l.hits,r.hits,2)+' · 평균 점유율 변화 '+diff(l.sum,r.sum,l.hits,r.hits,4),'point-summary');
    }
    second.append(summary(title+' (A) · 과거 동료별 비교',stats),gap(stats),summary('전체 분석 배우 · 과거 동료별 비교',population),gap(population),
      p('한 건은 A와 과거 동료 B 한 명의 한 구간입니다. 재출연율은 뒤 측정일에 B가 다시 나온 비율이며, 상승률과 평균 변화는 재출연 건만 집계합니다. 같은 구간에 동료가 여러 명이면 성과도 반복 집계됩니다.'),
      p('재출연율 막대는 각 표의 최댓값, 상승률은 100% 기준입니다. 뒤 측정일 출연진 식별이 불완전한 구간은 두 집계표에서 제외합니다(선택 배우 '+count(skipped)+'구간). — 는 계산 불가입니다. 관측된 관계로 인과효과를 판단할 수 없습니다.'),selected);
    function show(date){
      const r=rows.find(x=>x.fromDate===date);
      for(const [key,b] of buttons)b.setAttribute('aria-pressed',String(key===date));
      const active=buttons.get(date);
      if(active)requestAnimationFrame(()=>{track.scrollLeft=active.getBoundingClientRect().left-track.getBoundingClientRect().left+track.scrollLeft-track.clientWidth/2;});
      info.replaceChildren();selected.replaceChildren();
      if(!r){info.append(p(rows.length?'해당 날짜에서 시작하는 구간이 없습니다. 위 막대를 선택하세요.':'비교할 측정일이 두 개 이상 필요합니다.'));return;}
      const names=r.target.scoredFilms.map(f=>f.title||f.id).join(', ');
      const hits=r.target.hits.slice().sort((x,y)=>y.pastJoint-x.pastJoint||x.name.localeCompare(y.name,'ko'));
      info.append(h('strong',{},r.fromDate+' → '+r.toDate+' · '+names),p('재출연 '+hits.length+'명 / 식별된 동료 '+r.coactors+'명 · W_market '+number(100*r.fromValue,4)+'% → '+number(100*r.toValue,4)+'% ('+pp(r.change)+')','point-summary'));
      if(r.incompleteCast)info.append(p('출연진 식별이 불완전하여 아래 집계에서는 제외한 구간입니다.'));
      if(!hits.length){info.append(p(r.status==='unknown'?'과거 기록 또는 출연진 정보가 부족해 판정할 수 없습니다.':'이 구간에서 이전 동료의 재출연이 확인되지 않았습니다.'));return;}
      const titles=b=>history.get(b.id).filter(f=>f.date<date).map(f=>f.date+' '+f.title+(f.valid?'':' (점유율 결측)')).join(' → ');
      info.append(table(['재출연 동료 B','과거 공동출연','과거 작품 · 개봉 순서','이번 공동출연작'],hits.map(b=>[b.name+' · '+b.id,b.pastJoint+'편',titles(b),
        a.days.find(d=>d.date===r.toDate).films.filter(f=>finite(f.sp)&&f.cast.some(c=>c.id===b.id)).map(f=>f.title||f.id).join(', ')]),'재출연 배우별 출연 이력'));
      selected.append(h('h4',{},r.toDate+' · '+names+' · A의 점유율 변화 '+pp(r.change)),
        table(['동료 B','B→A · A가 받은 지수','A→B · B가 받은 지수','차이 (B→A − A→B)','A 함께 / 따로','B 함께 / 따로'],
          hits.map(b=>[b.name+' · '+b.id,index(b.toA),index(b.fromA),finite(b.toA)&&finite(b.fromA)?pp((b.toA-b.fromA)/100):'—',
            b.withA+' / '+b.withoutA,b.withB+' / '+b.withoutB]),'동료별 양방향 시너지'),
        p('함께 / 따로는 지수 계산에 사용한 과거 작품 수입니다. 점유율 결측 작품은 이력에만 포함합니다.'));
    }
    return {wrap,show};
  }
  function renderActor(a){
    disposeChart();disposeChart=()=>{};status('');
    const panel=$('actor-panel');panel.hidden=false;
    if(patternScroll){requestAnimationFrame(()=>panel.scrollIntoView({behavior:'smooth',block:'start'}));patternScroll=false;}
    panel.replaceChildren(h('div',{class:'panel-title'},h('div',{},h('h2',{},a.name||'이름 미기재'),
      p((isExample?'기본 예시 · ':'')+'배우 ID '+a.id+' · 성별 '+(a.gender||'미기재')+' · 국내 영화 '+count(a.filmCount)+'편 · '+metricSymbol()+' 산출 '+count(a.scoredCount)+'편 · '+(simple()?'인접 구간 '+count(a.pointCount)+'개':'선정 전환점 '+count(a.pointCount)+'곳'),'meta')), makeListButton(a)));
    const days=a.days||[], pts=a.points||[], dated=days.filter(d=>finite(typedDate(d.date))), valid=dated.filter(d=>finite(d.sp));
    if(simple()&&!desiredDate){
      const recent=a.pattern.rows.slice().reverse().find(r=>r.reunionCount);
      if(recent)desiredDate=recent.fromDate;
    }
    const idx=Math.max(0,pts.findIndex(x=>x.date===desiredDate));
    let selectedPoint=pts[idx]||null;
    const figure=h('figure',{class:'chart-box'});
    figure.append(h('div',{class:'subhead'},h('h3',{},chartTitle()),h('div',{class:'chart-key'},
      h('span',{class:'legend-sp'},'측정 '+metricSymbol()),h('span',{class:'legend-missing'},metricSymbol()+' 결측'),
      h('span',{class:'legend-rise'},'하락→상승'),h('span',{class:'legend-fall'},'상승→하락'))));
    panel.append(figure);
    const changeArea=h('section',{class:'section','aria-label':simple()?'인접 구간과 재출연':'선정 전환점과 재출연'}), patternArea=h('section',{class:'section','aria-label':'선택 구간의 공동출연 패턴'});
    let views;
    const setPoint=(d,movePlot=false)=>{
      views?.show(d);
      patterns.interval(patternArea,a,d);
      const found=pts.find(x=>x.date===d);if(!found){if(movePlot)chart?.select(d);return;}
      desiredDate=d;selectedPoint=found;renderPoint(a,found,changeArea,date=>{setPoint(date,true);});
      if(movePlot)chart?.select(d);
    };
    let chart=null;
    const allTurns=(a.pattern?.rows||[]).filter(r=>['trough','peak'].includes(r.shape)).map(r=>({date:r.fromDate,change:r.D,shape:r.shape}));
    if(dated.length){chart=mountChart(figure,dated,simple()?allTurns:pts,desiredDate||selectedPoint?.date,d=>{setPoint(d);}); disposeChart=chart.dispose;}
    else figure.append(p('개봉일이 확인된 작품이 없습니다. 아래 출연 기록에서 작품명을 확인할 수 있습니다.','empty'));
    const filmDetails=detail('작품별 점수와 출연 기록 ('+count(a.filmCount)+'편)');
    filmDetails.className='observations';
    filmDetails.addEventListener('toggle',()=>{
      if(!filmDetails.open||filmDetails.childElementCount>1)return;
      const rows=[];
      for(const day of [...days,{date:null,films:a.undated||[]}]){
        for(const f of day.films||[])rows.push([
          chart&&finite(typedDate(day.date))?btn(day.date,()=>{chart.select(day.date);setPoint(day.date);},{class:'text-btn'}):(day.date||'개봉일 미상'),
          filmName(f),h('span',{title:exact(f.sp)},fmtSP(f.sp)), day.date?h('span',{title:exact(day.sp)},fmtSP(day.sp)):'—'
        ]);
      }
      filmDetails.append(rows.length?table(['개봉일','작품','작품 '+metricSymbol(),'날짜 평균 '+metricSymbol()],rows,'배우의 작품별 점수'):p('등록된 작품이 없습니다.'));
    });
    const selectDate = date => {chart?.select(date);setPoint(date);};
    const windows = simple() ? pairDetails(pts,selectDate) : windowDetails(a.windows || [],selectDate);
    panel.append(patterns.turns(a,selectDate));
    if(simple()){
      views=reunionViews(a,selectDate);
      panel.append(careerView(a),views.wrap);
      if(!selectedPoint)views.show(null);
    }
    panel.append(patternArea,maximumChangeSection(a.maxChange,date=>{chart?.select(date);setPoint(date);}),filmDetails,windows,changeArea);
    if(desiredDate)patterns.interval(patternArea,a,desiredDate);
    if(selectedPoint)setPoint(desiredDate||selectedPoint.date);else{
      changeArea.replaceChildren(h('h3',{},simple()?'인접 구간과 재출연':'선정 전환점과 재출연'),p(simple()?'비교할 수 있는 서로 다른 개봉일이 두 번 이상 필요합니다.':valid.length<3?'점수가 있는 서로 다른 개봉일이 세 번 미만이어서 두 기울기를 비교할 수 없습니다.':'이 배우에게 전체 기준을 충족하는 기울기 변화가 없습니다.'));
      patterns.interval(patternArea,a,desiredDate||a.pattern?.rows[0]?.fromDate);
    }
  }
  function mountChart(figure,all,points,initial,onPick) {
    const ns='http://www.w3.org/2000/svg';
    function s(tag,attrs,text){const n=document.createElementNS(ns,tag);Object.entries(attrs||{}).forEach(([k,v])=>n.setAttribute(k,v));if(text!=null)n.textContent=text;return n;}
    const observed=[], flagged=new Map(points.map(p=>[p.date,p]));
    all.forEach((d,i)=>{if(finite(d.sp))observed.push(i);});
    const hasLane=observed[0]!==0||observed[observed.length-1]!==all.length-1;
    const hasGaps=observed.some((index,i)=>i>0&&index>observed[i-1]+1);
    let selected=all.findIndex(d=>d.date===initial);
    if(selected<0)selected=observed[0]??0;
    let shown=selected,positions=[],w=0,raf=0,observer,marker;
    const plot=h('div',{class:'plot'}),svg=s('svg',{tabindex:'0',role:'group','aria-label':chartTitle()+' 그래프. 좌우 방향키로 개봉일을 살펴보고 Enter로 상세 기록을 선택합니다.'});
    const output=h('div',{class:'chart-focus',role:'status','aria-live':'polite','aria-atomic':'true'});
    const caption=[];
    if(observed.length)caption.push(metricSymbol()+'는 같은 날 개봉한 작품 중 값을 산출할 수 있는 작품의 평균입니다.');
    else caption.push('이 배우의 모든 개봉일에서 '+metricSymbol()+'를 산출할 수 없습니다.');
    if(hasGaps)caption.push('갈색 점선은 결측 구간 양쪽의 측정값을 잇습니다. 점선 위 빈 원은 개봉일만 표시하며 그 높이는 측정값이 아닙니다.');
    if(hasLane)caption.push(observed.length?'첫 측정일 전이나 마지막 측정일 후의 개봉일은 ‘결측’ 줄에 표시합니다.':'개봉일은 ‘결측’ 줄에 표시합니다.');
    caption.push('날짜를 누르거나 그래프에서 좌우 방향키를 눌러 작품과 점수를 확인하세요.');
    plot.append(svg);figure.append(plot,output,h('figcaption',{},caption.join(' ')));
    function display(i) {
      shown=i;
      const d=all[i],pos=positions[i];
      if(!pos)return;
      marker.setAttribute('cx',pos.x);marker.setAttribute('cy',pos.y);
      const score=finite(d.sp)?h('strong',{title:exact(d.sp)},metricSymbol()+' '+fmtSP(d.sp)):h('strong',{},metricSymbol()+' 산출 불가');
      const films=d.films||[];
      const coverage=d.partial?' ('+count(films.length)+'편 중 '+count(d.scoredCount)+'편 산출)':'';
      output.replaceChildren(h('strong',{},d.date),' · ',score,coverage,' · '+films.map(f=>f.title||'제목 미상').join(' / '));
      if(flagged.has(d.date)){const f=flagged.get(d.date);output.append(' · ',h('span',{class:'tag '+classOf(f.change)},f.shape ? (f.shape==='trough'?'하락 → 상승':'상승 → 하락') : direction(f.change)));}
    }
    function select(date){const idx=all.findIndex(x=>x.date===date);if(idx>=0){selected=idx;display(idx);}}
    function draw() {
      const width=Math.max(235,Math.floor(plot.getBoundingClientRect().width||640));
      if(width===w&&positions.length)return;
      w=width;
      const ht=observed.length?(width<470?236:276):86,left=width<470?43:57,right=17,top=26,axisY=ht-39;
      const laneY=axisY-10,gridBottom=hasLane?axisY-32:axisY,pw=w-left-right;
      svg.setAttribute('viewBox','0 0 '+w+' '+ht);svg.replaceChildren();
      const times=all.map(d=>typedDate(d.date)),minT=times[0],maxT=times[times.length-1];
      const x=t=>maxT===minT?left+pw/2:left+(t-minT)/(maxT-minT)*pw;
      let maxV=0;for(const i of observed)maxV=Math.max(maxV,all[i].sp);
      const target=(maxV||1)/4,order=Math.pow(10,Math.floor(Math.log10(target)));
      const step=[1,2,2.5,5,10].map(k=>k*order).find(k=>k>=target)||order*10,maxY=Math.ceil((maxV||1)/step)*step;
      const y=v=>gridBottom-v/maxY*(gridBottom-top);
      if(observed.length){
        svg.append(s('text',{x:left,y:14},metricSymbol()));
        for(let i=0;i<=Math.round(maxY/step);i++){
          const val=step*i,yp=y(val);svg.append(s('line',{x1:left,y1:yp,x2:w-right,y2:yp,stroke:'#e3e7ed'}),
            s('text',{x:left-6,y:yp+4,'text-anchor':'end'},axisNumber(val)));
        }
      }
      if(hasLane){
        svg.append(s('rect',{class:'missing-lane',x:left-6,y:laneY-9,width:pw+12,height:18,rx:4}),
          s('text',{x:left-9,y:laneY+4,'text-anchor':'end'},'결측'));
      }
      const countX=Math.min(w<420?2:4,1+Math.round((maxT-minT)/86400000));
      for(let i=0;i<countX;i++){
        const t=countX===1?minT:minT+(maxT-minT)*i/(countX-1),dx=x(t);
        const iso=new Date(t).toISOString().slice(0,10),lab=maxT-minT<200*86400000?iso.slice(5):iso.slice(0,7);
        svg.append(s('line',{x1:dx,y1:axisY,x2:dx,y2:axisY+4,stroke:'#a5adba'}),
          s('text',{x:dx,y:axisY+18,'text-anchor':countX===1?'middle':i===0?'start':i===countX-1?'end':'middle'},lab));
      }
      svg.append(s('text',{x:left+pw/2,y:ht-2,'text-anchor':'middle'},'개봉일'));
      positions=all.map((d,i)=>({x:x(times[i]),y:finite(d.sp)?y(d.sp):laneY}));
      for(let j=1;j<observed.length;j++){
        const start=observed[j-1],end=observed[j],a=positions[start],b=positions[end];
        svg.append(s('line',{class:end===start+1?'measure-link':'gap-link',x1:a.x,y1:a.y,x2:b.x,y2:b.y}));
        // Only screen positions are interpolated. End gaps stay on the separate missing-data row.
        for(let i=start+1;i<end;i++)positions[i].y=a.y+(b.y-a.y)*(times[i]-times[start])/(times[end]-times[start]);
      }
      all.forEach((d,i)=>{
        const {x:px,y:py}=positions[i],p=flagged.get(d.date);
        if(!finite(d.sp))svg.append(s('circle',{class:'missing-mark',cx:px,cy:py,r:4.2}));
        else if(!p)svg.append(s('circle',{class:'measure-mark',cx:px,cy:py,r:3.3}));
        else {
          const sign=p.change>0?1:-1;
          svg.append(s('path',{d:['M',px,py-6*sign,'L',px+5.5,py+4.5*sign,px-5.5,py+4.5*sign,'Z'].join(' '),fill:sign>0?'#006b67':'#a5481d',stroke:'white','stroke-width':1}));
        }
      });
      marker=s('circle',{r:8,fill:'none',stroke:'#263445','stroke-width':1.4,'pointer-events':'none'});svg.append(marker);display(shown);
    }
    function nearest(e){
      const rect=svg.getBoundingClientRect(),v=(e.clientX-rect.left)*w/(rect.width||1);
      let idx=0;for(let i=1;i<positions.length;i++)if(Math.abs(positions[i].x-v)<Math.abs(positions[idx].x-v))idx=i;
      return idx;
    }
    svg.addEventListener('pointermove',e=>{if(e.pointerType!=='touch'){const i=nearest(e);if(i!==shown)display(i);}});
    svg.addEventListener('pointerleave',()=>{if(shown!==selected)display(selected);});
    svg.addEventListener('click',e=>{selected=nearest(e);display(selected);onPick(all[selected].date);});
    svg.addEventListener('keydown',e=>{
      if(!['ArrowLeft','ArrowRight','Home','End','Enter',' '].includes(e.key))return;
      e.preventDefault();
      if(e.key==='ArrowLeft')selected=Math.max(0,selected-1);
      if(e.key==='ArrowRight')selected=Math.min(all.length-1,selected+1);
      if(e.key==='Home')selected=0;
      if(e.key==='End')selected=all.length-1;
      display(selected);if(e.key==='Enter'||e.key===' ')onPick(all[selected].date);
    });
    draw();const resize=()=>{cancelAnimationFrame(raf);raf=requestAnimationFrame(draw);};
    if('ResizeObserver' in window){observer=new ResizeObserver(resize);observer.observe(plot);}else window.addEventListener('resize',resize);
    return {select,dispose:()=>{observer?.disconnect();window.removeEventListener('resize',resize);cancelAnimationFrame(raf);}};
  }
  const resultText={match:'재출연 확인',no_match:'관측 기록에서 재출연 미확인',no_pool:'기준일 이전에 확인된 동료 없음',no_target:'후속 개봉작 미관측',incomplete_cast:'출연진 식별 자료 부족'};
  function comparison(c,a){
    if(!c)return [p('판정 자료 없음')];
    const names=(c.matches||[]).map(m=>m.name||m.id).join(', ');
    const res=h('span',{class:'outcome '+(c.status==='hit'?'hit':'')},c.status==='hit'?'재출연 확인':c.status==='miss'?'관측 기록에서 미확인':'판정 불가');
    const films=(c.films||[]).map(f=>{
      const partners=(f.cast||[]).filter(x=>!x.id||String(x.id)!==String(a.id));
      const seen=new Set((c.matches||[]).map(m=>String(m.id)));
      const parts=partners.flatMap((person,i)=>[i?', ':'',seen.has(String(person.id))?h('strong',{},person.name||person.id):(person.name||person.id||'이름 미기재')]);
      const cast=detail('공동출연진 '+count(partners.length)+'명',h('div',{class:'meta'},parts.length?parts:'다른 출연진 기록 없음'));
      return h('div',{class:'film-entry'},filmName(f),h('span',{class:'meta',title:exact(f.sp)},'작품 '+metricSymbol()+' '+fmtSP(f.sp)),cast);
    });
    return [h('div',{},c.date||'개봉일 미관측'),h('div',{},films.length?films:'—'),h('div',{},res,
      names?h('div',{class:'meta'},names):c.reason&&c.reason!=='no_match'?h('div',{class:'meta'},resultText[c.reason]||'판정 자료 부족'):null)];
  }
  function renderPoint(a,point,area,switchTo){
    const sel=h('select',{class:'point-tabs','aria-label':simple()?'살펴볼 인접 구간':'살펴볼 선정 전환점',onchange:e=>switchTo(e.target.value)},a.points.map(p=>h('option',{value:p.date},p.date+(simple()?' ~ '+p.nextDate:'')+' · '+direction(p.change))));
    sel.value=point.date;
    const follow=(point.later?.length?point.later:[point.next]).filter(Boolean), futureTable=h('div',{});
    const datePicker=h('select',{'aria-label':'비교할 후속 개봉일'});
    for(const [i,day] of follow.entries())datePicker.append(h('option',{value:String(i)},(i+1)+'번째 · '+(day.date||'미관측')));
    function paintFollow(index){
      const observed=follow[index]||point.next,which=index===0?'바로 다음 개봉일':(index+1)+'번째 후속 개봉일';
      futureTable.replaceChildren(table(['관측 시점','개봉일','작품과 공동출연진','과거 출연 동료'],[
        [simple()?'앞 개봉일 (기준일)':'선정 전환점',...comparison(point.pivot,a)],
        ...(simple() && observed.date!==point.nextDate ? [['뒤 측정 개봉일',...comparison(follow.find(d=>d.date===point.nextDate),a)]] : []),
        [which+(simple() && observed.date===point.nextDate?' · 뒤 측정 개봉일':''),...comparison(observed,a)]
      ],'기준일과 선택한 후속 개봉일의 재출연'));
    }
    datePicker.addEventListener('change',()=>paintFollow(Number(datePicker.value)));paintFollow(0);
    area.replaceChildren(h('div',{},h('div',{class:'subhead'},h('h3',{},simple()?'인접 구간과 재출연':'선정 전환점과 재출연'),sel),
      simple()?p(point.date+' ('+fmtSP(point.sp)+') → '+point.nextDate+' ('+fmtSP(point.nextSp)+') · '+direction(point.change)+' · Δ '+signed(point.change)+' · '+count(point.days)+'일 · 사이 결측 개봉일 '+count(point.skippedDates)+'개','point-summary'):[
      h('p',{class:'point-summary'},h('strong',{class:classOf(point.change)},direction(point.change)+' · D = '+signed(point.change)),' '+rateUnit()+' · 앞 기울기 '+signed(point.beforeSlope)+' → 뒤 기울기 '+signed(point.afterSlope)),
      p('앞 '+count(point.beforeDays)+'일간 Δ'+metricSymbol()+' '+signed(point.beforeSPChange)+' · 뒤 '+count(point.afterDays)+'일간 Δ'+metricSymbol()+' '+signed(point.afterSPChange)+'.','point-info'),
      p('세 측정일: '+point.prevDate+' ('+metricSymbol()+' '+fmtSP(point.prevSp)+') → '+point.date+' ('+metricSymbol()+' '+fmtSP(point.sp)+', 전환일) → '+point.detectedDate+' ('+metricSymbol()+' '+fmtSP(point.nextSp)+', 변화 확인일).','point-info'),
      (point.skippedBefore||point.skippedAfter)?p('세 측정일 사이에 '+metricSymbol()+'를 산출할 수 없는 개봉일이 '+count((point.skippedBefore||0)+(point.skippedAfter||0))+'회 있어 기울기 계산에서는 건너뛰었습니다.'):null],
      follow.length>1?h('label',{class:'follow-choice'},'후속 개봉일 ',datePicker):null,futureTable,
      p('모든 후속 개봉일은 기준일 이전 공동출연이 확인된 동료 전체와 비교합니다. 시너지 지수 계산 불가 동료도 포함하며, 기준일 당일 처음 만난 동료는 이 명단에 넣지 않습니다. '+(simple()?'전체 표는 앞·뒤 측정 개봉일과 결측을 포함한 바로 다음 개봉일을 구분합니다.':'후속 전체 집계에는 점수 산출 여부와 관계없이 바로 다음 개봉일만 사용합니다.'))));
    const companions=point.companions;
    const computable=companions.filter(m=>finite(m.value)).length;
    const pool=detail('기준일 이전 공동출연 동료 전체 ('+count(companions.length)+'명 · 지수 계산 가능 '+count(computable)+'명)');
    pool.addEventListener('toggle',()=>{
      if(!pool.open||pool.childElementCount>1)return;
      const reasons={no_joint_score:'함께 출연한 측정 가능 작품 없음',no_without_score:'따로 출연한 측정 가능 작품 없음',nonpositive_without:'따로 출연한 평균이 양수가 아님',invalid_index:'수식 결과가 유효하지 않음'};
      pool.append(p('중심 배우 A와 함께 출연했을 때 동료 B의 평균 '+metricSymbol()+'가 A 없이 출연했을 때보다 얼마나 달랐는지 비교합니다. 함께 / 따로는 기준일 이전 B의 작품 수입니다.'),
        p('지수의 양수·0·음수나 계산 가능 여부로 명단을 선별하지 않습니다. 계산 불가는 0이 아니며 재출연 비교에는 포함됩니다. 점수순 정렬은 표시 순서이고 인과적 효과를 뜻하지 않습니다.'),
        companions.length?table(['동료 B','배우 ID','시너지 지수 A→B (%)','측정 작품 함께 / 따로 (편)','계산 상태'],companions.map(m=>[m.name||'이름 미기재',m.id,finite(m.value)?signed(m.value):'계산 불가',count(m.withCount)+' / '+count(m.withoutCount),finite(m.value)?'계산 가능':reasons[m.reason]||'계산 불가']),'과거 출연 동료'):p('기준일 이전에 개봉일과 배우 ID로 확인된 공동출연 동료가 없습니다.'));
    });
    area.append(pool);
  }
  function rate(c){return c.evaluable?h('strong',{},number(100*c.hits/c.evaluable,1)+'%'):'산출 불가';}
  function rateTable(comps,name){
    const rows=[],conditional=[];
    for(const [unit,unitLabel] of [['actors','배우'],['points',simple()?'인접 구간':'선정 전환점']]){
      const targets = simple() ? [['pivot','앞 측정 개봉일 (기준일)'],['end','뒤 측정 개봉일'],['next','바로 다음 개봉일 (결측 포함)']] :
        [['pivot','선정 전환점 개봉일'],['next','바로 다음 개봉일']];
      for(const [target,targetLabel] of targets){
        const c=comps[target][unit];
        rows.push([unitLabel,targetLabel,h('strong',{},share(c.hits,c.total)),count(c.hits),count(c.misses),count(c.unknown),count(c.total)]);
        conditional.push([unitLabel,targetLabel,rate(c),count(c.hits)+' / '+count(c.evaluable),unit==='actors'?count(c.partial):'—']);
      }
    }
    return h('div',{},table(['집계 단위','작품 시점','전체 대비 확인 비중','확인','관측 구간 미확인','판정 불가','전체'],rows,name),
      detail('판정 가능한 자료만의 보조 비율 · 일부 구간 판정 불가 배우',
        table(['집계 단위','작품 시점','확인 / 판정 가능 비율','확인 / 판정 가능','일부 구간 판정 불가 배우'],conditional,name+' 보조 비율'),
        p('일부 구간 판정 불가 배우는 확인 또는 관측 구간 미확인에 포함된 배우 중 판정 불가 구간도 있는 사람입니다. 별도 집단이 아니므로 전체에 더하지 않습니다.')));
  }
  function renderSimpleSummary(methods) {
    const s=summary, e=s.comparisons, m=methods.text;
    const directions=[['rise','상승'],['fall','하락'],['flat','동일']];
    const body=$('cohort-body');
    body.replaceChildren(p('국내 영화 출연 배우 '+count(s.actors)+'명 중 측정 가능 '+count(s.scoredActors)+'명, 서로 다른 측정일 2개 이상 '+count(s.eligibleActors)+'명, 인접 구간 '+count(s.points)+'개입니다.','point-summary'),
      table(['변화 방향','구간 수','전체 구간 중 비율','배우 수'],directions.map(([key,label])=>{
        const group=s.byDirection[key];
        return [label,count(group.points),share(group.points,s.points),count(group.actors)];
      }),'인접 구간 변화 방향'),
      rateTable(e,'배우별·인접 구간별 재출연율'),
      p(m.rate),
      p('배우 행의 전체 분모는 분석 가능한 '+count(s.eligibleActors)+'명, 구간 행은 '+count(s.points)+'개입니다. 확인·관측 구간 미확인·판정 불가의 합이 전체입니다. 상승·하락이 모두 있는 배우는 방향별 표에 중복되므로 배우 수를 더하지 않습니다.'));
    const byDirection=detail('변화 방향별 재출연율');
    for (const [key,label] of directions) byDirection.append(h('h4',{},label),rateTable(s.byDirection[key].comparisons,label+' 구간 재출연율'));
    body.append(byDirection);
    $('formula-preview').textContent='· Δ = 뒤 W_market − 앞 W_market';
    $('method-body').replaceChildren(p(m.base),p(m.dateMean),p(m.scope),p(m.snapshot),
      p('서로 다른 측정일이 n개인 배우는 n−1개 구간을 제공합니다. Δ의 부호로 상승·하락·동일을 나눕니다. 주 분석은 뒤 측정일 이전까지의 동료를 확인합니다. 아래 시너지·구간 보조 분석은 앞 측정일 직전까지의 작품만으로 비교 동료를 정합니다. Δ는 증가율(%)이 아닌 점유율의 차이이며, 100을 곱하면 퍼센트포인트 차이입니다.'),
      p(m.synergy),p(m.pool),p(m.rate),p('바로 다음 개봉일은 점수가 없는 작품도 포함합니다. 구간의 뒤 측정일은 점수가 있어야 합니다.'));
  }
  function renderSummary(methods){
    const c=summary.coverage||{},e=summary.comparisons;
    $('cohort').hidden=false;
    if (simple()) {renderSimpleSummary(methods);return;}
    const scope=p('국내 영화 출연 배우 '+count(summary.actors)+'명 중 '+metricSymbol()+' 산출 '+count(summary.scoredActors)+'명, '+metricSymbol()+' 값이 있는 서로 다른 개봉일이 3개 이상인 배우 '+count(summary.eligibleActors)+'명, 선정된 배우 '+count(summary.markedActors)+'명입니다. 이들에게서 선정 전환점 '+count(summary.points)+'곳을 찾았습니다.','point-summary');
    const body=$('cohort-body');
    body.replaceChildren(scope,rateTable(e,'선정 배우와 전환점의 시점별 재출연 확인 비중'),
      p(methods.text.rate),p('이 보조 분석의 분모는 선정된 배우 '+count(summary.markedActors)+'명과 전환점 '+count(summary.points)+'개입니다. 전체 분석 가능 배우의 모든 인접 구간은 W_market simple에서 확인하세요.'));
    if(summary.byDirection){
      const d=detail('전환 방향별 재출연율');
      for(const [key,label] of [['rise','하락 → 상승'],['fall','상승 → 하락']]){
        const g=summary.byDirection[key]; if(g)d.append(h('h4',{},label+' · 배우 '+count(g.actors)+'명, 선정 전환점 '+count(g.points)+'곳'),rateTable(g.comparisons,label+' 재출연율'));
      }
      d.append(p('두 방향의 선정 전환점이 있는 배우는 각 방향 표에 모두 포함되므로 배우 수를 더하지 않습니다.'));body.append(d);
    }
    const m=methods.text||{};
    $('formula-preview').textContent=m.starPower ? '· '+m.starPower.split('. ')[0] : '';
    const method=$('method-body');
    const part=(title,keys)=>h('div',{},h('h4',{},title),keys.filter(k=>m[k]).map(k=>p(m[k],'point-info')));
    method.replaceChildren(
      part('대상과 자료 범위',['scope','snapshot']),
      p('페이지를 열 때 기존 영화·출연 자료를 불러오며, 이 페이지 안의 기준 비교에는 같은 자료를 사용합니다. 국내 영화 개봉일 범위: '+(summary.firstDate||'미상')+' – '+(summary.lastDate||'미상')+'. 배우 ID가 있는 마지막 '+metricSymbol()+' 산출일: '+(c.lastStableScoreDate||'미상')+'. '+metricSymbol()+' 값이 없는 배우 '+count(c.unscoredActors)+'명도 검색에 남깁니다. ID 미기재 출연 기록 '+count(c.unlinkedCredits)+'건은 이름으로 검색하면 작품별로 표시합니다.'),
      part('작품별 '+metricSymbol()+'와 날짜별 값',appliedConfig.metric === 'market' ? ['base','starPower','dateMean'] : ['base','role','prior','history','starPower','dateMean']),
      part('큰 기울기 변화의 판정',['slope','change','threshold']),
      p('D는 Difference(차이)를 나타내는 기호로 여기서 정의한 G₁ − G₀입니다. G는 구간 기울기이며, Δ는 두 날짜 값의 차이입니다. D와 G의 단위는 '+rateUnit()+', 최대 변화 구간의 일평균 변화는 '+metricSymbol()+'/일입니다.'),
      part('배우별 최대 변화 구간',['maxChange']),
      p('자동 경계의 목적함수는 w₀w₁(μ₁−μ₀)²입니다. w는 두 집단의 지점 비율, μ는 평균입니다. 전체 분산이 고정되어 있어 이 식의 최대화는 두 집단 안에서의 제곱편차 합 최소화와 같습니다. 배우별 유효 개봉일이 n개이면 D는 max(n−2, 0)개이며, 각 D에 같은 가중치를 줍니다.'),
      h('p',{class:'help'},'자동 경계는 두 집단 사이의 분산을 최대화하는 기준입니다. 원래 영상 명암 분할을 위해 제안된 방법을 전환 크기에 적용했습니다. 방법 출처: ',h('a',{href:'https://doi.org/10.1109/TSMC.1979.4310076',target:'_blank',rel:'noopener noreferrer'},'Otsu (1979), 원문')),

      part('과거 동료 시너지와 재출연',['synergy','pool','next','rate']),
      p('전환 방향만으로 원인을 판정할 수 없습니다. 개봉일은 촬영·캐스팅 결정일이 아니며, 이번 분석은 과거 공동출연과 관측 성과의 관계를 기술합니다.'),
      h('p',{class:'help'},h('a',{href:'data/search_index.json'},'현재 영화·출연 자료')));
  }
  function fail(message,retryAll){
    status('');const box=$('load-status');box.hidden=false;
    box.append(document.createTextNode(message+' '),btn('다시 시도',()=>retryAll?location.reload():choose(selectedId),{class:'btn small'}));
  }
  function criterionLabel(config) {
    const unit=' ('+rateUnit(config)+')';
    if (config.thresholdMode === 'otsu') return metricSymbol(config)+' · 방향별 자동 경계'+unit;
    if (config.thresholdMode === 'percentile') return metricSymbol(config)+' · 방향별 ' + number(config.percentile * 100, 6) + '백분위'+unit;
    return metricSymbol(config)+' · 직접 입력 ±' + cutoffNumber(config.absoluteThreshold)+unit;
  }
  const share = (n, total) => total ? number(100 * n / total, 2) + '%' : '—';
  function boundary(result, key, config=appliedConfig) {
    const value = result.thresholds[key];
    if (!finite(value)) return '경계 산출 불가';
    return h('span', {title:exact(value)}, (key === 'rise' ? 'D ≥ ' : 'D ≤ ') + signed(value,config));
  }
  function comparisonRow(label, config, result) {
    const reunion = result.comparisons.next.points;
    return [label, criterionLabel(config), boundary(result,'rise',config), boundary(result,'fall',config),
      count(result.markedActors), count(result.points),
      count(reunion.hits) + ' / ' + count(reunion.evaluable), rate(reunion)];
  }
  function stabilityDetails(stability) {
    const rows = ['rise','fall'].map(key => {
      const {foldCutoffs, heldOutSelected, heldOutEvaluable} = stability[key];
      return [key === 'rise' ? '하락 → 상승' : '상승 → 하락',
        foldCutoffs.map(x => finite(x) ? signed(x) : '—').join(' / '),
        count(heldOutSelected)+' / '+count(heldOutEvaluable), share(heldOutSelected,heldOutEvaluable)];
    });
    return detail('배우를 5개 그룹으로 나누었을 때의 경계',
      p('D를 계산할 수 있는 배우를 ID순으로 정렬하여 다섯 그룹에 순환 배정합니다. 매회 네 그룹에서 경계를 구한 뒤 남은 그룹에 적용합니다. 같은 배우의 모든 D는 한 그룹에 속합니다.'),
      table(['방향','그룹 1~5를 각각 제외한 경계 ('+rateUnit()+')','제외 그룹에서 선정 / 판정 가능','선정률'],rows,'배우 단위 경계 민감도'),
      p('다섯 경계의 차이는 어떤 배우가 포함됐을 때 선정 기준이 달라지는지 보여줍니다. 선정률은 제외해 둔 각 그룹에서 얻은 건수를 합산한 값입니다.'));
  }
  function showCriterionResult() {
    if (simple()) return;
    const n = summary.turnCounts;
    const signs = summary.signedCounts;
    $('threshold-status').textContent = criterionLabel(appliedConfig) + ' · 후보 ' + count(summary.markedActors)
      + '명 / '+count(summary.points)+'개 · 전체 D '+count(summary.triples)+'개 중 '+share(summary.points,summary.triples);
    const dirBox = $('threshold-directions');
    dirBox.hidden = false;
    const rows = ['rise','fall'].map(key => {
      const g = summary.byDirection[key];
      return [key === 'rise' ? '하락 → 상승 (− → +)' : '상승 → 하락 (+ → −)',
        count(n[key]), boundary(summary,key), count(g.points), share(g.points,n[key]), count(g.actors)];
    });
    dirBox.replaceChildren(
      table(['전환 방향','전환 지점','부호 있는 경계 ('+rateUnit()+')','선정 지점','방향 내 선정률','선정 배우'], rows, '양·음 전환별 급변 후보'),
      p('전체 D는 양수 '+count(signs.positive)+'개, 음수 '+count(signs.negative)+'개, 0이 '+count(signs.zero)+'개입니다. 방향을 유지하거나 수평 구간을 포함한 '+count(n.other)+'개도 전체 D에 포함합니다.'));
    const gapRows = Object.entries(summary.gapDiagnostics).map(([key,g]) => [
      key === 'selected' ? '선정 지점' : '모든 방향 전환', count(g.count),
      count(g.oneDay), share(g.oneDay,g.count), number(g.medianDays)
    ]);
    dirBox.append(detail('개봉 간격과 D의 크기',p('각 지점에서 앞뒤 두 개봉 간격 중 짧은 쪽을 비교합니다. 같은 점수 차이도 개봉 간격이 짧을수록 기울기가 커집니다.'),
      table(['대상','지점','1일 간격','1일 간격 비율','짧은 쪽의 중앙값 (일)'],gapRows,'개봉 간격 비교')));
    if (summary.stability) dirBox.append(stabilityDetails(summary.stability));
    const box = $('threshold-comparison');
    box.hidden = !previousResult;
    if (!previousResult) return;
    box.replaceChildren(table(
      ['적용 시점','판정 기준','하락 → 상승 경계','상승 → 하락 경계','후보 배우','급변 후보','첫 후속 재출연 / 판정 가능','재출연율'],
      [comparisonRow('직전 적용',previousResult.config,previousResult.summary),
       comparisonRow('현재 적용',appliedConfig,summary)], '변곡점 기준 적용 전후 비교'),
      p('경계 단위는 각 행의 판정 기준에 표시합니다. 서로 다른 지표의 경계 숫자를 같은 척도로 비교하지 마세요. 첫 후속 재출연율은 선정 지점 단위입니다.'));
  }
  function updateCriterionInput() {
    const mode = $('threshold-mode').value;
    const input = $('threshold-value');
    const automatic = mode === 'otsu';
    $('threshold-input-group').hidden = automatic;
    input.disabled = automatic || calculating;
    input.setCustomValidity('');
    if (mode === 'percentile') {
      input.max = '100';
      input.value = String(appliedConfig.percentile * 100);
      $('threshold-value-label').textContent = '방향별 백분위 (0 초과~100)';
      $('threshold-help').textContent = '하락 → 상승은 양의 D, 상승 → 하락은 −D를 크기순으로 정렬하여 각 방향의 경계를 구합니다.';
    } else if (mode === 'absolute') {
      input.removeAttribute('max');
      input.value = appliedConfig.absoluteThreshold ?? '';
      input.placeholder = appliedConfig.metric === 'market' ? '예: 0.1' : '예: 5000';
      $('threshold-value-label').textContent = '공통 경계 크기 c ('+rateUnit()+')';
      $('threshold-help').textContent = '0 이상의 c를 입력하세요. 하락 → 상승은 D ≥ +c, 상승 → 하락은 D ≤ −c를 적용합니다.';
    } else {
      $('threshold-help').textContent = '각 전환 방향에서 작은 변화와 큰 변화로 나눴을 때 두 집단 사이의 분산이 가장 커지는 경계를 찾습니다.';
    }
  }
  function setCalculating(busy) {
    calculating = busy;
    for (const id of ['threshold-mode', 'threshold-value', 'threshold-apply', 'threshold-reset',
                     'actor-query', 'actor-mode', 'results-toggle', 'metric-sp', 'metric-market', 'metric-simple']) {
      $(id).disabled = busy;
    }
    $('threshold-form').setAttribute('aria-busy', String(busy));
    $('actor-panel').hidden = busy || !current;
    $('cohort').hidden = busy || !summary;
    $('patterns').hidden = busy || !summary;
    $('ox-link').hidden = busy || !summary || !simple();
    $('actor-ox').hidden = busy || !summary || !simple();
    $('market-overview').hidden = busy || !summary || !simple();
    $('overview-link').hidden = busy || !summary || !simple();
    if(busy)overviewRequest++;
    if(busy)patternRequest++;
    $('actor-results').hidden = busy || !openResults;
    $('threshold-value').disabled = busy || $('threshold-mode').value === 'otsu';
    if (busy) {
      $('threshold-comparison').hidden = true;
      $('threshold-directions').hidden = true;
    }
  }
  function applyCriterion() {
    if (calculating || !appliedConfig) return;
    const input = $('threshold-value');
    const value = input.valueAsNumber;
    const mode = $('threshold-mode').value;
    input.setCustomValidity('');
    if (mode !== 'otsu') {
      if (!Number.isFinite(value) || (mode === 'absolute' ? value < 0 : value <= 0 || value > 100)) {
        input.setCustomValidity(mode === 'absolute' ? '0 이상의 유한한 숫자를 입력해 주세요.' : '0보다 크고 100 이하인 백분위를 입력해 주세요.');
      }
      if (!input.reportValidity()) return;
    }
    resultsWereOpen = openResults;
    calculationRequest = ++sequence; // 이전 배우 조회 응답을 무효화합니다.
    setCalculating(true);
    $('threshold-status').textContent = '입력한 기준으로 전체 배우를 다시 계산하고 있습니다…';
    status('');
    worker.postMessage({type: 'calculate', request: calculationRequest,
      options: {metric:appliedConfig.metric, thresholdMode: mode, percentile: mode === 'percentile' ? value / 100 : appliedConfig.percentile,
                absoluteThreshold: mode === 'absolute' ? value : null}});
  }
  function switchMetric(metric){
    if(calculating || !appliedConfig || appliedConfig.metric === metric)return;
    resultsWereOpen=openResults;
    calculationRequest=++sequence;
    setCalculating(true);status('');
    status('선택한 지표로 전체 결과를 다시 계산하고 있습니다…');
    worker.postMessage({type:'calculate',request:calculationRequest,options:{metric,thresholdMode:'otsu',percentile:appliedConfig.percentile,absoluteThreshold:null}});
  }
  function bindControls() {
    $('metric-sp').addEventListener('click',()=>switchMetric('sp'));
    $('metric-simple').addEventListener('click',()=>switchMetric('simple'));
    $('metric-market').addEventListener('click',()=>switchMetric('market'));
    $('threshold-form').addEventListener('submit', event => {
      event.preventDefault();
      applyCriterion();
    });
    $('threshold-mode').addEventListener('change', updateCriterionInput);
    $('threshold-value').addEventListener('input', () => $('threshold-value').setCustomValidity(''));
    $('threshold-reset').addEventListener('click', () => {
      $('threshold-mode').value = 'otsu';
      updateCriterionInput();
      applyCriterion();
    });
    $('actor-query').addEventListener('input',updateRows);
    $('actor-query').addEventListener('keydown',e=>{if(e.key==='Escape')toggleResults(false);if(e.key==='Enter'&&openResults)$('results-list').querySelector('button')?.click();});
    $('actor-mode').addEventListener('change',updateRows);
    $('results-toggle').addEventListener('click',()=>{if(!openResults){actorRows=findRows();resultPage=0;}toggleResults(!openResults);});
  }
  function start(){
    if(typeof Worker!=='function'){status('이 브라우저는 분석 계산에 필요한 웹 워커를 지원하지 않습니다. 최신 브라우저에서 열어 주세요.');return;}
    try {worker=new Worker(new URL('assets/exp1-worker.js?v=20261226r',document.baseURI));} catch(_){fail('계산을 시작하지 못했습니다. 웹사이트 주소에서 다시 열어 주세요.',true);return;}
    bindControls();
    patterns.configure({
      choose:(id,date)=>{patternScroll=true;choose(id,date);},
      scope:scope=>{if(!calculating)worker.postMessage({type:'patternScope',request:++patternRequest,scope});},
      export:(kind,scope,id)=>{if(!calculating)worker.postMessage({type:'export',request:++exportRequest,kind,scope,id});}
    });
    overview.configure({
      actor:id=>{if(!calculating&&simple())worker.postMessage({type:'overviewActor',request:++overviewRequest,id});},
      choose:(id,date)=>{patternScroll=true;choose(id,date);},
      export:(kind,scope)=>{if(!calculating&&simple())worker.postMessage({type:'export',request:++exportRequest,kind,scope});}
    });
    worker.addEventListener('error',()=>{
      setCalculating(true);
      $('threshold-status').textContent='계산이 중단되었습니다. 다시 시도를 눌러 주세요.';
      fail('분석 계산을 시작하지 못했습니다. 연결 상태를 확인한 뒤 다시 시도해 주세요.',true);
    });
    worker.addEventListener('message',({data})=>{
      if(data.type==='overviewActor'){
        if(!calculating&&simple()&&data.request===overviewRequest)overview.actor(data.actor);return;
      }
      if(data.type==='patternScope'){
        if(!calculating&&data.request===patternRequest)patterns.whole(data.patterns);return;
      }
      if(data.type==='export'){
        const url=URL.createObjectURL(new Blob([data.csv],{type:'text/csv;charset=utf-8'}));
        const link=h('a',{href:url,download:data.filename});document.body.append(link);link.click();link.remove();
        setTimeout(()=>URL.revokeObjectURL(url),60000);return;
      }
      if(data.type==='error'&&['patternScope','export','overviewActor'].includes(data.operation)){
        status('추가 분석 또는 CSV를 만들지 못했습니다. 다시 시도해 주세요.');return;
      }
      if(data.type==='progress'){status(data.message);return;}
      if(data.type==='error'){
        if(data.request!=null&&data.request!==sequence)return;
        if (data.operation === 'calculate' && appliedConfig) {
          calculationRequest = null;
          setCalculating(false);
          showCriterionResult();
          $('threshold-status').textContent += ' · 입력 기준을 적용하지 못했습니다. 값을 확인하고 다시 적용해 주세요.';
          current = null;
          if (selectedId) choose(selectedId, desiredDate, false, isExample);
          return;
        }
        const message = data.operation === 'init' ? '현재 영화 자료를 불러오거나 계산하지 못했습니다. docs/data/search_index.json을 확인해 주세요.' : '배우의 기록을 계산하지 못했습니다.';
        fail(message,data.request==null);return;
      }
      if(data.type==='actor'){
        if(data.request!==sequence)return;
        if(!data.actor){fail('배우의 기록을 찾을 수 없습니다.',false);return;}
        current=data.actor;renderActor(current);return;
      }
      if(data.type!=='ready')return;
      const recalculated = data.request != null;
      if (recalculated && data.request !== calculationRequest) return;
      if (recalculated) previousResult = simple() ? null : {config: appliedConfig, summary};
      const keepId = selectedId;
      roster=data.roster;unlinked=data.unlinkedCredits||[];summary=data.summary;
      appliedConfig=data.methods.config;
      registryAvailable=data.registryAvailable;byId=new Map(roster.map(a=>[String(a.id),a]));
      for(const id of shortlist)if(!byId.has(id))shortlist.delete(id);
      calculationRequest=null;
      current=null;
      setCalculating(false);
      syncListLabel();syncMetricControls();renderSummary(data.methods);patterns.whole(data.patterns);
      renderOX(data.ox);
      overview.render(data.overview,summary);
      $('threshold-mode').value=appliedConfig.thresholdMode;
      updateCriterionInput();
      showCriterionResult();
      actorRows=findRows();resultPage=0;
      if(recalculated)toggleResults(resultsWereOpen);
      if(recalculated && keepId && byId.has(keepId)) {
        choose(keepId,desiredDate,false,isExample);
        return;
      }
      const requested=new URL(document.baseURI).searchParams.get('actor');
      const example=roster.reduce((best,a)=>a.pointCount&&(!best||a.scoredCount>best.scoredCount)?a:best,null)||roster[0];
      if(requested&&byId.has(requested))choose(requested);
      else if(example)choose(example.id,null,true,true);
      else {status('검색할 배우 ID가 없습니다. 이름을 입력하면 ID 없는 출연 기록을 확인할 수 있습니다.');}
    });
    worker.postMessage({type:'init'});
  }
  start();
})();
