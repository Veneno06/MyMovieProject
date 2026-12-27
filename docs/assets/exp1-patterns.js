/* Whole-cohort descriptive analysis. No percentile or synergy-sign selection. */
(function(root,make){
  const api=make();
  if(typeof module==='object'&&module.exports)module.exports=api;
  if(root)root.Exp1Patterns=api;
})(typeof globalThis==='object'?globalThis:this,function(){
  'use strict';
  const finite=x=>typeof x==='number'&&Number.isFinite(x);
  const mean=xs=>xs.length?xs.reduce((a,b)=>a+b,0)/xs.length:null;
  const median=xs=>{
    if(!xs.length)return null;
    const a=xs.slice().sort((x,y)=>x-y),i=Math.floor(a.length/2);
    return a.length%2?a[i]:(a[i-1]+a[i])/2;
  };
  function ranks(xs){
    const order=xs.map((x,i)=>({x,i})).sort((a,b)=>a.x-b.x),out=Array(xs.length);
    for(let i=0;i<order.length;){let j=i+1;while(j<order.length&&order[j].x===order[i].x)j++;
      for(let k=i;k<j;k++)out[order[k].i]=(i+j+1)/2;i=j;
    }return out;
  }
  function spearman(x,y){
    const pairs=x.map((v,i)=>[v,y[i]]).filter(p=>p.every(finite));
    if(pairs.length<2)return {n:pairs.length,rho:null};
    const rx=ranks(pairs.map(p=>p[0])),ry=ranks(pairs.map(p=>p[1])),mx=mean(rx),my=mean(ry);
    let xx=0,yy=0,xy=0;
    for(let i=0;i<rx.length;i++){const a=rx[i]-mx,b=ry[i]-my;xx+=a*a;yy+=b*b;xy+=a*b;}
    return {n:pairs.length,rho:xx>0&&yy>0?Math.max(-1,Math.min(1,xy/Math.sqrt(xx*yy))):null};
  }
  const shapes={trough:'하락 → 상승',peak:'상승 → 하락',up:'상승 지속',down:'하락 지속',flat:'수평 포함',start:'이전 구간 없음'};
  const groups={positive:'재출연 · 평균 지수 양수',zero:'재출연 · 평균 지수 0',negative:'재출연 · 평균 지수 음수',unscored:'재출연 · 지수 계산 불가',none:'관측 기록에서 재출연 미확인',unknown:'재출연 판정 불가'};
  function shape(before,after){
    if(before===null)return 'start';
    if(before<0&&after>0)return 'trough';
    if(before>0&&after<0)return 'peak';
    if(before===0||after===0)return 'flat';
    return after>0?'up':'down';
  }
  const csvCell=x=>{
    if(x==null)return '';
    let text=String(x);
    // Names and titles are data, not spreadsheet formulas. Preserve numeric negatives.
    if(typeof x==='string'&&/^[=+\-@\t\r]/.test(text))text="'"+text;
    return '"'+text.replace(/"/g,'""')+'"';
  };
  const csv=(headers,rows)=>'\ufeff'+[headers,...rows].map(r=>r.map(csvCell).join(',')).join('\r\n');
  function build(actors,c,formula){
    const symbol=c.metric==='sp'?'SP':'W_market';
    const prefixes=new Map(),scoreMaps=new Map();
    for(const a of actors.values()){
      const sum=[0];for(const r of a.scored)sum.push(sum[sum.length-1]+r.sp);
      prefixes.set(a.id,{dates:a.scored.map(r=>r.date),sum});
      scoreMaps.set(a.id,new Map(a.scored.map(r=>[r.id,r.sp])));
    }
    function before(id,date){
      const p=prefixes.get(id);if(!p)return {n:0,sum:0};
      let lo=0,hi=p.dates.length;
      while(lo<hi){const mid=(lo+hi)>>1;if(p.dates[mid]<date)lo=mid+1;else hi=mid;}
      return {n:lo,sum:p.sum[lo]};
    }
    function indexValue(jointSum,jointN,total){
      const withoutN=total.n-jointN;
      if(!jointN||!withoutN)return null;
      const withoutSum=total.sum-jointSum;
      if(!(withoutSum>0))return null;
      const s=formula.synergy(jointSum/jointN,withoutSum/withoutN);
      return finite(s)?s:null;
    }
    const observations=[],actorInfo=new Map(),frequency={all:new Map(),trough:new Map(),peak:new Map()};
    const frequencies=(row,partners)=>{
      for(const scope of ['all',...(row.shape==='trough'||row.shape==='peak'?[row.shape]:[])]){
        for(const p of partners){
          if(!p.pastJoint)continue;
          const map=frequency[scope];let g=map.get(p.pastJoint);
          if(!g){g={count:p.pastJoint,n:0,up:0,actors:new Set(),changes:[]};map.set(p.pastJoint,g);}
          g.n++;g.up+=row.change>0?1:0;g.actors.add(row.id);g.changes.push(row.change);
        }
      }
    };
    // One opportunity per ordered prior partner and interval, including non-returns.
    const bins=()=>Array.from({length:4},()=>({n:0,hits:0,up:0,sum:0}));
    const population=bins();
    function scan(a,details=false){
      const stats=details?bins():population;
      let skipped=0;
      const measured=a.days.filter(d=>finite(d.sp));
      const past=new Map(),out=[],reunited=new Set();let cursor=0,totalA={sum:0,n:0};
      const addDay=day=>{
        for(const r of day.films){
          if(finite(r.sp)){totalA.sum+=r.sp;totalA.n++;}
          for(const b of r.cast){
            if(!b.id||b.id===a.id)continue;
            let h=past.get(b.id);if(!h){h={id:b.id,name:b.name||b.id,pastJoint:0,withA:0,sumA:0,withB:0,sumB:0,firstDate:r.date,lastDate:r.date};past.set(b.id,h);}
            h.pastJoint++;h.lastDate=r.date;
            if(finite(r.sp)){h.withA++;h.sumA+=r.sp;}
            const score=scoreMaps.get(b.id)?.get(r.id);
            if(finite(score)){h.withB++;h.sumB+=score;}
          }
        }
      };
      function partners(day,date){
        const unique=new Map();let incomplete=false;
        const scoredFilms=day.films.filter(f=>finite(f.sp));
        for(const f of scoredFilms){
          if(f.missingIds||!f.cast.some(b=>b.id&&b.id!==a.id))incomplete=true;
          for(const b of f.cast)if(b.id&&b.id!==a.id&&!unique.has(b.id)){
            const h=past.get(b.id),totalB=before(b.id,date);
            unique.set(b.id,{id:b.id,name:b.name||b.id,pastJoint:h?.pastJoint||0,lastDate:h?.lastDate||null,
              toA:h?indexValue(h.sumA,h.withA,totalA):null,fromA:h?indexValue(h.sumB,h.withB,totalB):null,
              withA:h?.withA||0,withoutA:totalA.n-(h?.withA||0),withB:h?.withB||0,withoutB:totalB.n-(h?.withB||0)});
          }
        }
        const list=[...unique.values()],hits=list.filter(p=>p.pastJoint>0);
        const status=!past.size?'unknown':hits.length?'hit':incomplete?'unknown':'miss';
        for(const b of list){
          const h=past.get(b.id);
          b.indexReason=finite(b.toA)?null:!b.withA?'no_joint_score':!b.withoutA?'no_without_score':
            !(totalA.sum-(h?.sumA||0)>0)?'nonpositive_baseline':'invalid_index';
        }
        return {list,hits,status,reason:!past.size?'no_history':status==='unknown'?'incomplete_cast':status,
          incomplete,scoredFilms:scoredFilms.map(f=>({id:f.id,title:f.title})),excludedFilms:day.films.length-scoredFilms.length};
      }
      for(let i=0;i+1<measured.length;i++){
        const from=measured[i],to=measured[i+1],prev=measured[i-1]||null;
        while(cursor<a.days.length&&a.days[cursor].date<from.date)addDay(a.days[cursor++]);
        const target=partners(to,from.date),change=to.sp-from.sp,beforeChange=prev?from.sp-prev.sp:null;
        const values=target.hits.map(p=>p.toA).filter(finite),syn=mean(values);
        const missingKinds=[...new Set(target.hits.map(p=>p.indexReason).filter(Boolean))];
        const indexMissingReason=finite(syn)?null:!target.hits.length?
          (target.reason==='no_history'?'no_history':target.reason==='incomplete_cast'?'incomplete_cast':'no_reunion'):
          missingKinds.length===1?missingKinds[0]:'mixed_history';
        const group=target.status==='unknown'?'unknown':target.status==='miss'?'none':syn===null?'unscored':syn>0?'positive':syn<0?'negative':'zero';
        const row={id:a.id,name:a.name,fromDate:from.date,toDate:to.date,prevDate:prev?.date||null,
          fromValue:from.sp,toValue:to.sp,prevValue:prev?.sp??null,change,days:to.epoch-from.epoch,
          perDay:change/(to.epoch-from.epoch),beforeChange,shape:shape(beforeChange,change),
          D:prev?formula.slope(from,to,c)-formula.slope(prev,from,c):null,
          skippedDates:to.index-from.index-1,status:target.status,group,
          coactors:target.list.length,reunionCount:target.hits.length,indexCount:values.length,meanToA:syn,
          partialIndex:values.length<target.hits.length,incompleteCast:target.incomplete,excludedTargetFilms:target.excludedFilms,
          medianPastJoint:median(target.hits.map(p=>p.pastJoint)),
          statusReason:target.reason,indexMissingReason};
        for(const p of target.hits)reunited.add(p.id);
        if(c.metric==='simple'){
          if(target.incomplete) skipped++;
          else {
            const present=new Set(target.hits.map(b=>b.id));
            for(const b of past.values()){
              const incoming=indexValue(b.sumA,b.withA,totalA);
              const outgoing=indexValue(b.sumB,b.withB,before(b.id,from.date));
              const k=!finite(incoming)||!finite(outgoing)?3:
                incoming>outgoing?0:incoming<outgoing?1:2;
              const g=stats[k];
              g.n++;
              if(present.has(b.id)){
                g.hits++;
                if(change>0)g.up++;
                g.sum+=change;
              }
            }
          }
        }
        if(details){const front=partners(from,from.date);row.front=front;row.target=target;}
        else frequencies(row,target.list);
        out.push(row);
      }
      return {stats,skipped,rows:out,uniqueReunion:reunited.size,dateCount:measured.length};
    }
    for(const a of actors.values()){
      if(a.dateCount<2)continue;
      const x=scan(a),rows=x.rows;observations.push(...rows);
      actorInfo.set(a.id,{id:a.id,name:a.name,gender:a.gender||'미기재',dateCount:x.dateCount,intervals:rows.length,
        troughs:rows.filter(r=>r.shape==='trough').length,peaks:rows.filter(r=>r.shape==='peak').length,
        reunionIntervals:rows.filter(r=>r.status==='hit').length,unknownIntervals:rows.filter(r=>r.status==='unknown').length,
        uniqueReunion:x.uniqueReunion,firstDate:rows[0]?.fromDate||null,
        firstTurn:rows.find(r=>r.shape==='trough'||r.shape==='peak')?.fromDate||null,
        maxDate:rows.reduce((a,r)=>!a||Math.abs(r.change)>Math.abs(a.change)?r:a,null)?.fromDate||null});
    }
    const scopeRows=scope=>observations.filter(r=>scope==='all'||r.shape===scope);
    const summaryCache=new Map();
    function summarize(scope='all'){
      if(!['all','trough','peak'].includes(scope))throw new Error('Invalid pattern scope');
      if(summaryCache.has(scope))return summaryCache.get(scope);
      const selected=scopeRows(scope),groupRows=[];
      for(const [key,label] of Object.entries(groups)){
        const rows=selected.filter(r=>r.group===key);
        groupRows.push({key,label,n:rows.length,actors:new Set(rows.map(r=>r.id)).size,up:rows.filter(r=>r.change>0).length,
          medianChange:median(rows.map(r=>r.change)),medianAbsChange:median(rows.map(r=>Math.abs(r.change))),
          medianReunion:median(rows.map(r=>r.reunionCount)),partialIndices:rows.filter(r=>r.partialIndex).length});
      }
      const valid=selected.filter(r=>finite(r.meanToA)),actorMeans=new Map();
      for(const r of valid){if(!actorMeans.has(r.id))actorMeans.set(r.id,[]);actorMeans.get(r.id).push(r);}
      const av=[...actorMeans.values()].map(rs=>[mean(rs.map(r=>r.meanToA)),mean(rs.map(r=>r.change))]);
      const actorsHere=new Set(selected.map(r=>r.id));
      const actorRows=[...actorInfo.values()].filter(a=>actorsHere.has(a.id)).sort((a,b)=>a.name.localeCompare(b.name,'ko')||a.id.localeCompare(b.id));
      const out={scope,metric:symbol,cutoff:c.cutoffDate,totalActors:actorInfo.size,totalIntervals:observations.length,
        actors:actorsHere.size,intervals:selected.length,threeDateActors:[...actorInfo.values()].filter(a=>a.dateCount>=3).length,
        shapeCounts:Object.entries(shapes).map(([key,label])=>{const rs=selected.filter(r=>r.shape===key);return {key,label,n:rs.length,actors:new Set(rs.map(r=>r.id)).size};}),
        groups:groupRows,correlation:spearman(valid.map(r=>r.meanToA),valid.map(r=>r.change)),
        levelCorrelation:spearman(valid.map(r=>r.meanToA),valid.map(r=>r.toValue)),
        actorCorrelation:spearman(av.map(p=>p[0]),av.map(p=>p[1])),correlationActors:actorMeans.size,
        frequency:[...frequency[scope].values()].sort((a,b)=>a.count-b.count).map(g=>({pastJoint:g.count,n:g.n,actors:g.actors.size,up:g.up,medianChange:median(g.changes)})),
        actorRows,partialDays:selected.filter(r=>r.excludedTargetFilms>0).length,
        incompleteCast:selected.filter(r=>r.incompleteCast).length,
        noIndex:valid.length===selected.length?0:selected.length-valid.length};
      summaryCache.set(scope,out);return out;
    }
    // 재출연 이력은 관객수 결측 여부와 무관하게 개봉일 순서대로 확인합니다.
    // 같은 날 개봉한 작품은 하나의 관측일로 묶습니다.
    function career(a, detail=false) {
      const history=new Map(), repeated=new Set(), outcomes=[[],[]];
      let creditDays=0, firstReturn=null, previous=null, unknown=0, returnDays=0;
      for(const d of a.days) {
        const today=new Map(), scored=new Set();
        let incomplete=false;
        for (const f of d.films) {
          let count=0;
          for(const b of f.cast) {
            if(!b.id||b.id===a.id)continue;
            count++;
            if(!today.has(b.id))today.set(b.id,{name:b.name||b.id,films:[]});
            if(detail)today.get(b.id).films.push(f.title||f.id);
            if(finite(f.sp))scored.add(b.id);
          }
          if(finite(f.sp)&&(f.missingIds||!count))incomplete=true;
        }
        if(today.size)creditDays++;
        let returning=false;
        for(const id of today.keys())if(history.has(id)){
          returning=true;repeated.add(id);
        }
        if(returning){returnDays++;if(!firstReturn)firstReturn=d.date;}
        if(finite(d.sp)){
          if(previous!==null){
            // 뒤 측정일의 직전까지 이력을 사용합니다. 시너지의 마감일과 다릅니다.
            const hit=[...scored].some(id=>history.has(id));
            if(hit)outcomes[0].push(d.sp-previous);
            else if(history.size&&!incomplete)outcomes[1].push(d.sp-previous);
            else unknown++;
          }
          previous=d.sp;
        }
        for(const [id,b] of today){
          if(!history.has(id))history.set(id,detail?{id,name:b.name,days:[]}:true);
          if(detail)history.get(id).days.push({date:d.date,titles:b.films});
        }
      }
      const status=creditDays<2?'NA':repeated.size?'O':'X';
      const summarizeGroup=xs=>({n:xs.length,up:mean(xs.map(v=>Number(v>0))),down:mean(xs.map(v=>Number(v<0))),
        change:mean(xs),abs:mean(xs.map(Math.abs)),median:median(xs)});
      const row={id:a.id,name:a.name,status,creditDays,partners:history.size,returns:repeated.size,
        firstReturn,returnDays,unknown,hit:summarizeGroup(outcomes[0]),miss:summarizeGroup(outcomes[1])};
      if(detail)row.coactors=[...history.values()].sort((a,b)=>b.days.length-a.days.length||a.name.localeCompare(b.name,'ko'));
      return row;
    }
    let oxCache;
    function actorOX(){
      if(c.metric!=='simple')return null;
      if(oxCache)return oxCache;
      const rows=[];
      for(const a of actors.values()){
        const row=career(a);
        rows.push(row);
      }
      rows.sort((a,b)=>a.name.localeCompare(b.name,'ko')||a.id.localeCompare(b.id));
      const positive=rows.filter(r=>r.status==='O');
      const negative=rows.filter(r=>r.status==='X');
      const paired=rows.filter(r=>r.hit.n&&r.miss.n);
      function aggregate(k){
        const group=paired.map(r=>r[k]);
        const result={n:group.reduce((n,r)=>n+r.n,0)};
        for(const field of ['up','down','change','abs','median'])result[field]=mean(group.map(r=>r[field]));
        return result;
      }
      oxCache={total:rows.length,eligible:positive.length+negative.length,yes:positive.length,no:negative.length,
        excluded:rows.length-positive.length-negative.length,medianPartners:median(positive.map(r=>r.returns)),
        paired:paired.length,hit:aggregate('hit'),miss:aggregate('miss'),rows};
      return oxCache;
    }
    let lastActor=null,lastDetails=null;
    function actor(id){
      if(id===lastActor)return lastDetails;
      const a=actors.get(id);lastActor=id;
      lastDetails=a?{summary:actorInfo.get(id)||null,...scan(a,true),population,career:c.metric==='simple'?career(a,true):null}:null;return lastDetails;
    }
    const missingLabels={
      no_history:'기준일 이전 공동출연 이력 없음',
      incomplete_cast:'재출연 미확인·출연진 식별 자료 부족',
      no_reunion:'현재 동료와 기준일 이전 공동출연 미관측',
      no_joint_score:'함께 출연한 과거 작품의 유효 점수 없음',
      no_without_score:'동료 없이 출연한 과거 작품의 유효 점수 없음',
      nonpositive_baseline:'비교 집합 평균이 양수가 아님',
      invalid_index:'계산 결과가 유한하지 않음',
      mixed_history:'동료마다 계산 불가 이유가 다름'
    };
    let overviewCache;
    function overview(){
      if(overviewCache)return overviewCache;
      const byActor=new Map();
      for(const r of observations){if(!byActor.has(r.id))byActor.set(r.id,[]);byActor.get(r.id).push(r);}
      const rows=[];
      for(const a of actorInfo.values()){
        const rs=byActor.get(a.id)||[],hit=rs.filter(r=>r.status==='hit');
        const direction=key=>{
          const points=rs.filter(r=>key==='up'?r.change>0:key==='down'?r.change<0:r.change===0);
          const valid=points.filter(r=>finite(r.meanToA));
          return {points:points.length,valid:valid.length,missing:points.length-valid.length,
            meanIndex:mean(valid.map(r=>r.meanToA)),reunion:points.filter(r=>r.status==='hit').length};
        };
        const up=direction('up'),down=direction('down'),flat=direction('flat');
        const group=up.reunion&&down.reunion?'both':up.reunion?'up':down.reunion?'down':flat.reunion?'flat':
          rs.some(r=>r.status==='miss')?'no_hit':'unknown';
        rows.push({...a,up,down,flat,group,hitIntervals:hit.length,
          riseRate:hit.length?up.reunion/hit.length:null,
          partialJudgment:rs.some(r=>r.status==='unknown')&&rs.some(r=>r.status!=='unknown')});
      }
      rows.sort((a,b)=>a.name.localeCompare(b.name,'ko')||a.id.localeCompare(b.id));
      const groupNames={both:'재출연 시 상승·하락 모두 확인',up:'재출연 시 상승 있음·하락 없음',
        down:'재출연 시 하락 있음·상승 없음',flat:'재출연 시 동일만 확인',
        no_hit:'관측 구간에서 재출연 미확인',unknown:'모든 구간 재출연 판정 불가'};
      const hitRows=observations.filter(r=>r.status==='hit'),hitActors=rows.filter(a=>a.hitIntervals>0);
      const paired=rows.filter(a=>finite(a.up.meanIndex)&&finite(a.down.meanIndex));
      const noDates=[...actors.values()].filter(a=>a.dateCount===0&&a.days.length===0).length;
      const zeroDates=[...actors.values()].filter(a=>a.dateCount===0).length;
      overviewCache={totalActors:actors.size,eligibleActors:rows.length,intervals:observations.length,
        noMeasuredDates:zeroDates,noDatedCredits:noDates,noScoredDatedCredits:zeroDates-noDates,
        oneMeasuredDate:[...actors.values()].filter(a=>a.dateCount===1).length,
        reunionActors:hitActors.length,risingActors:rows.filter(a=>a.up.reunion>0).length,
        reunionIntervals:hitRows.length,risingIntervals:hitRows.filter(r=>r.change>0).length,
        fallingIntervals:hitRows.filter(r=>r.change<0).length,flatIntervals:hitRows.filter(r=>r.change===0).length,
        actorGroups:Object.entries(groupNames).map(([key,label])=>({key,label,n:rows.filter(a=>a.group===key).length})),
        reunionMissing:Object.entries({no_history:'기준일 이전 공동출연 이력 없음',incomplete_cast:'재출연 미확인·출연진 식별 자료 부족'})
          .map(([key,label])=>({key,label,n:observations.filter(r=>r.status==='unknown'&&r.statusReason===key).length})),
        indexMissing:Object.entries(missingLabels).map(([key,label])=>({key,label,n:observations.filter(r=>r.indexMissingReason===key).length})),
        validIndexIntervals:observations.filter(r=>finite(r.meanToA)).length,
        partialIndexIntervals:observations.filter(r=>finite(r.meanToA)&&r.partialIndex).length,
        paired:{actors:paired.length,upMean:mean(paired.map(a=>a.up.meanIndex)),downMean:mean(paired.map(a=>a.down.meanIndex))},rows};
      return overviewCache;
    }
    function overviewActor(id){
      const summary=overview().rows.find(a=>a.id===id);
      return summary?{summary,rows:observations.filter(r=>r.id===id)}:null;
    }
    function exportData(kind,scope='all',id=null){
      if(kind==='actor-ox'&&c.metric==='simple')return csv(
        ['actor_id','name','reunion_O_X','identified_dates','coactors','repeated_coactors','first_return','return_dates',
        'hit_intervals','miss_intervals','unresolved_intervals','hit_rise_rate','miss_rise_rate','hit_mean_delta','miss_mean_delta'],
        actorOX().rows.map(r=>[r.id,r.name,r.status,r.creditDays,r.partners,r.returns,r.firstReturn,r.returnDays,
         r.hit.n,r.miss.n,r.unknown,r.hit.up,r.miss.up,r.hit.change,r.miss.change]));
      if(kind==='overview')return csv(['actor_id','name','valid_intervals','reunion_intervals','reunion_rise','reunion_fall','reunion_flat','rise_per_reunion',
        'all_rise_points','rise_index_valid_points','rise_index_missing_points','rise_mean_B_to_A',
        'all_fall_points','fall_index_valid_points','fall_index_missing_points','fall_mean_B_to_A','unknown_reunion_intervals','actor_group'],
        overview().rows.map(a=>[a.id,a.name,a.intervals,a.hitIntervals,a.up.reunion,a.down.reunion,a.flat.reunion,a.riseRate,
          a.up.points,a.up.valid,a.up.missing,a.up.meanIndex,a.down.points,a.down.valid,a.down.missing,a.down.meanIndex,a.unknownIntervals,a.group]));
      if(kind==='actors')return csv(['actor_id','name','gender','measured_dates','all_intervals','down_up_turns','up_down_turns','reunion_intervals','unknown_intervals','unique_reunion_coactors'],summarize(scope).actorRows.map(a=>[a.id,a.name,a.gender,a.dateCount,a.intervals,a.troughs,a.peaks,a.reunionIntervals,a.unknownIntervals,a.uniqueReunion]));
      if(kind==='coactors'){
        const detail=actor(id);if(!detail)throw new Error('Actor not found');
        const rows=[];for(const r of detail.rows)for(const [where,target] of [['front',r.front],['target',r.target]])for(const b of target.list)
          rows.push([r.id,r.name,r.fromDate,r.toDate,where,where==='front'?r.fromDate:r.toDate,b.id,b.name,b.pastJoint,b.lastDate,b.toA,b.fromA,b.withA,b.withoutA,b.withB,b.withoutB,r.change,r.shape]);
        return csv(['actor_id','actor_name','reference_date','end_date','observation','observed_date','coactor_id','coactor_name','past_joint_films','last_joint_date','synergy_B_to_A','synergy_A_to_B','A_with_B_n','A_without_B_n','B_with_A_n','B_without_A_n','delta','shape'],rows);
      }
      if(kind!=='intervals')throw new Error('Invalid export kind');
      const keys=['id','name','prevDate','fromDate','toDate','prevValue','fromValue','toValue','change','days','perDay','beforeChange','D','shape','status','group','coactors','reunionCount','indexCount','meanToA','partialIndex','medianPastJoint','skippedDates','excludedTargetFilms','incompleteCast','statusReason','indexMissingReason'];
      return csv(['metric',...keys],scopeRows(scope).map(r=>[symbol,...keys.map(k=>r[k])]));
    }
    return {summarize,actor,actorOX,exportData,observations,actorInfo,overview,overviewActor};
  }
  return {build,median,mean,ranks,spearman,shape,shapes,groups,csv};
});
