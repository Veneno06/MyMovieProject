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
    function scan(a,details=false){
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
        return {list,hits,status,incomplete,scoredFilms:scoredFilms.map(f=>({id:f.id,title:f.title})),excludedFilms:day.films.length-scoredFilms.length};
      }
      for(let i=0;i+1<measured.length;i++){
        const from=measured[i],to=measured[i+1],prev=measured[i-1]||null;
        while(cursor<a.days.length&&a.days[cursor].date<from.date)addDay(a.days[cursor++]);
        const target=partners(to,from.date),change=to.sp-from.sp,beforeChange=prev?from.sp-prev.sp:null;
        const values=target.hits.map(p=>p.toA).filter(finite),syn=mean(values);
        const group=target.status==='unknown'?'unknown':target.status==='miss'?'none':syn===null?'unscored':syn>0?'positive':syn<0?'negative':'zero';
        const row={id:a.id,name:a.name,fromDate:from.date,toDate:to.date,prevDate:prev?.date||null,
          fromValue:from.sp,toValue:to.sp,prevValue:prev?.sp??null,change,days:to.epoch-from.epoch,
          perDay:change/(to.epoch-from.epoch),beforeChange,shape:shape(beforeChange,change),
          D:prev?formula.slope(from,to,c)-formula.slope(prev,from,c):null,
          skippedDates:to.index-from.index-1,status:target.status,group,
          coactors:target.list.length,reunionCount:target.hits.length,indexCount:values.length,meanToA:syn,
          partialIndex:values.length<target.hits.length,incompleteCast:target.incomplete,excludedTargetFilms:target.excludedFilms,
          medianPastJoint:median(target.hits.map(p=>p.pastJoint))};
        for(const p of target.hits)reunited.add(p.id);
        if(details){const front=partners(from,from.date);row.front=front;row.target=target;}
        else frequencies(row,target.list);
        out.push(row);
      }
      return {rows:out,uniqueReunion:reunited.size,dateCount:measured.length};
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
    let lastActor=null,lastDetails=null;
    function actor(id){
      if(id===lastActor)return lastDetails;
      const a=actors.get(id);lastActor=id;
      lastDetails=a?{summary:actorInfo.get(id)||null,rows:scan(a,true).rows}:null;return lastDetails;
    }
    function exportData(kind,scope='all',id=null){
      if(kind==='actors')return csv(['actor_id','name','gender','measured_dates','all_intervals','down_up_turns','up_down_turns','reunion_intervals','unknown_intervals','unique_reunion_coactors'],summarize(scope).actorRows.map(a=>[a.id,a.name,a.gender,a.dateCount,a.intervals,a.troughs,a.peaks,a.reunionIntervals,a.unknownIntervals,a.uniqueReunion]));
      if(kind==='coactors'){
        const detail=actor(id);if(!detail)throw new Error('Actor not found');
        const rows=[];for(const r of detail.rows)for(const [where,target] of [['front',r.front],['target',r.target]])for(const b of target.list)
          rows.push([r.id,r.name,r.fromDate,r.toDate,where,where==='front'?r.fromDate:r.toDate,b.id,b.name,b.pastJoint,b.lastDate,b.toA,b.fromA,b.withA,b.withoutA,b.withB,b.withoutB,r.change,r.shape]);
        return csv(['actor_id','actor_name','reference_date','end_date','observation','observed_date','coactor_id','coactor_name','past_joint_films','last_joint_date','synergy_B_to_A','synergy_A_to_B','A_with_B_n','A_without_B_n','B_with_A_n','B_without_A_n','delta','shape'],rows);
      }
      if(kind!=='intervals')throw new Error('Invalid export kind');
      const keys=['id','name','prevDate','fromDate','toDate','prevValue','fromValue','toValue','change','days','perDay','beforeChange','D','shape','status','group','coactors','reunionCount','indexCount','meanToA','partialIndex','medianPastJoint','skippedDates','excludedTargetFilms','incompleteCast'];
      return csv(['metric',...keys],scopeRows(scope).map(r=>[symbol,...keys.map(k=>r[k])]));
    }
    return {summarize,actor,exportData,observations,actorInfo};
  }
  return {build,median,mean,ranks,spearman,shape,shapes,groups,csv};
});
