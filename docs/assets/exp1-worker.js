'use strict';
let model;
let index;
let registry;
let registryAvailable = false;

const dataURL = name => new URL('../data/' + name, self.location.href);
async function readJSON(name) {
  const response = await fetch(dataURL(name), {cache:'no-cache'});
  if (!response.ok) throw new Error('HTTP ' + response.status);
  return response.json();
}

function sendReady(request) {
  self.postMessage({
    type: 'ready', request, roster: model.roster, summary: model.summary,
    methods: model.methods, unlinkedCredits: model.unlinkedCredits || [], registryAvailable,
    ox: model.patterns().actorOX(),
    patterns: model.patterns().summarize('all'),
    overview: model.methods.config.metric==='simple' ? model.patterns().overview() : null
  });
}

self.onmessage = async ({data}) => {
  try {
    if (data.type === 'init') {
      importScripts('exp1-patterns.js?v=20261226r','exp1-model.js?v=20261211-patterns');
      index = await readJSON('search_index.json');
      registry = {events: []};
      self.postMessage({type: 'progress', message: '전체 배우의 지표와 인접 구간을 계산중…'});
      model = self.Exp1Model.build(index, registry);
      sendReady(data.request);
    } else if (data.type === 'calculate') {
      if (!model) throw new Error('자료를 먼저 불러와 주세요.');
      // 같은 자료와 마감일에서 기준만 바꿉니다. 계산 성공 후 모델을 교체합니다.
      const options = {...model.methods.config,
        metric: data.options.metric ?? model.methods.config.metric,
        thresholdMode: data.options.thresholdMode,
        percentile: data.options.percentile,
        absoluteThreshold: data.options.absoluteThreshold};
      const nextModel = self.Exp1Model.build(index, registry, options);
      model = nextModel;
      sendReady(data.request);
    } else if (data.type === 'actor' && model) {
      const actor = model.actor(String(data.id));
      self.postMessage({type: 'actor', request: data.request,
        actor: actor ? {...actor,pattern:model.patterns().actor(String(data.id))} : null});
    } else if (data.type === 'patternScope' && model) {
      self.postMessage({type:'patternScope',request:data.request,patterns:model.patterns().summarize(data.scope)});
    } else if (data.type === 'overviewActor' && model && model.methods.config.metric==='simple') {
      self.postMessage({type:'overviewActor',request:data.request,actor:model.patterns().overviewActor(String(data.id))});
    } else if (data.type === 'export' && model) {
      self.postMessage({type:'export',request:data.request,
        filename:data.kind==='actor-ox'?'exp1-actor-ox.csv':'exp1-'+model.methods.config.metric+'-'+data.kind+'-'+(data.id||data.scope||'all')+'.csv',
        csv:model.patterns().exportData(data.kind,data.scope,String(data.id||''))});
    }
  } catch (err) {
    self.postMessage({type: 'error', operation: data.type, request: data.request,
      message: String(err?.message || err)});
  }
};
