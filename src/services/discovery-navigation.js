const sections=new Set(['for-you','search','missing','requests']);
export function discoverySection(query={}){const tab=typeof query.tab==='string'?query.tab:'';return sections.has(tab)?tab:query.tools==='1'?'search':'for-you';}
export function legacyDiscoveryUrl(section,query={}){const params=new URLSearchParams();params.set('tab',sections.has(section)?section:'for-you');for(const key of ['playlist','q','status'])if(typeof query[key]==='string'&&query[key].length<=500)params.set(key,query[key]);return '/discover?'+params.toString();}
