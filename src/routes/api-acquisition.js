import {createAcquisitionService,acquisitionConfig,validateAcquisitionConfig,AcquisitionError} from '../services/acquisition.js';

export function registerAcquisition(app,{db,loadConfig,saveConfig,requireUser,requireAdmin,getActualRole,DATA_DIR}){
 const service=createAcquisitionService({db,loadConfig,dataDir:DATA_DIR});
 const actor=req=>({id:String(req.session.user.username||''),admin:getActualRole(req)==='admin'&&(!req.session.viewRole||req.session.viewRole==='admin')});
 const route=handler=>async(req,res)=>{res.set('Cache-Control','no-store');try{res.json(await handler(req));}catch(error){res.status(error instanceof AcquisitionError?error.status:502).json({error:error instanceof AcquisitionError?error.message:'The slskd operation could not be confirmed. Refresh the existing job before retrying.'});}};
 const manager=req=>{const value=actor(req);if(!value.admin)throw new AcquisitionError(403,'Admin access required.');return {...value,manageAll:true};};
 app.get('/api/acquisition/admin/jobs',requireAdmin,route(req=>({jobs:service.list(manager(req))})));
 for(const action of ['refresh','cancel','abandon'])app.post('/api/acquisition/admin/jobs/:id/'+action,requireAdmin,route(req=>service[action](manager(req),req.params.id)));
 app.get('/api/acquisition/status',requireUser,route(req=>service.status(actor(req))));
 app.get('/api/acquisition/jobs',requireUser,route(req=>({jobs:service.list(actor(req))})));
 app.post('/api/acquisition/probe',requireUser,route(req=>service.probe(actor(req))));
 app.post('/api/acquisition/config',requireAdmin,route(req=>{
  if(!actor(req).admin)throw new AcquisitionError(403,'Leave role preview before configuring acquisition.');
  const old=loadConfig(),body=req.body||{},previous=acquisitionConfig(old,DATA_DIR),next=acquisitionConfig({slskd:{enabled:body.enabled===true,url:String(body.url||'').trim(),apiKey:body.clearApiKey===true?'':String(body.apiKey||'').trim()||previous.apiKey,downloadRoot:String(body.downloadRoot||'').trim(),importRoot:String(body.importRoot||'').trim(),prefix:String(body.prefix||'').trim(),exclusiveOwner:body.exclusiveOwner===true,allowedUsers:typeof body.allowedUsers==='string'?body.allowedUsers.split(/[\n,]/):body.allowedUsers,quotaBytes:Number(body.quotaMiB)*1024*1024}},DATA_DIR);validateAcquisitionConfig(next);
  if(service.activeCount()&&next.enabled&&['url','downloadRoot','importRoot','prefix'].some(k=>next[k]!==previous[k]))throw new AcquisitionError(409,'Finish, cancel or close partial jobs before changing folders or server. Disabling new acquisition is always available.');
  saveConfig({...old,slskd:next});return service.status(actor(req));
 }));
 app.post('/api/acquisition/searches',requireUser,route(req=>service.search(actor(req),req.body?.query)));
 app.post('/api/acquisition/searches/:id/refresh',requireUser,route(req=>service.refreshSearch(actor(req),req.params.id)));
 app.post('/api/acquisition/searches/:id/stop',requireUser,route(req=>service.stopSearch(actor(req),req.params.id)));
 app.post('/api/acquisition/jobs',requireUser,route(req=>service.download(actor(req),req.body||{})));
 for(const action of ['refresh','cancel','retry','import','abandon'])app.post('/api/acquisition/jobs/:id/'+action,requireUser,route(req=>service[action](actor(req),req.params.id)));
}
