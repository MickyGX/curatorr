import fs from 'node:fs';
export function registerInstallationBackup(app,{requireActualAdmin,service,isBusy=()=>false,restart=()=>process.exit(0),autoRestart=fs.existsSync('/.dockerenv')}){
 const admin=[requireActualAdmin,(req,res,next)=>req.session?.previewUserId||req.session?.viewRole?res.status(403).json({error:'Leave account preview before managing installation backups.'}):next()];
 const handle=fn=>async(req,res)=>{res.set('Cache-Control','no-store');try{if(req.method==='POST'&&isBusy())return res.status(409).json({error:'Wait for running jobs to finish before creating or restoring an installation backup.'});await fn(req,res,service());}catch(error){if(!res.headersSent)res.status(error.status||500).json({error:error.status?error.message:'The installation backup operation failed. Your existing data was kept.'});}};
 app.get('/api/installation-backups',...admin,handle((_req,res,s)=>res.json({backups:s.list(),restore:s.status(),autoRestart})));
 app.post('/api/installation-backups/create',...admin,handle(async(_req,res,s)=>res.json(await s.create())));
 app.get('/api/installation-backups/:id/download',...admin,handle((req,res,s)=>res.download(s.download(req.params.id),'curatorr-'+req.params.id+'.curatorr-backup.gz')));
 app.post('/api/installation-backups/inspect',...admin,handle(async(req,res,s)=>{if(!req.is('application/x-curatorr-installation-backup'))return res.status(415).json({error:'Select a Curatorr installation backup file.'});if(Number(req.headers['content-length'])>512*1024**2)return res.status(413).json({error:'Backup upload exceeds 512 MB.'});res.json(await s.inspect(req,String(req.session.user.username)));}));
 app.post('/api/installation-backups/restore',...admin,handle(async(req,res,s)=>{const result=await s.stage(String(req.body?.inspectionId||''),String(req.session.user.username),req.body?.confirmation);if(autoRestart)res.on('finish',()=>setTimeout(restart,1200).unref());res.status(202).json({...result,autoRestart});}));
}
