import fs from 'node:fs';
import path from 'node:path';
import {pipeline} from 'node:stream/promises';
import {Transform} from 'node:stream';
import {createHash,randomUUID} from 'node:crypto';

export function audioFilename(value){
 if(typeof value!=='string'||value.length>1000||/[\x00-\x1f]/.test(value))return null;
 const parts=value.replaceAll('\\','/').split('/');if(parts.some(p=>p==='.'||p==='..'))return null;const name=parts.at(-1);
 if(!name||name.length>180||/[:<>"|?*]/.test(name)||/[. ]$/.test(name)||/^(?:con|prn|aux|nul|com\d|lpt\d)(?:\.|$)/i.test(name)||! /\.(?:mp3|flac|m4a|aac|ogg|opus|wav|aif|aiff)$/i.test(name))return null;
 return name;
}
export function relativeDirectory(value){return typeof value==='string'&&value.length>0&&value.length<180&&!value.startsWith('/')&&value.split('/').every(p=>/^[a-z\d_-]+$/i.test(p))?value:null;}
async function inside(root,parts,{create=false}={}){
 if(!path.isAbsolute(root))throw Error('An absolute import/download folder is required.');
 if(create)await fs.promises.mkdir(root,{recursive:true});
 const real=await fs.promises.realpath(root);let current=real;
 for(const part of parts){if(!part||part==='.'||part==='..'||/[\/\\]/.test(part))throw Error('Invalid acquisition path.');current=path.join(current,part);if(create)try{await fs.promises.mkdir(current);}catch(error){if(error.code!=='EEXIST')throw error;}const info=await fs.promises.lstat(current);if(info.isSymbolicLink()||!info.isDirectory())throw Error('Acquisition folders cannot contain links.');}
 return current;
}
function audioHeader(data){return data.subarray(0,4).toString()==='fLaC'||data.subarray(0,4).toString()==='OggS'||data.subarray(0,3).toString()==='ID3'||(data[0]===255&&(data[1]&224)===224)||(data.subarray(0,4).toString()==='RIFF'&&data.subarray(8,12).toString()==='WAVE')||data.subarray(4,8).toString()==='ftyp'||(data.subarray(0,4).toString()==='FORM'&&['AIFF','AIFC'].includes(data.subarray(8,12).toString()));}
async function fileDigest(file){const hash=createHash('sha256');for await(const data of fs.createReadStream(file))hash.update(data);return hash.digest('hex');}

// Copy only acknowledged complete files from this job's confined destination.
// The import root is operator-configured and must have Curatorr as its sole writer.
export async function importAcquisitionFiles({downloadRoot,importRoot,prefix,jobId,files}){
 const sourceDir=await inside(downloadRoot,[...prefix.split('/'),jobId]),targetDir=await inside(importRoot,[jobId],{create:true}),imported=[];
 for(const file of files){const name=audioFilename(file.filename);if(!name)throw Error('Unsupported audio filename.');const source=path.join(sourceDir,name),target=path.join(targetDir,name),temp=path.join(targetDir,'.'+randomUUID()+'.part');let handle;
  try{
   const info=await fs.promises.lstat(source);if(!info.isFile()||info.isSymbolicLink()||info.nlink!==1||info.size!==file.size)throw Error('Completed file is missing, linked or has a different size.');
   handle=await fs.promises.open(source,fs.constants.O_RDONLY|(fs.constants.O_NOFOLLOW||0));const opened=await handle.stat();if(!opened.isFile()||opened.ino!==info.ino||opened.dev!==info.dev||opened.size!==info.size)throw Error('Download changed during import.');
   const header=Buffer.alloc(64);await handle.read(header,0,64,0);if(!audioHeader(header))throw Error('Downloaded content is not a supported audio file.');
   // A retry after interruption may adopt only an identical file in this job's folder.
   let existing;try{existing=await fs.promises.lstat(target);}catch(error){if(error.code!=='ENOENT')throw error;}
   if(existing){if(!existing.isFile()||existing.isSymbolicLink()||existing.nlink!==1||existing.size!==info.size||(await fileDigest(target))!==(await fileDigest(source)))throw Error('An import file already exists with different content.');imported.push({name,size:info.size,sha256:await fileDigest(target)});continue;}
   const hash=createHash('sha256');let bytes=0;const meter=new Transform({transform(chunk,encoding,done){bytes+=chunk.length;if(bytes>file.size)return done(Error('Download changed during import.'));hash.update(chunk);done(null,chunk);}});
   await pipeline(fs.createReadStream(source,{fd:handle.fd,start:0,autoClose:false}),meter,fs.createWriteStream(temp,{flags:'wx',mode:0o600}));if(bytes!==file.size)throw Error('Download changed during import.');
   await fs.promises.link(temp,target);await fs.promises.unlink(temp);imported.push({name,size:bytes,sha256:hash.digest('hex')});
  }finally{await handle?.close();await fs.promises.unlink(temp).catch(error=>{if(error.code!=='ENOENT')throw error;});}
 }
 return {files:imported,relativePath:jobId,scan:'manual',message:'Files copied with their original tags. Provider scanning is manual; no library or playlist update was sent.'};
}
