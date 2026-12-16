import frozen from './fixtures/current-ci-source.json'
export const workflow = {path:frozen[0].path,blob_sha:frozen[0].blob_sha,sha256:frozen[0].sha256,execution:'candidate-head-unconditional-v1' as const,files:[{path:frozen[1].path,blob_sha:frozen[1].blob_sha,sha256:frozen[1].sha256}]}
export const source = (repository:string,head:string) => ({...structuredClone(workflow),kind:'forgejo-contents-at-head-v1',repository,repository_id:10,commit:head,directory:'.forgejo/workflows',size:Buffer.byteLength(frozen[0].body),files:workflow.files.map(f=>({...f,size:Buffer.byteLength(frozen[1].body)}))})
export function contentsFixture() {
 const rows:any = {}
 for(const f of frozen) rows[f.path]={path:f.path,type:'file',sha:f.blob_sha,size:Buffer.byteLength(f.body),encoding:'base64',content:Buffer.from(f.body).toString('base64')}
 const dirs:any={'':[{path:'.forgejo',type:'dir'},{path:'scripts',type:'dir'}],'.forgejo':[{path:'.forgejo/workflows',type:'dir'}],'.forgejo/workflows':frozen.filter(f=>f.path.startsWith('.forgejo')).map(f=>({path:f.path,type:'file'})),scripts:[{path:'scripts/check.sh',type:'file'}]}
 return {rows,dirs,get:(path:string)=>{const marker='/contents';const i=path.indexOf(marker);if(i<0)throw Error('unexpected contents');const p=decodeURIComponent(path.slice(i+marker.length).split('?')[0].replace(/^\//,''));if(Object.hasOwn(rows,p))return rows[p];if(Object.hasOwn(dirs,p))return dirs[p];throw Error('absent')}}
}
