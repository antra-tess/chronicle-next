import {Store} from '../src/store.ts';import fs from 'node:fs';const AGENT=process.env.AGENT??'agents/main';const f=process.argv[2],mode=process.argv[3];
const fp=()=>{Bun.gc(true);const o=Bun.spawnSync(['footprint','-p',String(process.pid)]).stdout.toString();return (o.match(/Footprint: ([\d.]+ \w+)/)?.[1]??'?')+' (rss '+(process.memoryUsage().rss/1e6).toFixed(0)+' MB)'};
console.log(mode,'| empty process',fp());const p=new Store(f),B=[...p.branches.values()].find(b=>b.name===process.env.BRANCH)!.id;const h=p.head(B,'messages'),n=p.len(h);console.log('  store open',fp());
const sp=p.spine(h);const keep:any[]=[sp];console.log('  + id, size, time of all',n,'messages',fp());
const sh=p.spine(p.head(B,AGENT+'/autobio:summaries')).item;keep.push(Array.from(sh,(i:number)=>JSON.parse(p.meta(i))));console.log('  + summary tree,',sh.length,'summaries, no texts',fp());
keep.push(p.slice(h,n-3000,n).map(e=>JSON.parse(p.read(e[0]))));console.log('  + newest 3000 messages',fp());
if(mode==='texts'){keep.push(Array.from(sh,(i:number)=>JSON.parse(p.read(i))));console.log('  + all summary texts',fp())}
p.search(B,'zqxjkvbn',20);console.log('  after a full search',fp());
for(let i=0;i<20000;i++)p.commit(()=>p.append(B,'messages','m'+i,i,null,100,null,JSON.stringify({content:[{type:'text',text:'x'.repeat(400)+i}]})));p.flush();console.log('  after 20,000 more messages',fp(),keep.length);
