import fs from 'node:fs';
export const vers=(k:string)=>{const b=fs.readFileSync('v/'+k),o=[];let i=0;while(i<b.length){const n=b.readUInt32LE(i);o.push(b.subarray(i+4,i+4+n));i+=4+n}return o};
export const st=(n:string,a:number[])=>{a=[...a].sort((x,y)=>x-y);const q=(p:number)=>a[Math.min(a.length-1,Math.floor(a.length*p))].toFixed(3);console.log(n.padEnd(46),'p50',q(.5),'p99',q(.99),'max',a.at(-1)!.toFixed(1),'mean',(a.reduce((x,y)=>x+y,0)/a.length).toFixed(3),'ms  n',a.length)};
export const one=(n:string,f:()=>any)=>{const t=performance.now();const r=f();console.log(n.padEnd(46),(performance.now()-t).toFixed(1),'ms',r??'');};
export const rep=(n:string,k:number,f:(i:number)=>any)=>{const a=[];for(let i=0;i<k;i++){const t=performance.now();f(i);a.push(performance.now()-t)}st(n,a)};
export const rnd=(n:number)=>Array.from({length:n},(_,i)=>(Math.imul(i+1,2654435761)>>>0)/2**32);
