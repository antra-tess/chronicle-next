// A repeatable random workload with a plain in-memory model. Every step is one commit, so step k leaves the store at seq k.
import type {Store,V} from '../src/store.ts';
type M={l:string[];v:string|null;m:Record<string,any>};const cp=(x:M):M=>({l:[...x.l],v:x.v,m:{...x.m}});
const eq=(a:any,b:any,w:string)=>{if(JSON.stringify(a)!==JSON.stringify(b))throw Error('MISMATCH '+w)};const srt=(m:any)=>Object.entries(m).sort(([a],[b])=>a<b?-1:1);
export class Work{r:number;seq=0;u=0;bs:number[]=[];mod=new Map<number,M>();snaps:[number,number,M][]=[];constructor(public seed:number){this.r=seed}
 R(n:number){this.r=(Math.imul(this.r,1103515245)+12345)>>>0;return(this.r>>>8)%n}
 msg(){return JSON.stringify({content:[{type:'text',text:'m'+this.u++ +' é '+'z'.repeat(this.R(500))}]})}
 // With no store, only the model moves.
 step(s?:Store){const R=(n:number)=>this.R(n),c=(f:()=>any)=>{if(s)s.commit(f);this.seq++};if(!this.bs.length){c(()=>s!.fork('main',0));this.bs.push(1);this.mod.set(1,{l:[],v:null,m:{}});return}
  const b=this.bs[R(this.bs.length)],x=R(100),m=this.mod.get(b)!,n=m.l.length,it=(j:string)=>s!.newItem('i',1,null,1,null,j);
  if(x<62||x<80&&!n){const j=this.msg();c(()=>s!.append(b,'messages','i',1,null,1,null,j));m.l.push(j)}else if(x<68){const p=R(4)?Math.max(0,n-1-R(80)):R(n),j=this.msg();c(()=>s!.splice(b,'messages',p,1,[it(j)]));m.l[p]=j}
  else if(x<75){const p=R(3)?Math.max(0,n-1-R(80)):R(n),k=Math.min(n-p,R(R(5)?4:200));c(()=>s!.splice(b,'messages',p,k,[]));m.l.splice(p,k)}else if(x<77){const p=R(n+1),k=Math.min(n-p,R(90)),js=Array.from({length:R(200)},()=>this.msg());c(()=>s!.splice(b,'messages',p,k,js.map(it)));m.l.splice(p,k,...js)}
  else if(x<86){const v='v'.repeat(R(9000))+this.u++;c(()=>s!.put(b,'st',Buffer.from(v)));m.v=v}else if(x<97||this.bs.length>8){const k='p'+R(400),e=R(4)?{n:this.u++}:null;c(()=>s!.setMap(b,'map',[[k,e]]));if(e)m.m[k]=e;else delete m.m[k]}
  else{const old=this.snaps.length&&R(2)?this.snaps[R(this.snaps.length)]:null,id=this.bs.length+1,[q,pb,pm]=old??[this.seq,b,m];c(()=>s!.fork('b'+id,pb,q));this.bs.push(id);this.mod.set(id,cp(pm))}
  if(R(150)===0)this.snaps.push([this.seq,b,cp(m)])}
 to(k:number){while(this.seq<k)this.step();return this}
 check(z:Store,w='',search=true){if(z.seq!==this.seq)throw Error('seq '+z.seq+' model '+this.seq);const same=(g:(st:string)=>V,m:M,w:string)=>{eq(Array.from(z.spine(g('messages')).item,(i:number)=>z.read(i)),m.l,w+' list');eq(z.value(g('st'))?.toString()??null,m.v,w+' value');eq(srt(Object.fromEntries(g('map').map??[])),srt(m.m),w+' map')};
  for(const b of this.bs){same(x=>z.head(b,x),this.mod.get(b)!,w+' branch '+b);if(search){const x=/m\d*7 /i;eq(z.search(b,'m\\d*7 ',1e6)!.map(i=>z.read(i)).sort(),this.mod.get(b)!.l.filter(j=>x.test(JSON.parse(j).content[0].text)).sort(),w+' search')}}for(const[q,b,m]of this.snaps)same(x=>z.asOf(b,x,q),m,w+' as of '+q)}
}
