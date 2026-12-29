// Reads a chronicle records.log and follows its state rules (chain_walk.rs, operations.rs) version by version.
import fs from 'node:fs';import {ptr} from 'bun:ffi';import {N} from './store.ts';
export type Rec={off:number;rid:number;seq:number;b:number;ts:number;type:string;enc:number;pay:Buffer};
export type Op={t:string;bytes?:Buffer;items?:Buffer[];start?:number;end?:number;index?:number;tree?:[string,any][]};
export type Upd={st:string;prev:number|null;uts:number;op:Op};
const td=new TextDecoder();
function mp(b:Buffer,p:{i:number}):any{const t=b[p.i++];let n=0,k=0;if(t<0x80)return t;if(t>=0xe0)return t-256;if((t&0xf0)===0x80){n=t&15;k=1}else if((t&0xf0)===0x90){n=t&15;k=2}else if((t&0xe0)===0xa0){n=t&31;const s=b.toString('utf8',p.i,p.i+n);p.i+=n;return s}
 else{const u=(w:number)=>{const v=w===8?Number(b.readBigUInt64BE(p.i)):b.readUIntBE(p.i,w);p.i+=w;return v};switch(t){case 0xc0:return null;case 0xc2:return false;case 0xc3:return true;case 0xc4:case 0xc5:case 0xc6:{n=u(1<<(t-0xc4));const s=b.subarray(p.i,p.i+n);p.i+=n;return s}case 0xcb:{const v=b.readDoubleBE(p.i);p.i+=8;return v}case 0xcc:case 0xcd:case 0xce:case 0xcf:return u(1<<(t-0xcc));case 0xd0:case 0xd1:case 0xd2:{const w=1<<(t-0xd0),v=b.readIntBE(p.i,w);p.i+=w;return v}case 0xd3:{const v=Number(b.readBigInt64BE(p.i));p.i+=8;return v}case 0xd9:case 0xda:case 0xdb:{n=u(1<<(t-0xd9));const s=b.toString('utf8',p.i,p.i+n);p.i+=n;return s}case 0xdc:n=u(2);k=2;break;case 0xdd:n=u(4);k=2;break;case 0xde:n=u(2);k=1;break;case 0xdf:n=u(4);k=1;break;default:throw Error('msgpack '+t)}}
 if(k===2)return Array.from({length:n},()=>mp(b,p));const o:any={};for(let i=0;i<n;i++){const key=mp(b,p);o[key]=mp(b,p)}return o}
const by=(x:any):Buffer=>Buffer.isBuffer(x)?x:Buffer.from(x);
export function decode(r:Rec):Upd{const j:any=r.pay[0]===0x7b?JSON.parse(r.pay.toString()):mp(r.pay,{i:0});if(j.global_sequence!==r.seq)throw Error('sequence differs at '+r.off);const t=typeof j.operation==='string'?j.operation:Object.keys(j.operation)[0],a=j.operation[t];let op:Op={t};
 const tr=(x:any):[string,any]=>x.Set?[x.Set.path,x.Set.entry]:[x.Remove.path,null];switch(t){case'Set':case'Snapshot':case'Append':case'DeltaSnapshot':op.bytes=by(a);break;case'AppendMany':op.items=a.map(by);break;case'Edit':op.index=a.index;op.bytes=by(a.new_value);break;case'Redact':op.start=a.start;op.end=a.end;break;case'TreeSet':op.tree=[[a.path,a.entry]];break;case'TreeRemove':op.tree=[[a.path,null]];break;case'TreeBatch':op.tree=a.ops.map(tr);break;case'TreeDeltaSnapshot':op.tree=a.map(tr);break;default:throw Error('operation '+t)}
 return{st:j.state_id,prev:j.prev_update_offset,uts:j.timestamp??r.ts,op}}
export class Log{fd:number;size:number;constructor(p:string){this.fd=fs.openSync(p,'r');this.size=fs.fstatSync(this.fd).size}
 parse(b:Buffer,i:number,off:number):[Rec,number]|null{if(b.length-i<44)return null;if(b.readUInt32BE(i)!==0x52454300)throw Error('no record at '+off);const n=b.readUInt16LE(i+38);let q=i+40+n;if(b.length<q+5)return null;const enc=b[q],pl=b.readUInt32LE(q+1);q+=5;const e=q+pl;if(b.length<e+2)return null;const c=b.readUInt16LE(e);if(b.length<e+4+8*c)return null;const l=b.readUInt16LE(e+2+8*c),end=e+4+8*(c+l)+4;if(b.length<end)return null;if(c||l)throw Error('links at '+off);const pay=b.subarray(q,e);if(b.readUInt32LE(end-4)!==(Bun.hash.crc32(pay)>>>0))throw Error('checksum at '+off);
  return[{off,rid:Number(b.readBigUInt64LE(i+6)),seq:Number(b.readBigUInt64LE(i+14)),b:Number(b.readBigUInt64LE(i+22)),ts:Number(b.readBigInt64LE(i+30)),type:b.toString('utf8',i+40,i+40+n),enc,pay},end-i]}
 *[Symbol.iterator]():Generator<Rec>{let at=0,w=64<<20,b=Buffer.alloc(0),i=0;while(at+i<this.size){const r=this.parse(b,i,at+i);if(r){yield r[0];i+=r[1];w=64<<20;continue}at+=i;if(b.length-i>=w)w*=2;b=Buffer.allocUnsafe(Math.min(w,this.size-at));i=0;fs.readSync(this.fd,b,0,b.length,at);if(b.length<this.size-at?false:!this.parse(b,0,at))throw Error('cut record at '+at)}}
 read(off:number):Rec{for(let w=1<<16;;w*=8){const b=Buffer.allocUnsafe(Math.min(w,this.size-off));fs.readSync(this.fd,b,0,b.length,off);const r=this.parse(b,0,off);if(r)return r[0];if(b.length===this.size-off)throw Error('cut record at '+off)}}}
// Content hash that ignores key order and spacing.
const canon=(v:any):string=>v===null||typeof v!=='object'?JSON.stringify(v):Array.isArray(v)?'['+v.map(canon).join()+']':'{'+Object.keys(v).sort().map(k=>JSON.stringify(k)+':'+canon(v[k])).join()+'}';
export const canonStr=canon,hv=(v:any):bigint=>Bun.hash.xxHash64(canon(v)),hb=(b:Uint8Array)=>hv(JSON.parse(td.decode(b)));
export function split(b:Buffer):Buffer[]|null{for(let cap=1<<16;;cap*=16){const o=new BigUint64Array(cap*2),n=Number(N.split(ptr(b),b.length,ptr(o),cap));if(n===-1)return null;if(n===-2)continue;const r:Buffer[]=new Array(n);for(let i=0;i<n;i++)r[i]=b.subarray(Number(o[i*2]),Number(o[i*2+1]));return r}}
// Order-sensitive hash of a list, built so that parts combine: H(ab)=H(a)+R^|a|*H(b).
export const P61=(1n<<61n)-1n,R61=0x123456789abcdefn;const pw:bigint[]=[1n];export const pow=(n:number)=>{while(pw.length<=n)pw.push(pw[pw.length-1]*R61%P61);return pw[n]};
export type M={off:number;k:'l'|'v'|'m'|'x'|'0';a:BigUint64Array;n:number;h:bigint;v?:Buffer;m?:Map<string,string>;base:number;pure:boolean;bm?:Map<string,string>};
const E0=new BigUint64Array(0);export const empty=():M=>({off:-1,k:'0',a:E0,n:0,h:0n,base:0,pure:true});
const rangeH=(a:BigUint64Array,s:number,e:number)=>{let h=0n;for(let i=s;i<e;i++)h=(h+pow(i)*a[i])%P61;return h};
export class Model{live=new Map<string,M>();byOff=new Map<number,M>();stats={fromOther:0,walked:0,walkOps:0,snapSame:0,snapDiff:0,unreadable:0,errors:[] as string[]};diffs:any[]=[];
 constructor(public log:Log,public strat:Map<string,string>){}
 clone(m:M):M{return{...m,a:m.a.slice(0,m.n),m:m.m&&new Map(m.m),bm:m.bm&&new Map(m.bm)}}
 push(m:M,x:bigint){if(m.n===m.a.length){const a=new BigUint64Array(Math.max(64,m.n*2));a.set(m.a.subarray(0,m.n));m.a=a}m.h=(m.h+pow(m.n)*x)%P61;m.a[m.n++]=x}
 full(st:string,b:Buffer,m:M){const s=this.strat.get(st);if(s==='append_log'){const p=split(b);if(p){m.k='l';m.a=new BigUint64Array(p.length);p.forEach((x,i)=>m.a[i]=hb(x));m.n=p.length;m.h=rangeH(m.a,0,m.n);m.base=m.n;m.pure=true;m.v=undefined;return}}else if(s==='tree'){m.k='m';m.m=new Map(Object.entries(JSON.parse(b.toString())).map(([k,v])=>[k,canon(v)]));m.bm=new Map(m.m);return}m.k='v';m.v=Buffer.from(b);m.a=E0;m.n=0;m.h=0n}
 // Applies one update in place, returns false where chronicle itself could not read the result.
 apply(m:M,u:Upd,off:number):void{const o=u.op;m.off=off;if(o.t==='Set'||o.t==='Snapshot'){this.full(u.st,o.bytes!,m);return}if(m.k==='x')return;
  if(o.tree){if(m.k==='0'){m.k='m';m.m=new Map();m.bm=new Map()}if(m.k!=='m')throw Error('tree operation on '+m.k);if(o.t==='TreeDeltaSnapshot')m.m=new Map(m.bm);for(const[p,e]of o.tree)if(e===null)m.m!.delete(p);else m.m!.set(p,canon(e));if(o.t==='TreeDeltaSnapshot')m.bm=new Map(m.m);return}
  if(m.k==='v'){const p=split(m.v!);if(!p)throw Error('list operation on a value');m.a=BigUint64Array.from(p.map(hb));m.n=p.length;m.h=rangeH(m.a,0,m.n);m.v=undefined;m.base=m.n;m.pure=true}m.k='l';
  switch(o.t){case'Append':this.push(m,hb(o.bytes!));break;case'AppendMany':for(const x of o.items!)this.push(m,hb(x));break;
   case'Edit':{const i=o.index!;if(i>=m.n){m.k='x';this.stats.errors.push('edit past the end at '+off);return}const x=hb(o.bytes!);m.h=(m.h+pow(i)*((x-m.a[i])%P61+P61))%P61;m.a[i]=x;if(i<m.base)m.pure=false;break}
   case'Redact':{const s=Math.min(o.start!,m.n),e=Math.min(o.end!,m.n);if(s<e){m.h=(m.h-rangeH(m.a,s,m.n)+P61)%P61;m.a.copyWithin(s,e,m.n);m.n-=e-s;m.h=(m.h+rangeH(m.a,s,m.n))%P61;if(s<m.base)m.pure=false}break}
   case'DeltaSnapshot':{if(!m.pure){const w=this.walk(off);Object.assign(m,w);return}m.h=(m.h-rangeH(m.a,m.base,m.n)+P61)%P61;m.n=m.base;for(const x of split(o.bytes!)!)this.push(m,hb(x));m.base=m.n;break}default:throw Error(o.t)}}
 // Chronicle's own way to read a version from cold: back to the last full value, skipping what a delta snapshot replaced.
 walk(off:number):M{this.stats.walked++;const ops:[Upd,number][]=[];let next:number|null=off,behind=false,broken=false;while(next!==null){let u:Upd;try{const r=this.log.read(next);if(r.type!=='state_update')throw Error('not an update');u=decode(r)}catch(e){broken=true;break}this.stats.walkOps++;const t=u.op.t;if(t==='Set'||t==='Snapshot'){ops.push([u,next]);break}if(t==='DeltaSnapshot'||t==='TreeDeltaSnapshot'){behind=true;ops.push([u,next])}else if(!behind)ops.push([u,next]);next=u.prev}
  const m=empty();if(broken){m.k='x';m.off=off;return m}for(let i=ops.length-1;i>=0;i--)this.apply(m,ops[i][0],ops[i][1]);m.off=off;return m}
 // The version an update builds on; the caller may change it.
 before(b:number,u:Upd):M{const k=b+'|'+u.st,c=this.live.get(k);if(c&&c.off===u.prev){return c}let m:M;if(u.prev===null)m=empty();else{const o=this.byOff.get(u.prev);if(o&&o.off===u.prev){this.stats.fromOther++;m=this.clone(o)}else m=this.walk(u.prev)}this.live.set(k,m);return m}
 done(m:M,was:number){if(this.byOff.get(was)===m)this.byOff.delete(was);this.byOff.set(m.off,m);if(m.k==='x')this.stats.unreadable++}
}
