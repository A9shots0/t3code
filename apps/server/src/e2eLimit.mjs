// stand-in for api.anthropic.com behind a CONNECT proxy: LIMIT-<key>-<seconds> is refused once with a reset that many seconds away
import http from 'node:http';import https from 'node:https';import net from 'node:net';import fs from 'node:fs';
const H=process.env.E2E_DIR+'/',U='anthropic-ratelimit-unified-',now=()=>Math.floor(Date.now()/1000),tx=c=>typeof c==='string'?c:(c??[]).map(x=>x.type==='text'?x.text:'').join('\n');
const log=o=>fs.appendFileSync(H+'api.log',JSON.stringify({t:new Date().toISOString().slice(11,23),...o})+'\n');
const s=https.createServer({key:fs.readFileSync(H+'k.pem'),cert:fs.readFileSync(H+'c.pem')},(q,r)=>{let raw='';q.on('data',c=>raw+=c).on('end',()=>{r.setHeader('content-type','application/json');
 if(!q.url.startsWith('/v1/messages')||q.url.includes('count_tokens')){if(!q.url.includes('count'))r.statusCode=404;return r.end('{"input_tokens":10}')}
 const b=JSON.parse(raw),ms=b.messages,lastA=ms.findLastIndex(m=>m.role==='assistant'),tail=ms.slice(lastA+1),said=tail.map(m=>tx(m.content)).join('\n'),all=ms.filter(m=>m.role==='user').map(m=>tx(m.content)).join('\n');
 const isR=tail.some(m=>Array.isArray(m.content)&&m.content.some(x=>x.type==='tool_result')),tools=b.tools?.length>0;
 const F=String(now()+4*3600),win={[U+'5h-status']:'allowed',[U+'5h-reset']:F,[U+'5h-utilization']:'0.1',[U+'7d-status']:'allowed',[U+'7d-reset']:F,[U+'7d-utilization']:'0.2'};
 const lim=!all.includes('CALL ')&&!said.includes('Continue where you left off')&&tools?said.match(/LIMIT-(\w+)-(\d+)/):null;
 const call=!isR&&tools?[...said.matchAll(/CALL (\w+) (\{.*?\}) END/g)].at(-1):null,tool=call&&b.tools.find(t=>t.name.endsWith('__'+call[1]));
 log({tools,limit:lim?.[0],call:call?.[1],found:tool?.name,isR,said:said.slice(-160)});
 if(lim){const R=String(now()+Number(lim[2]));r.writeHead(429,{'x-should-retry':'false','request-id':'req_x',...win,[U+'status']:'rejected',[U+'reset']:R,[U+'representative-claim']:'five_hour',[U+'5h-status']:'rejected',[U+'5h-reset']:R});return r.end(JSON.stringify({type:'error',error:{type:'rate_limit_error',message:"This request would exceed your account's rate limit. Please try again later."}}))}
 const text=!tools?'Title':said.includes('Continue where you left off')&&all.includes('LIMIT-')&&!all.includes('CALL ')?'The checklist has 3 open items: login, signup, billing.':'Done.';
 const usage={input_tokens:10,output_tokens:5,cache_creation_input_tokens:0,cache_read_input_tokens:0},m={id:'msg_'+Math.random().toString(36).slice(2),type:'message',role:'assistant',model:b.model,content:[],stop_reason:null,stop_sequence:null,usage};
 if(!b.stream)return r.end(JSON.stringify({...m,content:[{type:'text',text}],stop_reason:'end_turn'}));
 r.writeHead(200,{'content-type':'text/event-stream',[U+'status']:'allowed',[U+'reset']:F,...win});const e=(t,o)=>r.write(`event: ${t}\ndata: ${JSON.stringify({type:t,...o})}\n\n`);
 e('message_start',{message:m});e('content_block_start',{index:0,content_block:tool?{type:'tool_use',id:'toolu_'+Math.random().toString(36).slice(2),name:tool.name,input:{}}:{type:'text',text:''}});e('content_block_delta',{index:0,delta:tool?{type:'input_json_delta',partial_json:call[2]}:{type:'text_delta',text}});e('content_block_stop',{index:0});e('message_delta',{delta:{stop_reason:tool?'tool_use':'end_turn',stop_sequence:null},usage});e('message_stop',{});r.end()})});
s.listen(8443,'127.0.0.1');const p=http.createServer((q,r)=>{r.statusCode=502;r.end()});p.on('connect',(q,c,h)=>{if(!q.url.startsWith('api.anthropic.com:'))return c.end('HTTP/1.1 502 no\r\n\r\n');const o=net.connect(8443,'127.0.0.1',()=>{c.write('HTTP/1.1 200 OK\r\n\r\n');if(h.length)o.write(h);o.pipe(c);c.pipe(o)});o.on('error',()=>c.destroy());c.on('error',()=>o.destroy())});p.listen(8480,'127.0.0.1');
