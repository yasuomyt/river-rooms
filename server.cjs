const http = require('node:http')
const {randomBytes,createHash} = require('node:crypto')
const {WebSocketServer} = require('ws')
const rooms = new Map()
const codes=new Map(), attempts=new Map()
const proof=t=>createHash('sha256').update(t).digest('hex')
const roomKey=t=>proof('room:'+t).slice(0,24)
const roomCode=t=>String(100000+parseInt(proof('code:'+t).slice(0,12),16)%900000)
const GRACE=130000
function limited(addr,failed){
 const now=Date.now()
 let item=attempts.get(addr)
 if(!item||item.until<=now)attempts.set(addr,item={n:0,until:now+60000})
 if(failed)item.n++
 return item.n>20
}
setInterval(()=>{for(const [k,v] of attempts)if(v.until<=Date.now())attempts.delete(k)},60000).unref()
function register(key,s,code){
 const room={key,code,host:s,guests:new Map(),next:2}
 rooms.set(key,room)
 if(code)codes.set(code,room)
 return room
}
function restore(m,s){
 if(typeof m.ticket!=='string'||!/^[a-f0-9]{48}$/.test(m.ticket)||m.key!==roomKey(m.ticket)||
    !Array.isArray(m.users)||m.users.length>13||typeof m.nick!=='string'||m.nick.length>16)return
 const guests=new Map()
 for(const u of m.users){
  if(!u||!Number.isSafeInteger(u.id)||u.id<2||u.id>4294967294||guests.has(u.id)||
     typeof u.proof!=='string'||!/^[a-f0-9]{64}$/.test(u.proof)||typeof u.nick!=='string'||u.nick.length>16)return
  guests.set(u.id,{nick:u.nick,proof:u.proof,admitted:true,readyState:3})
 }
 let code=roomCode(m.ticket)
 if(codes.has(code))code=''
 const room=register(m.key,s,code)
 s.ticket=m.ticket;s.nick=m.nick;s.admitted=true
 for(const [id,g] of guests){
  room.guests.set(id,g);room.next=Math.max(room.next,id+1)
  g.expiry=setTimeout(()=>forget(room,id,g),GRACE)
 }
 return room
}
const server = http.createServer((req,res) => {
  const requestPath=req.url.split('?',1)[0]
  if(requestPath.startsWith('/updates/')) {
    const name=requestPath.slice(9)
    if(!['GET','HEAD'].includes(req.method) || !/^(latest[.]json|game-[1-9][0-9]{0,8}[.]zip|patch-[1-9][0-9]{0,8}-[1-9][0-9]{0,8}[.]bin)$/.test(name)) {
      res.writeHead(404);return res.end()
    }
    const manifest=name==='latest.json'
    const file=require('node:path').join(__dirname,'updates',name)
    const fs=require('node:fs')
    return fs.stat(file,(err,stat)=>{
      if(err || !stat.isFile()){res.writeHead(404);return res.end()}
      res.writeHead(200,{'Content-Length':stat.size,
        'Content-Type':manifest?'application/json; charset=utf-8':name.endsWith('.bin')?'application/octet-stream':'application/zip',
        'Cache-Control':manifest?'no-store':'public, max-age=86400, immutable',
        'X-Content-Type-Options':'nosniff'})
      if(req.method==='HEAD')return res.end()
      require('node:stream').pipeline(fs.createReadStream(file),res,()=>{})
    })
  }
  res.writeHead(['/','/health'].includes(req.url) ? 200 : 404, {'Content-Type':'text/plain'})
  res.end('River 11 relay online')
})
const wss = new WebSocketServer({server,path:'/river',maxPayload:131072,perMessageDeflate:false})
function send(s,data) {
  if (s?.readyState !== 1) return
  if (s.bufferedAmount > 524288) { s.cause='congestion'; return s.terminate() }
  s.send(JSON.stringify(data))
}
// A room invitation never grants ownership of an existing seat.
function forget(room,id,s) {
  if(rooms.get(room.key)!==room || (id===1?room.host:room.guests.get(id))!==s) return
  clearTimeout(s.expiry)
  if(id===1) {
    rooms.delete(room.key)
    if(room.code) codes.delete(room.code)
    for(const g of room.guests.values()) {
      clearTimeout(g.expiry)
      if(g.readyState===1) reject(g,'closed')
    }
  } else {
    room.guests.delete(id)
    send(room.host,{op:'leave',id})
  }
}
function reject(s,reason) {
  s.final=true
  send(s,{op:'error',reason})
  s.close?.(1008,reason)
}
wss.on('connection', (s,req) => {
  const addr=String(req.headers['x-forwarded-for']||req.socket.remoteAddress).split(',').pop().trim()
  if (wss.clients.size > 500) return s.terminate()
  let room, id, budget=60, audioBudget=150, lastChat=0
  s.missed=0
  s.on('error',()=>s.terminate())
  s.on('pong',()=>{s.missed=0})
  const timeout=setTimeout(()=>{if(!room) s.terminate()},15000)
  const refill=setInterval(()=>{audioBudget=150; budget=id===1?600:60},5000)
  s.on('close',code=>{
    clearTimeout(timeout)
    clearInterval(refill)
    if(!room || rooms.get(room.key)!==room || (id===1?room.host:room.guests.get(id))!==s) return
    const hold=s.ticket && s.admitted && !s.final && code!==4001
    console.log('disconnect',id===1?'host':'guest',code,hold?'holding':'left',s.cause||'socket')
    if(!hold) return forget(room,id,s)
    if(id===1) for(const g of room.guests.values()) send(g,{op:'host_wait'})
    s.expiry=setTimeout(()=>forget(room,id,s),GRACE)
  })
  s.on('message',(buf,binary)=>{
    if (s.readyState!==1) return
    if(binary) {
      if(!room || !s.voice || !s.admitted || buf.length!==640 || --audioBudget<0) return
      const frame=Buffer.allocUnsafe(644)
      frame.writeUInt32LE(id)
      buf.copy(frame,4)
      for(const dest of [room.host,...room.guests.values()]) {
        if(dest!==s && dest.admitted && dest.voice && dest.readyState===1 && dest.bufferedAmount<16384) dest.send(frame)
      }
      return
    }
    if(id!==1 && buf.length>(room?512:4096)) return reject(s,'size')
    if(--budget<0) return reject(s,'rate')
    let m
    try { m=JSON.parse(buf) } catch { return s.terminate() }
    if(!m || typeof m.op!=='string') return s.terminate()
    if(!room) {
      if(m.op==='resume') {
        const target=rooms.get(m.key)
        if(!target && m.recover===true){
          if(m.id!==1)return reject(s,'waiting')
          room=restore(m,s)
          if(!room)return reject(s,'expired')
          id=1;budget=600
          send(s,{op:'resumed',id,code:room.code,restored:true})
          send(s,{op:'roster',users:Array.from(room.guests,([id,g])=>({id,nick:g.nick,proof:g.proof}))})
          console.log('restored host',room.guests.size)
          return
        }
        const old=target && (m.id===1 ? target.host : target.guests.get(m.id))
        if(!old || old.final || !old.admitted || typeof m.ticket!=='string' || m.ticket.length!==48 || (old.ticket?m.ticket!==old.ticket:!old.proof||proof(m.ticket)!==old.proof)) return reject(s,'expired')
        clearTimeout(old.expiry)
        room=target
        id=m.id
        s.admitted=true
        s.nick=old.nick
        s.ticket=m.ticket;s.proof=old.proof
        s.lastView=old.lastView
        if(id===1) { room.host=s; budget=600 }
        else room.guests.set(id,s)
        old.terminate?.()
        send(s,{op:'resumed',id,code:room.code,waiting:room.host.readyState!==1})
        if(id===1) {
          send(s,{op:'roster',users:Array.from(room.guests,([id,g])=>({id,nick:g.nick,proof:g.proof}))})
          for(const g of room.guests.values()) send(g,{op:'host_back'})
        } else if(room.host.ticket) {
          send(room.host,{op:'sync',id})
        } else if(s.lastView) send(s,{op:'view',body:s.lastView})
        console.log('resumed',id===1?'host':'guest')
        return
      }
      if(m.resume===true) s.ticket=randomBytes(24).toString('hex')
      if(m.op==='create') {
        let code=''
        if(s.ticket&&m.recover===true){
          while(codes.has(roomCode(s.ticket)))s.ticket=randomBytes(24).toString('hex')
          code=roomCode(s.ticket)
        }
        const key=code?roomKey(s.ticket):randomBytes(12).toString('hex')
        budget=600;room=register(key,s,code)
        s.nick=typeof m.nick==='string' && [...m.nick.trim()].length<=8 ? m.nick.trim() : ''
        s.admitted=true
        id=1
        return send(s,{op:'created',key,code,ticket:s.ticket})
      }
      const short=typeof m.key==='string'&&/^[1-9][0-9]{5}$/.test(m.key)
      const target=short?codes.get(m.key):rooms.get(m.key)
      if(short&&limited(addr,!target))return reject(s,'rate')
      if(m.op!=='join'||!target || target.host.readyState!==1) return reject(s,'missing')
      if(target.guests.size>=13) return reject(s,'full')
      if(typeof m.nick!=='string'||!m.nick.trim()||[...m.nick].length>8||/[\x00-\x1f]/.test(m.nick)) return reject(s,'nick')
      s.nick=m.nick.trim()
      room=target
      id=room.next++
      room.guests.set(id,s)
      if(s.ticket)s.proof=proof(s.ticket)
      send(s,{op:'joined',id,key:room.key,code:room.code,ticket:s.ticket})
      return send(room.host,{op:'join',id,nick:s.nick,proof:s.proof})
    }
    if(m.op==='quit') { s.final=true; forget(room,id,s); return s.close(4001) }
    if(m.op==='pulse') return send(s,{op:'pulse',at:m.at})
    if(m.op==='chat') {
      if(!s.admitted || !s.nick || typeof m.text!=='string') return
      const text=m.text.trim()
      const now=Date.now()
      if(!text || [...text].length>100 || /[\x00-\x1f\x7f]/.test(text) || now-lastChat<250) return
      lastChat=now
      const msg={op:'chat',nick:s.nick,text,at:Math.floor(now/1000)}
      for(const dest of [room.host,...room.guests.values()]) {
        if(dest.admitted && dest.bufferedAmount<65536) send(dest,msg)
      }
      return
    }
    if(m.op==='voice' && s.admitted && !s.voice) {
      s.voice=true
      return send(s,{op:'voice'})
    }
    if(id===1) {
      const g=room.guests.get(m.id)
      if(!g) return
      if(m.op==='reject') return g.readyState===1?reject(g,'seat'):forget(room,m.id,g)
      if(m.op==='view' && typeof m.body==='string') { g.admitted=true; if(!s.ticket && g.ticket) g.lastView=m.body; send(g,{op:'view',body:m.body}) }
    } else if(m.op==='act' && Number.isSafeInteger(m.rev) && Number.isSafeInteger(m.total)
        && m.total>=0 && m.total<=100000000 && ['fold','call','raise','allin'].includes(m.move)) {
      send(room.host,{op:'act',id,rev:m.rev,move:m.move,total:m.total})
    }
  })
})
setInterval(()=>{
  for(const s of wss.clients) {
    if(s.missed>=3) { s.cause='heartbeat'; s.terminate() }
    else if(s.readyState===1) { s.missed++; s.ping() }
  }
},15000).unref()
server.listen(Number(process.env.PORT||10000),process.env.BIND_ADDRESS||'0.0.0.0',()=>console.log('River ready'))
