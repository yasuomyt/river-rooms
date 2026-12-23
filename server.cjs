const http = require('node:http')
const {randomBytes} = require('node:crypto')
const {WebSocketServer} = require('ws')
const rooms = new Map()
const server = http.createServer((req,res) => {
  res.writeHead(['/','/health'].includes(req.url) ? 200 : 404, {'Content-Type':'text/plain'})
  res.end('River 11 relay online')
})
const wss = new WebSocketServer({server,path:'/river',maxPayload:131072,perMessageDeflate:false})
function send(s,data) {
  if (s?.readyState !== 1) return
  if (s.bufferedAmount > 524288) return s.terminate()
  s.send(JSON.stringify(data))
}
function reject(s,reason) {
  send(s,{op:'error',reason})
  s.close(1008)
}
wss.on('connection', s => {
  if (wss.clients.size > 500) return s.terminate()
  let room, id, budget=60, audioBudget=150, lastChat=0
  s.missed=0
  s.on('error',()=>s.terminate())
  s.on('pong',()=>{s.missed=0})
  const timeout=setTimeout(()=>{if(!room) s.terminate()},15000)
  const refill=setInterval(()=>{audioBudget=150; budget=id===1?600:60},5000)
  s.on('close',()=>{
    clearTimeout(timeout)
    clearInterval(refill)
    if(!room) return
    if(id===1) {
      rooms.delete(room.key)
      for(const g of room.guests.values()) reject(g,'closed')
    } else {
      room.guests.delete(id)
      send(room.host,{op:'leave',id})
    }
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
    if(--budget<0 || (id!==1 && buf.length>512)) return s.terminate()
    let m
    try { m=JSON.parse(buf) } catch { return s.terminate() }
    if(!m || typeof m.op!=='string') return s.terminate()
    if(!room) {
      if(m.op==='create') {
        const key=randomBytes(12).toString('hex')
        budget=600; room={key,host:s,guests:new Map(),next:2}
        rooms.set(key,room)
        s.nick=typeof m.nick==='string' && [...m.nick.trim()].length<=8 ? m.nick.trim() : ''
        s.admitted=true
        id=1
        return send(s,{op:'created',key})
      }
      const target=rooms.get(m.key)
      if(m.op!=='join'||!target || target.host.readyState!==1) return reject(s,'missing')
      if(target.guests.size>=13) return reject(s,'full')
      if(typeof m.nick!=='string'||!m.nick.trim()||[...m.nick].length>8||/[\x00-\x1f]/.test(m.nick)) return reject(s,'nick')
      s.nick=m.nick.trim()
      room=target
      id=room.next++
      room.guests.set(id,s)
      send(s,{op:'joined',id})
      return send(room.host,{op:'join',id,nick:m.nick.trim()})
    }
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
      if(m.op==='reject') return reject(g,'seat')
      if(m.op==='view' && typeof m.body==='string') { g.admitted=true; send(g,{op:'view',body:m.body}) }
    } else if(m.op==='act' && Number.isSafeInteger(m.rev) && Number.isSafeInteger(m.total)
        && m.total>=0 && m.total<=100000000 && ['fold','call','raise','allin'].includes(m.move)) {
      send(room.host,{op:'act',id,rev:m.rev,move:m.move,total:m.total})
    }
  })
})
setInterval(()=>{
  for(const s of wss.clients) {
    if(s.missed>=3) s.terminate()
    else if(s.readyState===1) { s.missed++; s.ping() }
  }
},15000).unref()
server.listen(Number(process.env.PORT||10000),process.env.BIND_ADDRESS||'0.0.0.0',()=>console.log('River ready'))
