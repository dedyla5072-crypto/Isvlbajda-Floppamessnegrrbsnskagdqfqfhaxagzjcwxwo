const express = require('express'), http = require('http'), fs = require('fs'), crypto = require('crypto');
const { Server } = require('socket.io');
const { OAuth2Client } = require('google-auth-library');

const CID = process.env.GOOGLE_CLIENT_ID || '';
const gc = new OAuth2Client(CID);
const app = express(), srv = http.createServer(app);
const io = new Server(srv, { maxHttpBufferSize: 8e6 });

let db = { users: {}, chats: {}, sessions: {} };
try { db = JSON.parse(fs.readFileSync('db.json')); } catch {}
const save = () => fs.writeFile('db.json', JSON.stringify(db), () => {});
const id = () => crypto.randomBytes(6).toString('hex');
const pub = u => ({ id: u.id, nick: u.nick, avatar: u.avatar });

app.use(express.static('public'));
app.use(express.json());
app.get('/config', (q, r) => r.json({ clientId: CID }));

app.post('/auth', async (q, r) => {
  try {
    let p;
    if (q.body.credential) {
      const t = await gc.verifyIdToken({ idToken: q.body.credential, audience: CID });
      p = t.getPayload();
    } else if (!CID && q.body.guest) {
      p = { sub: 'guest' + id(), name: 'Гость-' + id().slice(0, 3) };
    } else return r.sendStatus(400);
    let u = Object.values(db.users).find(x => x.sub === p.sub);
    if (!u) {
      u = { id: id(), sub: p.sub, nick: (p.name || 'user').slice(0, 24), avatar: p.picture || '' };
      db.users[u.id] = u;
    }
    const token = id() + id();
    db.sessions[token] = u.id;
    save();
    r.json({ token });
  } catch (e) { r.sendStatus(401); }
});

const view = (c, uid) => {
  const other = c.type === 'dm' ? db.users[c.members.find(m => m !== uid) || uid] : null;
  return {
    id: c.id, type: c.type, owner: c.owner,
    title: other ? other.nick : c.title,
    avatar: other ? other.avatar : c.avatar || '',
    people: Object.fromEntries(c.members.map(m => [m, pub(db.users[m])])),
    messages: c.messages.slice(-200)
  };
};

io.use((s, n) => {
  const u = db.users[db.sessions[s.handshake.auth.token]];
  if (!u) return n(new Error('auth'));
  s.user = u; n();
});

io.on('connection', s => {
  const u = s.user;
  s.join('u:' + u.id);
  const mine = () => Object.values(db.chats).filter(c => c.members.includes(u.id));
  mine().forEach(c => s.join(c.id));
  const push = c => c.members.forEach(m => {
    io.in('u:' + m).socketsJoin(c.id);
    io.to('u:' + m).emit('chat', view(c, m));
  });
  s.emit('init', { me: u, chats: mine().map(c => view(c, u.id)) });

  s.on('profile', ({ nick, avatar }) => {
    if (nick && nick.trim()) u.nick = nick.trim().slice(0, 24);
    if (typeof avatar === 'string' && avatar.startsWith('data:image/') && avatar.length < 3e5) u.avatar = avatar;
    save();
    s.emit('me', u);
    mine().forEach(push);
    Object.values(db.chats).filter(c => c.type === 'dm' && c.members.includes(u.id)).forEach(push);
  });

  s.on('search', (q, cb) => {
    q = String(q || '').toLowerCase().trim();
    cb({
      users: Object.values(db.users).filter(x => x.id !== u.id && x.nick.toLowerCase().includes(q)).slice(0, 15).map(pub),
      channels: Object.values(db.chats).filter(c => c.type === 'channel' && !c.members.includes(u.id) && c.title.toLowerCase().includes(q)).slice(0, 15).map(c => ({ id: c.id, title: c.title }))
    });
  });

  s.on('dm', (uid, cb) => {
    if (!db.users[uid]) return;
    let c = Object.values(db.chats).find(c => c.type === 'dm' && c.members.includes(u.id) && c.members.includes(uid));
    if (!c) {
      c = { id: id(), type: 'dm', members: [...new Set([u.id, uid])], messages: [] };
      db.chats[c.id] = c; save(); push(c);
    }
    cb(c.id);
  });

  s.on('create', ({ type, title, members }, cb) => {
    if (!['group', 'channel'].includes(type) || !title || !title.trim()) return;
    const names = String(members || '').split(',').map(x => x.trim().toLowerCase()).filter(Boolean);
    const ids = Object.values(db.users).filter(x => names.includes(x.nick.toLowerCase())).map(x => x.id);
    const c = { id: id(), type, title: title.trim().slice(0, 40), owner: u.id, members: [...new Set([u.id, ...ids])], messages: [] };
    db.chats[c.id] = c; save(); push(c);
    cb(c.id);
  });

  s.on('join', cid => {
    const c = db.chats[cid];
    if (!c || c.type !== 'channel' || c.members.includes(u.id)) return;
    c.members.push(u.id); save(); push(c);
  });

  s.on('send', ({ chatId, text, image }) => {
    const c = db.chats[chatId];
    if (!c || !c.members.includes(u.id)) return;
    if (c.type === 'channel' && c.owner !== u.id) return;
    text = String(text || '').slice(0, 4000);
    image = typeof image === 'string' && image.startsWith('data:image/') ? image : '';
    if (!text.trim() && !image) return;
    const m = { id: id(), from: u.id, text, image, t: Date.now() };
    c.messages.push(m); save();
    io.to(c.id).emit('msg', { chatId: c.id, m });
  });
});

srv.listen(process.env.PORT || 3000, () => console.log('FloppaMessenger: http://localhost:' + (process.env.PORT || 3000)));
