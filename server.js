// 유튜브 음악방 서버: 방별 대기열 + 동기 재생 상태 + 실시간 채팅
const path = require('path');
const crypto = require('crypto');
const http = require('http');
const express = require('express');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const HOST_GRACE_MS = 30_000;      // 방장이 나간 뒤 넘겨주기까지 기다리는 시간
const EMPTY_ROOM_TTL_MS = 10 * 60_000;
const MAX_QUEUE = 200;
const MAX_CHAT_HISTORY = 100;
const VOTE_COOLDOWN_MS = 5 * 60_000; // 새 스킵 투표는 직전 투표 시작 후 5분 뒤부터

const app = express();
app.use(express.static(path.join(__dirname, 'public')));
app.get('/health', (_req, res) => res.send('ok'));
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: false } });

const rooms = new Map();
const uid = () => crypto.randomBytes(6).toString('hex');
const token = () => crypto.randomBytes(16).toString('hex');

function getRoom(id) {
  let r = rooms.get(id);
  if (!r) {
    r = {
      id, hostToken: null, hostSid: null, hostTimer: null, emptyTimer: null,
      queue: [], history: [], current: null, chat: [], users: new Map(),
      vote: null, lastVoteStart: 0,
    };
    rooms.set(id, r);
  }
  return r;
}

// ---------- 재생 상태 ----------
function position(r) {
  const c = r.current;
  if (!c) return 0;
  return c.paused ? c.offset : c.offset + (Date.now() - c.startedAt) / 1000;
}
function startItem(r, item, at = 0) {
  r.vote = null; // 곡이 바뀌면 진행 중이던 투표는 무효
  r.current = item ? { item, offset: at, startedAt: Date.now(), paused: false } : null;
}
function advance(r) {
  if (r.current) r.history.push(r.current.item);
  if (r.history.length > 50) r.history.shift();
  startItem(r, r.queue.shift() || null);
}
function publicState(r) {
  return {
    now: Date.now(),
    hostSid: r.hostSid,
    queue: r.queue,
    current: r.current && {
      item: r.current.item, paused: r.current.paused,
      position: position(r),
    },
    hasPrev: r.history.length > 0,
    vote: voteState(r),
    users: [...r.users.entries()].map(([sid, u]) => ({ sid, name: u.name })),
  };
}
// ---------- 스킵 투표 ----------
const votesNeeded = (r) => Math.floor(r.users.size / 2) + 1; // 과반
function checkVote(r) {
  const v = r.vote;
  if (!v || !r.current || v.itemId !== r.current.item.id) return false;
  for (const sid of v.voters) if (!r.users.has(sid)) v.voters.delete(sid);
  if (v.voters.size === 0) { r.vote = null; return false; }
  if (v.voters.size < votesNeeded(r)) return false;
  const title = r.current.item.title;
  sys(r, `스킵 투표 통과 (${v.voters.size}/${r.users.size}명) · 「${title}」 넘김`);
  advance(r);
  return true;
}
function voteState(r) {
  const v = r.vote && r.current && r.vote.itemId === r.current.item.id ? r.vote : null;
  return {
    active: !!v,
    voters: v ? [...v.voters] : [],
    need: votesNeeded(r),
    cooldownUntil: v ? 0 : r.lastVoteStart + VOTE_COOLDOWN_MS,
  };
}

const broadcast = (r) => io.to(r.id).emit('state', publicState(r));

function sys(r, text) {
  const m = { id: uid(), sys: true, text, ts: Date.now() };
  r.chat.push(m);
  if (r.chat.length > MAX_CHAT_HISTORY) r.chat.shift();
  io.to(r.id).emit('chat', m);
}

// ---------- 유튜브 ----------
function parseVideoId(input) {
  const s = String(input || '').trim();
  if (/^[\w-]{11}$/.test(s)) return s;
  let u;
  try { u = new URL(s.startsWith('http') ? s : 'https://' + s); } catch { return null; }
  const h = u.hostname.replace(/^(www|m|music)\./, '');
  if (h === 'youtu.be') return u.pathname.slice(1, 12) || null;
  if (h === 'youtube.com' || h === 'youtube-nocookie.com') {
    const v = u.searchParams.get('v');
    if (v && /^[\w-]{11}$/.test(v)) return v;
    const m = u.pathname.match(/^\/(shorts|embed|live|v)\/([\w-]{11})/);
    if (m) return m[2];
  }
  return null;
}
async function fetchTitle(vid) {
  try {
    const ctl = new AbortController();
    const t = setTimeout(() => ctl.abort(), 4000);
    const res = await fetch(
      `https://www.youtube.com/oembed?format=json&url=https://www.youtube.com/watch?v=${vid}`,
      { signal: ctl.signal });
    clearTimeout(t);
    if (!res.ok) return null;
    const j = await res.json();
    return { title: String(j.title || '').slice(0, 200), author: String(j.author_name || '').slice(0, 100) };
  } catch { return null; }
}

// ---------- 소켓 ----------
io.on('connection', (socket) => {
  let r = null;
  let me = null;
  const chatTimes = [];

  const isHost = () => r && r.hostSid === socket.id;
  const hostOnly = (fn) => (...args) => {
    if (!isHost()) return socket.emit('toast', '방장만 할 수 있어요');
    fn(...args);
    broadcast(r);
  };

  socket.on('join', ({ room, name, hostToken } = {}, ack) => {
    if (r) return;
    const roomId = String(room || 'lobby').toLowerCase().replace(/[^a-z0-9가-힣_-]/g, '').slice(0, 30) || 'lobby';
    name = String(name || '').trim().slice(0, 20) || '손님' + Math.floor(Math.random() * 1000);
    r = getRoom(roomId);
    clearTimeout(r.emptyTimer);
    me = { name };
    r.users.set(socket.id, me);
    socket.join(r.id);

    let myToken = null;
    if (!r.hostToken) {                       // 첫 입장자 = 방장
      r.hostToken = myToken = token();
      r.hostSid = socket.id;
    } else if (hostToken && hostToken === r.hostToken) { // 새로고침한 방장
      r.hostSid = socket.id;
      myToken = r.hostToken;
      clearTimeout(r.hostTimer);
    }
    if (typeof ack === 'function') ack({ sid: socket.id, room: r.id, hostToken: myToken, chat: r.chat });
    sys(r, `${name} 님이 들어왔어요${isHost() ? ' (방장)' : ''}`);
    checkVote(r);
    broadcast(r);
  });

  socket.on('chat', (text) => {
    if (!r) return;
    text = String(text || '').trim().slice(0, 300);
    if (!text) return;
    const now = Date.now();
    while (chatTimes.length && now - chatTimes[0] > 3000) chatTimes.shift();
    if (chatTimes.length >= 5) return socket.emit('toast', '채팅이 너무 빨라요');
    chatTimes.push(now);
    const m = { id: uid(), sid: socket.id, name: me.name, host: isHost(), text, ts: now };
    r.chat.push(m);
    if (r.chat.length > MAX_CHAT_HISTORY) r.chat.shift();
    io.to(r.id).emit('chat', m);
  });

  socket.on('add', async (url, ack) => {
    if (!r) return;
    const done = typeof ack === 'function' ? ack : () => {};
    const vid = parseVideoId(url);
    if (!vid) return done({ error: '유튜브 링크를 못 알아봤어요' });
    if (r.queue.length >= MAX_QUEUE) return done({ error: '대기열이 꽉 찼어요' });
    const meta = await fetchTitle(vid);
    if (!r) return;
    const item = {
      id: uid(), vid,
      title: meta?.title || `유튜브 영상 (${vid})`,
      author: meta?.author || '',
      by: me.name,
    };
    if (!r.current) startItem(r, item);
    else r.queue.push(item);
    done({ ok: true });
    sys(r, `${me.name} 님이 「${item.title}」 신청`);
    broadcast(r);
  });

  // 곡 끝 신호: 누가 보내든 현재 곡 id가 맞을 때 한 번만 넘김
  socket.on('ended', (itemId) => {
    if (!r || !r.current || r.current.item.id !== itemId) return;
    if (position(r) < 3) return;
    advance(r);
    broadcast(r);
  });
  // 재생 불가 영상(삭제/퍼가기 금지)은 방장 화면 기준으로 건너뜀
  socket.on('unplayable', (itemId) => {
    if (!r || !isHost() || !r.current || r.current.item.id !== itemId) return;
    sys(r, `「${r.current.item.title}」 재생할 수 없는 영상이라 넘겼어요`);
    advance(r);
    broadcast(r);
  });

  // 누구나: 투표 시작 / 찬성 / 찬성 취소
  socket.on('voteSkip', () => {
    if (!r || !r.current) return;
    const id = r.current.item.id;
    if (r.vote && r.vote.itemId === id) {
      const v = r.vote;
      if (v.voters.has(socket.id)) {
        v.voters.delete(socket.id);
        if (v.voters.size === 0) r.vote = null;
      } else {
        v.voters.add(socket.id);
      }
    } else {
      const wait = r.lastVoteStart + VOTE_COOLDOWN_MS - Date.now();
      if (wait > 0) { const sec = Math.ceil(wait / 1000); return socket.emit('toast', `새 투표는 ${Math.floor(sec / 60)}분 ${sec % 60}초 뒤에 열 수 있어요`); }
      r.vote = { itemId: id, voters: new Set([socket.id]) };
      r.lastVoteStart = Date.now();
      sys(r, `${me.name} 님이 스킵 투표를 열었어요 (과반 ${votesNeeded(r)}명 필요)`);
    }
    checkVote(r);
    broadcast(r);
  });

  socket.on('play', hostOnly(() => {
    const c = r.current;
    if (!c) { if (r.queue.length) startItem(r, r.queue.shift()); return; }
    if (c.paused) { c.startedAt = Date.now(); c.paused = false; }
  }));
  socket.on('pause', hostOnly(() => {
    const c = r.current;
    if (c && !c.paused) { c.offset = position(r); c.paused = true; }
  }));
  socket.on('seek', hostOnly((sec) => {
    const c = r.current;
    sec = Math.max(0, Number(sec) || 0);
    if (!c) return;
    c.offset = sec;
    c.startedAt = Date.now();
  }));
  socket.on('skip', hostOnly(() => advance(r)));
  socket.on('prev', hostOnly(() => {
    const last = r.history.pop();
    if (!last) return;
    if (r.current) r.queue.unshift(r.current.item);
    startItem(r, last);
  }));
  socket.on('playNow', hostOnly((id) => {
    const i = r.queue.findIndex((q) => q.id === id);
    if (i < 0) return;
    const [item] = r.queue.splice(i, 1);
    if (r.current) r.history.push(r.current.item);
    startItem(r, item);
  }));
  socket.on('move', hostOnly(({ id, to } = {}) => {
    const i = r.queue.findIndex((q) => q.id === id);
    if (i < 0) return;
    const [item] = r.queue.splice(i, 1);
    to = Math.max(0, Math.min(r.queue.length, Number(to) | 0));
    r.queue.splice(to, 0, item);
  }));
  socket.on('remove', hostOnly((id) => {
    r.queue = r.queue.filter((q) => q.id !== id);
  }));
  socket.on('shuffle', hostOnly(() => {
    for (let i = r.queue.length - 1; i > 0; i--) {
      const j = Math.floor(Math.random() * (i + 1));
      [r.queue[i], r.queue[j]] = [r.queue[j], r.queue[i]];
    }
  }));
  socket.on('clear', hostOnly(() => { r.queue = []; }));
  socket.on('transferHost', hostOnly((sid) => {
    const target = r.users.get(sid);
    if (!target || sid === socket.id) return;
    r.hostToken = token();
    r.hostSid = sid;
    io.to(sid).emit('hostToken', r.hostToken);
    socket.emit('hostToken', null);
    sys(r, `${target.name} 님이 새 방장이 됐어요`);
  }));

  socket.on('sync', (ack) => {
    if (r && typeof ack === 'function') ack(publicState(r));
  });

  socket.on('disconnect', () => {
    if (!r) return;
    r.users.delete(socket.id);
    sys(r, `${me.name} 님이 나갔어요`);
    checkVote(r); // 나간 사람 표는 빠지고, 인원이 줄어 과반이 되면 바로 넘김
    if (r.hostSid === socket.id) {
      r.hostSid = null;
      const room = r;
      room.hostTimer = setTimeout(() => {
        if (room.hostSid) return;
        const next = room.users.keys().next().value;
        if (!next) return;
        room.hostToken = token();
        room.hostSid = next;
        io.to(next).emit('hostToken', room.hostToken);
        sys(room, `${room.users.get(next).name} 님이 방장을 넘겨받았어요`);
        broadcast(room);
      }, HOST_GRACE_MS);
    }
    if (r.users.size === 0) {
      const room = r;
      room.emptyTimer = setTimeout(() => {
        if (room.users.size === 0) { clearTimeout(room.hostTimer); rooms.delete(room.id); }
      }, EMPTY_ROOM_TTL_MS);
    }
    broadcast(r);
  });
});

if (require.main === module) {
  server.listen(PORT, () => console.log(`음악방 서버 실행 중: http://localhost:${PORT}`));
}
module.exports = { server, parseVideoId };
