const { WebSocketServer } = require("ws");
const { v4: uuid } = require("uuid");
const http = require("http");
const fs = require("fs");
const path = require("path");

const PORT = process.env.PORT || 3000;
const ROUND_DURATION = 30;
const K_FACTOR = 32;

const players = new Map();
const queue = [];
const activeGames = new Map();

function expectedScore(rA, rB) { return 1 / (1 + Math.pow(10, (rB - rA) / 400)); }
function updateElo(wElo, lElo) {
  const eW = expectedScore(wElo, lElo), eL = expectedScore(lElo, wElo);
  return { winner: Math.round(wElo + K_FACTOR * (1 - eW)), loser: Math.round(lElo + K_FACTOR * (0 - eL)) };
}

const server = http.createServer((req, res) => {
  let fp = req.url === "/" ? "/index.html" : req.url;
  fp = path.join(__dirname, "public", fp);
  const ext = path.extname(fp);
  const types = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".png": "image/png", ".wav": "audio/wav", ".mp3": "audio/mpeg" };
  fs.readFile(fp, (err, data) => {
    if (err) { res.writeHead(404); res.end("Not found"); return; }
    res.writeHead(200, { "Content-Type": types[ext] || "application/octet-stream" }); res.end(data);
  });
});

const wss = new WebSocketServer({ server });
wss.on("connection", (ws) => {
  const playerId = uuid();
  players.set(playerId, { ws, name: "Player", elo: 1000, xp: 0, bestScore: 0 });
  send(ws, { type: "welcome", playerId });
  ws.on("message", (raw) => { let msg; try { msg = JSON.parse(raw); } catch { return; } handleMessage(playerId, msg); });
  ws.on("close", () => {
    const qi = queue.indexOf(playerId); if (qi !== -1) queue.splice(qi, 1);
    for (const [gameId, game] of activeGames) {
      if (game.players.includes(playerId)) { const otherId = game.players.find(p => p !== playerId); endGame(gameId, otherId, playerId, true); break; }
    }
    players.delete(playerId);
  });
});

function handleMessage(playerId, msg) {
  const player = players.get(playerId); if (!player) return;
  switch (msg.type) {
    case "set_name": player.name = (msg.name || "Player").slice(0, 16); send(player.ws, { type: "name_set", name: player.name }); break;
    case "join_queue": if (!queue.includes(playerId)) { queue.push(playerId); send(player.ws, { type: "queued" }); tryMatch(); } break;
    case "leave_queue": { const qi = queue.indexOf(playerId); if (qi !== -1) queue.splice(qi, 1); send(player.ws, { type: "left_queue" }); break; }
    case "tap": handleTap(playerId, msg.gameId); break;
    case "get_leaderboard": sendLeaderboard(player.ws); break;
    case "get_stats": send(player.ws, { type: "stats", elo: player.elo, xp: player.xp, bestScore: player.bestScore, name: player.name }); break;
  }
}

function tryMatch() {
  while (queue.length >= 2) {
    const id1 = queue.shift(), id2 = queue.shift();
    const p1 = players.get(id1), p2 = players.get(id2);
    if (!p1 || p1.ws.readyState !== 1) { if (p2) queue.unshift(id2); continue; }
    if (!p2 || p2.ws.readyState !== 1) { if (p1) queue.unshift(id1); continue; }
    startGame(id1, id2);
  }
}

function startGame(id1, id2) {
  const gameId = uuid(), p1 = players.get(id1), p2 = players.get(id2);
  const game = { id: gameId, players: [id1, id2], scores: { [id1]: 0, [id2]: 0 }, startTime: null, duration: ROUND_DURATION, timer: null, started: false };
  activeGames.set(gameId, game);
  const matchInfo = { type: "match_found", gameId, opponent: null, countdown: 3, duration: ROUND_DURATION };
  send(p1.ws, { ...matchInfo, opponent: p2.name, opponentElo: p2.elo });
  send(p2.ws, { ...matchInfo, opponent: p1.name, opponentElo: p1.elo });
  setTimeout(() => {
    if (!activeGames.has(gameId)) return;
    game.started = true; game.startTime = Date.now();
    send(p1.ws, { type: "game_start", gameId }); send(p2.ws, { type: "game_start", gameId });
    game.timer = setTimeout(() => finishGame(gameId), ROUND_DURATION * 1000);
  }, 3000);
}

function handleTap(playerId, gameId) {
  const game = activeGames.get(gameId);
  if (!game || !game.started || !game.players.includes(playerId)) return;
  game.scores[playerId]++;
  const [id1, id2] = game.players, p1 = players.get(id1), p2 = players.get(id2);
  const remaining = Math.max(0, game.duration - (Date.now() - game.startTime) / 1000);
  const scoreUpdate = { type: "score_update", gameId, scores: { you: 0, opponent: 0 }, timeLeft: Math.ceil(remaining) };
  if (p1 && p1.ws.readyState === 1) send(p1.ws, { ...scoreUpdate, scores: { you: game.scores[id1], opponent: game.scores[id2] } });
  if (p2 && p2.ws.readyState === 1) send(p2.ws, { ...scoreUpdate, scores: { you: game.scores[id2], opponent: game.scores[id1] } });
}

function finishGame(gameId) {
  const game = activeGames.get(gameId); if (!game) return;
  const [id1, id2] = game.players, s1 = game.scores[id1], s2 = game.scores[id2];
  let winnerId, loserId;
  if (s1 > s2) { winnerId = id1; loserId = id2; } else if (s2 > s1) { winnerId = id2; loserId = id1; } else { winnerId = null; loserId = null; }
  endGame(gameId, winnerId, loserId, false);
}

function endGame(gameId, winnerId, loserId, forfeited) {
  const game = activeGames.get(gameId); if (!game) return;
  if (game.timer) clearTimeout(game.timer);
  const [id1, id2] = game.players;
  const oldElos = {};
  for (const pid of [id1, id2]) { const p = players.get(pid); if (p) oldElos[pid] = p.elo; }
  if (winnerId && loserId) {
    const w = players.get(winnerId), l = players.get(loserId);
    if (w && l) { const ne = updateElo(w.elo, l.elo); w.elo = ne.winner; l.elo = Math.max(0, ne.loser); w.xp = Math.max(0, w.xp + 25); l.xp = Math.max(0, l.xp - 10); }
  }
  for (const pid of [id1, id2]) { const p = players.get(pid); if (p && game.scores[pid] > p.bestScore) p.bestScore = game.scores[pid]; }
  for (const pid of [id1, id2]) {
    const p = players.get(pid); if (!p || p.ws.readyState !== 1) continue;
    const oppId = pid === id1 ? id2 : id1, isWinner = pid === winnerId, isDraw = !winnerId;
    send(p.ws, { type: "game_over", gameId, result: forfeited && isWinner ? "opponent_disconnected" : isDraw ? "draw" : isWinner ? "win" : "lose", yourScore: game.scores[pid], opponentScore: game.scores[oppId], eloChange: p.elo - (oldElos[pid] || 1000), newElo: p.elo, newXp: p.xp, bestScore: p.bestScore });
  }
  activeGames.delete(gameId);
}

function sendLeaderboard(ws) {
  const lb = [...players.values()].filter(p => p.name).map(p => ({ name: p.name, xp: p.xp, elo: p.elo, bestScore: p.bestScore })).sort((a, b) => b.xp - a.xp).slice(0, 50);
  send(ws, { type: "leaderboard", entries: lb });
}

function send(ws, data) { if (ws.readyState === 1) ws.send(JSON.stringify(data)); }

server.listen(PORT, () => { console.log(`ONE BUTTON server running on http://localhost:${PORT}`); });
