/**
 * Motor de ligações — CRM Consórcio
 *
 * Cada vendedor conecta o PRÓPRIO WhatsApp lendo um QR Code dentro do CRM (igual "Aparelhos conectados").
 * O motor faz a chamada de voz por esse WhatsApp e troca o áudio com a aba do CRM por WebSocket:
 *   aba → motor : microfone do vendedor (PCM Float32 mono 16 kHz, binário)
 *   motor → aba : voz do cliente        (PCM Float32 mono 16 kHz, binário)
 * A aba do CRM é quem transcreve (coach ao vivo), grava em estéreo e manda para o Supabase,
 * usando o login do próprio vendedor — o motor não guarda áudio nem tem chave do banco.
 *
 * Protocolo (JSON em texto):
 *   aba → motor : {tipo:'login', token} · {tipo:'token', token} (login renovado) · {tipo:'estado'} · {tipo:'conectar'} · {tipo:'desconectar'}
 *                 {tipo:'ligar', numero} · {tipo:'desligar'} · {tipo:'bipe'} · {tipo:'mudo', valor}
 *   motor → aba : {tipo:'estado', whatsapp, numero, chamada} · {tipo:'qr', imagem} · {tipo:'log', linha}
 *                 {tipo:'chamada', status:'chamando'|'tocando'|'atendeu'|'encerrou', motivo?} · {tipo:'erro', mensagem}
 *
 * Nuvem (Render grátis): o disco some a cada reinício, então a sessão do WhatsApp de cada vendedor é copiada para
 * a tabela motor_sessoes do Supabase com o login DO PRÓPRIO vendedor (RLS: cada um só vê a sua). Ao reiniciar,
 * o motor restaura a sessão quando o vendedor abre o CRM, sem ler o QR de novo. Também se "cutuca" a cada 10 min
 * para o Render não pôr o serviço para dormir.
 *
 * ATENÇÃO: usa o WhatsApp Web de forma não oficial (Baileys + baileys-caller). O WhatsApp pode bloquear o número.
 */
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { WebSocketServer } from 'ws';
import QRCode from 'qrcode';
import pino from 'pino';
import makeWASocket, { useMultiFileAuthState, DisconnectReason, Browsers, fetchLatestBaileysVersion } from '@whiskeysockets/baileys';
import { VoipClient } from 'baileys-caller';

// ---------- configuração (.env simples, sem dependência) ----------
try {
  for (const l of fs.readFileSync(new URL('./.env', import.meta.url), 'utf8').split(/\r?\n/)) {
    const m = l.match(/^\s*([A-Z_]+)\s*=\s*(.*)\s*$/);
    if (m && !process.env[m[1]]) process.env[m[1]] = m[2];
  }
} catch { /* sem .env: usa as variáveis do sistema */ }
const PORTA = Number(process.env.PORT || process.env.PORTA || 8787); // PORT = Render
const SUPABASE_URL = (process.env.SUPABASE_URL || '').replace(/\/$/, '');
const ANON = process.env.SUPABASE_ANON_KEY || '';
const ORIGENS = (process.env.ORIGENS || '').split(',').map((s) => s.trim()).filter(Boolean);
const PASTA = path.resolve(process.env.PASTA_SESSOES || './sessoes');
if (!SUPABASE_URL || !ANON) { console.error('Configure SUPABASE_URL e SUPABASE_ANON_KEY no arquivo .env'); process.exit(1); }
fs.mkdirSync(PASTA, { recursive: true });
const silencioso = pino({ level: 'silent' });

// ---------- cópia da sessão no Supabase (tabela motor_sessoes, RLS do próprio vendedor) ----------
const cab = (token, extra = {}) => ({ apikey: ANON, Authorization: 'Bearer ' + token, 'content-type': 'application/json', ...extra });
function lerPasta(dir, base = dir, o = {}) {
  if (!fs.existsSync(dir)) return o;
  for (const n of fs.readdirSync(dir)) {
    const p = path.join(dir, n), st = fs.statSync(p);
    if (st.isDirectory()) lerPasta(p, base, o); else o[path.relative(base, p).split(path.sep).join('/')] = fs.readFileSync(p).toString('base64');
  }
  return o;
}
function gravarPasta(dir, arquivos) {
  fs.mkdirSync(dir, { recursive: true });
  for (const [rel, b64] of Object.entries(arquivos || {})) {
    if (rel.includes('..')) continue;
    const p = path.join(dir, rel); fs.mkdirSync(path.dirname(p), { recursive: true });
    fs.writeFileSync(p, Buffer.from(String(b64), 'base64'));
  }
}
async function salvarNuvem(s) {
  if (!s.token || !fs.existsSync(path.join(s.dir, 'creds.json'))) return;
  const arquivos = lerPasta(s.dir), json = JSON.stringify(arquivos);
  if (json === s.ultimoSalvo) return;
  const r = await fetch(SUPABASE_URL + '/rest/v1/motor_sessoes?on_conflict=usuario_id', {
    method: 'POST', headers: cab(s.token, { Prefer: 'resolution=merge-duplicates,return=minimal' }),
    body: JSON.stringify({ usuario_id: s.id, arquivos, atualizado_em: new Date().toISOString() })
  }).catch(() => null);
  if (r?.ok) s.ultimoSalvo = json; else console.error('Não salvou a sessão de', s.id, r?.status);
}
async function restaurarNuvem(s) {
  if (!s.token) return false;
  const r = await fetch(`${SUPABASE_URL}/rest/v1/motor_sessoes?select=arquivos&usuario_id=eq.${s.id}`, { headers: cab(s.token) }).catch(() => null);
  const lin = r?.ok ? (await r.json())[0] : null;
  if (!lin?.arquivos?.['creds.json']) return false;
  gravarPasta(s.dir, lin.arquivos); s.ultimoSalvo = JSON.stringify(lin.arquivos);
  return true;
}
async function apagarNuvem(s) {
  if (!s.token) return;
  await fetch(`${SUPABASE_URL}/rest/v1/motor_sessoes?usuario_id=eq.${s.id}`, { method: 'DELETE', headers: cab(s.token) }).catch(() => null);
  s.ultimoSalvo = null;
}

const hora = () => new Date().toLocaleTimeString('pt-BR', { timeZone: 'America/Sao_Paulo' });

// ---------- login: confere o token do Supabase do vendedor ----------
async function quemE(token) {
  const r = await fetch(SUPABASE_URL + '/auth/v1/user', { headers: { apikey: ANON, Authorization: 'Bearer ' + token } });
  if (!r.ok) return null;
  const u = await r.json();
  // o próprio RLS decide: se o vendedor não está ativo, a consulta volta vazia
  const q = await fetch(`${SUPABASE_URL}/rest/v1/usuarios?select=id,nome,ativo,empresa_id&id=eq.${u.id}`, { headers: { apikey: ANON, Authorization: 'Bearer ' + token } });
  const lin = q.ok ? (await q.json())[0] : null;
  if (!lin || lin.ativo === false) return null;
  return { id: u.id, nome: lin.nome, empresa: lin.empresa_id };
}

// ---------- uma sessão de WhatsApp por vendedor ----------
class Sessao {
  constructor(id) {
    this.id = id;
    this.dir = path.join(PASTA, id.replace(/[^a-z0-9-]/gi, ''));
    this.abas = new Set();          // abas do CRM deste vendedor
    this.dona = null;               // aba que está na ligação (recebe o áudio)
    this.whatsapp = 'desconectado'; // desconectado | qr | conectando | conectado
    this.numero = null;
    this.qr = null;
    this.sock = null;
    this.voip = null;
    this.chamada = null;
    this.statusChamada = null;
    this.enviado = 0; this.pico = 0;
    this.logs = [];
    this.token = null;              // login mais recente do vendedor (para gravar a sessão no Supabase)
    this.ultimoSalvo = null;
    this.timerSalvar = null;
  }

  /** grava a sessão no Supabase alguns segundos depois de mudar (junta várias mudanças numa gravação) */
  agendarSalvar() { clearTimeout(this.timerSalvar); this.timerSalvar = setTimeout(() => salvarNuvem(this).catch(() => {}), 15000); }   // junta as mudanças (menos memória)

  /** chamado a cada login de uma aba: se o motor reiniciou, traz a sessão do Supabase e reconecta sozinho */
  async aoEntrar(token) {
    this.token = token;
    // já conectado, conectando ou com reconexão marcada: não abre outra conexão (duas conexões com a mesma sessão derrubam uma à outra)
    if (this.sock || this.iniciando || this.timerReconectar) { if (this.sock) this.agendarSalvar(); return; }
    if (this.temSessaoSalva() || await restaurarNuvem(this)) {
      if (this.sock || this.iniciando || this.timerReconectar) return;
      this.log('Sessão do WhatsApp recuperada, reconectando…'); await this.iniciar();
    }
  }

  log(t) { const linha = `${hora()} · ${t}`; this.logs.unshift(linha); this.logs.length = Math.min(this.logs.length, 60); this.mandar({ tipo: 'log', linha }); }
  mandar(m) { const s = JSON.stringify(m); for (const a of this.abas) if (a.readyState === 1) a.send(s); }
  estado() { return { tipo: 'estado', whatsapp: this.whatsapp, numero: this.numero, chamada: this.statusChamada, logs: this.logs.slice(0, 20) }; }
  temSessaoSalva() { return fs.existsSync(path.join(this.dir, 'creds.json')); }

  iniciar() {
    if (this.sock) return Promise.resolve();
    if (this.iniciando) return this.iniciando;
    clearTimeout(this.timerReconectar); this.timerReconectar = null;
    this.iniciando = this.abrir().finally(() => { this.iniciando = null; });
    return this.iniciando;
  }

  /** reconecta uma vez só, com espera crescente (evita o loop de "conexão caiu") */
  reconectar(ms) {
    if (this.timerReconectar || this.sock || this.iniciando) return;
    this.timerReconectar = setTimeout(() => { this.timerReconectar = null; this.iniciar().catch((e) => this.log('Erro ao reconectar: ' + e.message)); }, ms);
  }

  async abrir() {
    this.whatsapp = 'conectando'; this.mandar(this.estado());
    const { state, saveCreds } = await useMultiFileAuthState(this.dir);
    const { version } = await fetchLatestBaileysVersion().catch(() => ({ version: undefined }));
    // Memória (Render grátis = 512 MB): o motor só faz chamadas, então NÃO baixa histórico, mensagens nem prévias de link.
    // Sem isso, ao ler o QR o WhatsApp manda o histórico do celular e o processo estoura a memória.
    const sock = makeWASocket({
      auth: state, version, logger: silencioso, browser: Browsers.windows('CRM Consórcio'),
      markOnlineOnConnect: false, syncFullHistory: false, shouldSyncHistoryMessage: () => false,
      generateHighQualityLinkPreview: false, emitOwnEvents: false, fireInitQueries: false,
      getMessage: async () => undefined
    });
    this.sock = sock;
    sock.ev.on('creds.update', async () => { await saveCreds(); this.agendarSalvar(); });
    sock.ev.on('connection.update', async (u) => {
      if (this.sock !== sock) return;   // eventos de uma conexão antiga: ignora
      if (u.qr) {
        this.whatsapp = 'qr';
        this.qr = await QRCode.toDataURL(u.qr, { margin: 1, width: 320 });
        this.mandar({ tipo: 'qr', imagem: this.qr }); this.mandar(this.estado());
        this.log('QR Code pronto: leia no WhatsApp do celular');
      }
      if (u.connection === 'open') {
        this.whatsapp = 'conectado'; this.qr = null; this.falhas = 0;
        this.numero = (sock.user?.id || '').split(':')[0].split('@')[0] || null;
        this.log('Número conectado' + (this.numero ? ' (+' + this.numero + ')' : ''));
        // O motor de voz (WASM do WhatsApp + threads) é pesado: só liga na hora da chamada e sai depois (cabe nos 512 MB).
        this.mandar(this.estado());
        this.agendarSalvar();
      }
      if (u.connection === 'close') {
        const cod = u.lastDisconnect?.error?.output?.statusCode;
        try { this.voip?.detach(); } catch { /* */ }
        this.voip = null; this.sock = null;
        if (cod === DisconnectReason.loggedOut) {
          fs.rmSync(this.dir, { recursive: true, force: true });
          await apagarNuvem(this);
          this.whatsapp = 'desconectado'; this.numero = null;
          this.log('O WhatsApp desconectou este aparelho. Conecte de novo pelo QR Code.');
          this.mandar(this.estado());
        } else {
          this.whatsapp = 'conectando'; this.mandar(this.estado());
          this.falhas = (this.falhas || 0) + 1;
          const espera = Math.min(60000, 3000 * 2 ** Math.min(this.falhas - 1, 4));   // 3 s, 6 s, 12 s… até 1 min
          this.log(`Conexão caiu (código ${cod ?? '?'}), reconectando em ${Math.round(espera / 1000)} s…`);
          console.log('[whatsapp] conexão caiu', this.id, cod, u.lastDisconnect?.error?.message);
          this.reconectar(espera);
        }
      }
    });
  }

  async desconectar() {
    await this.desligar();
    try { await this.sock?.logout(); } catch { /* */ }
    try { this.voip?.detach(); } catch { /* */ }
    clearTimeout(this.timerReconectar); this.timerReconectar = null;
    this.sock = null; this.voip = null;
    fs.rmSync(this.dir, { recursive: true, force: true });
    await apagarNuvem(this);
    this.whatsapp = 'desconectado'; this.numero = null; this.qr = null;
    this.log('WhatsApp desconectado do CRM');
    this.mandar(this.estado());
  }

  async ligar(numero, aba) {
    const d = String(numero || '').replace(/\D/g, '');
    if (d.length < 12) throw new Error('Número inválido. Use DDI + DDD + número, ex.: 5512997652312');
    if (this.whatsapp !== 'conectado' || !this.sock) throw new Error('Conecte o WhatsApp antes de ligar.');
    if (this.chamada || this.ligando) throw new Error('Já existe uma ligação em andamento.');
    this.ligando = true;
    clearTimeout(this.timerVoz);
    if (!this.voip) {
      try {
        memoria('antes do motor de voz');
        this.voip = new VoipClient({ authDir: this.dir });
        await this.voip.attach(this.sock);
        memoria('motor de voz pronto');
      } catch (e) { this.voip = null; this.ligando = false; throw new Error('Motor de voz falhou: ' + (e?.message || e)); }
    }
    this.dona = aba; this.enviado = 0; this.pico = 0;
    this.status('chamando'); this.log('Chamada chamando +' + d);
    let call;
    try { call = await this.voip.call(d, { audioSource: 'stream' }); } finally { this.ligando = false; }
    this.chamada = call;
    call.on('ringing', () => { this.status('tocando'); this.log('Chamada tocando'); });
    call.on('connected', () => { this.status('atendeu'); this.log('Chamada atendeu, conectando o áudio'); });
    call.on('audio', (pcm) => {
      const a = this.dona;
      if (a?.readyState === 1) a.send(Buffer.from(pcm.buffer, pcm.byteOffset, pcm.byteLength), { binary: true });
    });
    call.on('error', (e) => this.log('Erro na chamada: ' + (e?.message || e)));
    call.on('ended', (motivo) => {
      this.log(`Microfone nesta aba: ${Math.round(this.enviado / 16000)} s enviados, pico ${Math.round(this.pico * 100)}%`);
      this.log('Chamada encerrada (' + (motivo || 'hangup') + ')');
      this.chamada = null; this.dona = null;
      this.status('encerrou', motivo || 'hangup');
      this.statusChamada = null; this.mandar(this.estado());
      memoria('fim da chamada');
      // solta o motor de voz 2 min depois (se não vier outra ligação), para devolver a memória
      clearTimeout(this.timerVoz);
      this.timerVoz = setTimeout(() => { if (!this.chamada && !this.ligando) { try { this.voip?.detach(); } catch { /* */ } this.voip = null; memoria('motor de voz liberado'); } }, 120000);
    });
  }

  async desligar() { if (this.chamada) { try { await this.chamada.end(); } catch { /* */ } } }

  status(s, motivo) { this.statusChamada = s; this.mandar({ tipo: 'chamada', status: s, motivo }); }

  microfone(buf) {
    if (!this.chamada) return;
    const pcm = new Float32Array(buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength - (buf.byteLength % 4)));
    this.enviado += pcm.length;
    for (let i = 0; i < pcm.length; i += 8) { const v = Math.abs(pcm[i]); if (v > this.pico) this.pico = v; }
    try { this.chamada.pushAudio(pcm); } catch { /* */ }
  }

  bipe() {
    if (!this.chamada) throw new Error('Sem ligação para mandar o bipe.');
    const n = 16000 * 0.4, t = new Float32Array(n);
    for (let i = 0; i < n; i++) t[i] = 0.4 * Math.sin(2 * Math.PI * 1000 * i / 16000);
    this.chamada.pushAudio(t);
    this.log('Bipe de teste enviado para o outro lado');
  }
}
const sessoes = new Map();
const sessaoDe = (id) => { let s = sessoes.get(id); if (!s) { s = new Sessao(id); sessoes.set(id, s); } return s; };

// a cada 2 min grava as sessões que mudaram (chaves do WhatsApp mudam sem aviso de creds.update)
setInterval(() => { for (const s of sessoes.values()) if (s.sock) salvarNuvem(s).catch(() => {}); }, 120000);
// Render grátis dorme após 15 min sem acesso: o motor se cutuca pelo endereço público a cada 10 min
const EXTERNO = (process.env.RENDER_EXTERNAL_URL || '').replace(/\/$/, '');
if (EXTERNO) setInterval(() => { fetch(EXTERNO + '/saude').catch(() => {}); }, 10 * 60000);

// reabre as sessões já conectadas quando o motor reinicia (no PC; na nuvem o disco começa vazio)
for (const d of fs.readdirSync(PASTA)) {
  if (fs.existsSync(path.join(PASTA, d, 'creds.json'))) sessaoDe(d).iniciar().catch((e) => console.error('Sessão', d, e.message));
}

// ---------- servidor ----------
const servidor = http.createServer((req, res) => {
  if (req.url === '/' ) { res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' }); res.end('Motor de ligações do CRM: no ar'); return; }
  if (req.url === '/saude') { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ ok: true, sessoes: sessoes.size })); return; }
  res.writeHead(404); res.end();
});
const wss = new WebSocketServer({ server: servidor, path: '/ws', maxPayload: 1 << 20 });

wss.on('connection', (ws, req) => {
  const origem = req.headers.origin || '';
  if (ORIGENS.length && !ORIGENS.includes(origem)) { ws.close(4003, 'origem'); return; }
  let s = null;
  const prazo = setTimeout(() => { if (!s) ws.close(4001, 'login'); }, 10000);
  const erro = (m) => ws.readyState === 1 && ws.send(JSON.stringify({ tipo: 'erro', mensagem: m }));

  ws.on('message', async (dado, binario) => {
    if (binario) { if (s && s.dona === ws) s.microfone(dado); return; }
    let m; try { m = JSON.parse(dado.toString()); } catch { return; }
    try {
      if (m.tipo === 'login') {
        const u = await quemE(String(m.token || ''));
        if (!u) { ws.close(4001, 'login'); return; }
        clearTimeout(prazo);
        s = sessaoDe(u.id); s.abas.add(ws);
        ws.send(JSON.stringify(s.estado()));
        s.aoEntrar(String(m.token)).catch((e) => s.log('Erro ao recuperar a sessão: ' + e.message));
        if (s.qr && s.whatsapp === 'qr') ws.send(JSON.stringify({ tipo: 'qr', imagem: s.qr }));
        return;
      }
      if (!s) return;
      if (m.tipo === 'token') { const u = await quemE(String(m.token || '')); if (u && u.id === s.id) s.token = String(m.token); return; }
      if (m.tipo === 'estado') ws.send(JSON.stringify(s.estado()));
      else if (m.tipo === 'conectar') await s.iniciar();
      else if (m.tipo === 'desconectar') await s.desconectar();
      else if (m.tipo === 'ligar') await s.ligar(m.numero, ws);
      else if (m.tipo === 'desligar') await s.desligar();
      else if (m.tipo === 'bipe') s.bipe();
      else if (m.tipo === 'mudo' && s.chamada) s.chamada.mute(!!m.valor);
    } catch (e) {
      console.log('[erro]', m.tipo, e?.message || e);
      erro(e?.message || String(e));
      if (m.tipo === 'ligar' && s) { s.log('Erro ao ligar: ' + (e?.message || e)); s.chamada = null; s.dona = null; s.status('encerrou', 'erro'); s.statusChamada = null; }
    }
  });
  ws.on('close', () => {
    clearTimeout(prazo);
    if (!s) return;
    s.abas.delete(ws);
    if (s.dona === ws) { s.log('A aba do CRM fechou durante a ligação: desligando'); s.desligar(); }
  });
});

function memoria(onde) { const m = process.memoryUsage(); console.log(`[memória] ${onde}: rss ${Math.round(m.rss/1e6)} MB, heap ${Math.round(m.heapUsed/1e6)} MB, externa ${Math.round((m.external+m.arrayBuffers)/1e6)} MB`); }
setInterval(() => memoria('a cada minuto'), 60000);
servidor.listen(PORTA, () => console.log(`Motor de ligações em http://localhost:${PORTA}  (WebSocket em /ws)`));
