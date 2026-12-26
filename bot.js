'use strict';
const { REST, Routes, ChannelType, PermissionsBitField } = require('discord.js');
const { createClient } = require('@supabase/supabase-js');
const ws = require('ws');
const http = require('http');

function required(name) {
  const v = (process.env[name] || '').trim();
  if (!v) throw new Error('Variável de ambiente obrigatória ausente: ' + name);
  return v;
}

const CFG = {
  token: required('DISCORD_BOT_TOKEN'),
  guildId: required('GUILD_ID'),
  supabaseUrl: required('SUPABASE_URL'),
  serviceKey: required('SUPABASE_SERVICE_ROLE_KEY'),
  batch: 500
};
if (!/^\d{17,20}$/.test(CFG.guildId)) throw new Error('GUILD_ID inválido.');

const db = createClient(CFG.supabaseUrl, CFG.serviceKey, {
  auth: { persistSession: false, autoRefreshToken: false, detectSessionInUrl: false },
  realtime: { transport: ws }
});
const api = new REST({ version: '10' }).setToken(CFG.token);

const CHANNEL_TYPES = new Map([
  [ChannelType.GuildText, 'text'],
  [ChannelType.GuildVoice, 'voice'],
  [ChannelType.GuildAnnouncement, 'announcement'],
  [ChannelType.GuildStageVoice, 'stage'],
  [ChannelType.GuildForum, 'forum'],
  [ChannelType.GuildCategory, 'category']
]);
const SEND_TYPES = new Set([
  ChannelType.GuildText,
  ChannelType.GuildAnnouncement,
  ChannelType.AnnouncementThread,
  ChannelType.PublicThread,
  ChannelType.PrivateThread
]);
const PUNISHMENTS = {
  warn: { type: 'Advertência', status: 'Registrado', hist: 'Aviso' },
  timeout: { type: 'Timeout', status: 'Ativo', hist: 'Timeout' },
  kick: { type: 'Expulsão', status: 'Concluído', hist: 'Kick' },
  ban: { type: 'Banimento', status: 'Ativo', hist: 'Ban' }
};
const SNOWFLAKE = /^\d{17,20}$/;
const MASS_MENTION = /@(everyone|here)/i;
const STALE_MINUTES = 15;

const stamp = () => new Date().toISOString();
const log = (...a) => console.log(stamp(), ...a);
const logErr = (...a) => console.error(stamp(), ...a);
const clip = (v, n) => String(v == null ? '' : v).trim().slice(0, n);
const chunks = (arr, n) => {
  const out = [];
  for (let i = 0; i < arr.length; i += n) out.push(arr.slice(i, i + n));
  return out;
};
const ok = res => {
  if (res.error) throw res.error;
  return res.data;
};
const hex = c => (c ? '#' + c.toString(16).padStart(6, '0') : '#71717a');
const permName = n => n.replace(/([a-z])([A-Z])/g, '$1_$2').toUpperCase();

async function fetchAllRows(table, cols) {
  const out = [];
  for (let from = 0; ; from += 1000) {
    const { data, error } = await db.from(table).select(cols).range(from, from + 999);
    if (error) throw error;
    out.push(...data);
    if (data.length < 1000) break;
  }
  return out;
}

async function upsertAll(table, rows, opts) {
  for (const part of chunks(rows, CFG.batch)) {
    ok(await db.from(table).upsert(part, opts));
  }
}

async function fetchGuildMembers() {
  const out = [];
  let after = '0';
  for (;;) {
    const page = await api.get(Routes.guildMembers(CFG.guildId), {
      query: new URLSearchParams({ limit: '1000', after })
    });
    out.push(...page);
    if (page.length < 1000) break;
    after = page[page.length - 1].user.id;
  }
  return out;
}

async function syncGuild() {
  const roles = await api.get(Routes.guildRoles(CFG.guildId));
  const channels = await api.get(Routes.guildChannels(CFG.guildId));
  const members = await fetchGuildMembers();

  const roleRows = roles
    .filter(r => r.id !== CFG.guildId)
    .map(r => ({
      id: r.id,
      name: clip(r.name, 60) || 'Sem nome',
      color: hex(r.color),
      position: r.position,
      perms: new PermissionsBitField(BigInt(r.permissions)).toArray().map(permName)
    }));
  await upsertAll('roles', roleRows);

  const typed = channels
    .filter(c => CHANNEL_TYPES.has(c.type))
    .map(c => ({ c, type: CHANNEL_TYPES.get(c.type) }));
  const catIds = new Set(typed.filter(x => x.type === 'category').map(x => x.c.id));
  const chanRows = typed.map(({ c, type }) => ({
    id: c.id,
    name: clip(c.name, 100) || 'canal',
    type,
    category_id: type !== 'category' && catIds.has(c.parent_id) ? c.parent_id : null,
    topic: c.topic ? clip(c.topic, 200) : null,
    position: c.position || 0
  }));
  await upsertAll('channels', chanRows.filter(r => r.type === 'category'));
  await upsertAll('channels', chanRows.filter(r => r.type !== 'category'));

  const humans = members.filter(m => !m.user.bot);
  const memberRows = humans.map(m => ({
    id: m.user.id,
    name: clip(m.nick || m.user.global_name || m.user.username, 100) || m.user.username,
    tag: '@' + clip(m.user.username, 60),
    joined_at: m.joined_at || null,
    active: true
  }));
  await upsertAll('members', memberRows);

  const roleIds = new Set(roleRows.map(r => r.id));
  const desired = new Set();
  for (const m of humans) {
    for (const rid of m.roles || []) {
      if (roleIds.has(rid)) desired.add(m.user.id + '|' + rid);
    }
  }
  const existing = await fetchAllRows('member_roles', 'member_id,role_id');
  const have = new Set(existing.map(r => r.member_id + '|' + r.role_id));
  const add = [...desired]
    .filter(k => !have.has(k))
    .map(k => {
      const [member_id, role_id] = k.split('|');
      return { member_id, role_id };
    });
  const drop = existing.filter(r => !desired.has(r.member_id + '|' + r.role_id));
  await upsertAll('member_roles', add, { onConflict: 'member_id,role_id', ignoreDuplicates: true });
  for (const r of drop) {
    ok(await db.from('member_roles').delete().eq('member_id', r.member_id).eq('role_id', r.role_id));
  }

  const currentIds = new Set(humans.map(m => m.user.id));
  const known = await fetchAllRows('members', 'id,active');
  const gone = known.filter(r => r.active && !currentIds.has(r.id)).map(r => r.id);
  for (const part of chunks(gone, 200)) {
    ok(await db.from('members').update({ active: false }).in('id', part));
  }

  log('Sincronizado:', roleRows.length, 'cargos,', chanRows.length, 'canais,', humans.length, 'membros');
}

async function recoverStale() {
  const limit = new Date(Date.now() - STALE_MINUTES * 60000).toISOString();
  ok(await db.from('bot_actions')
    .update({ status: 'erro', processed_at: stamp(), error: 'Execução interrompida antes de concluir.' })
    .eq('status', 'processando')
    .lt('created_at', limit));
}

async function recordHistory(a, type, description) {
  const r = await db.from('member_history').insert({
    member_id: a.member_id,
    type,
    description: clip(description, 300),
    created_by: a.actor_id || null
  });
  if (r.error) logErr('Histórico não gravado:', r.error.message);
}

async function recordAudit(a, category, action) {
  const r = await db.from('audit_logs').insert({
    category,
    action: clip(action, 200),
    details: { actionId: a.id, kind: a.kind, memberId: a.member_id, roleId: a.role_id || null },
    actor_id: a.actor_id || null,
    actor_name: clip(a.actor_name, 100) || 'Painel'
  });
  if (r.error) logErr('Log não gravado:', r.error.message);
}

async function roleName(roleId) {
  const { data } = await db.from('roles').select('name').eq('id', roleId).maybeSingle();
  return data ? data.name : roleId;
}

const STRUCT = new Set(['role_create', 'role_update', 'role_delete', 'channel_create', 'channel_update', 'channel_delete']);
const DISCORD_CHANNEL_TYPE = { text: 0, support: 0, voice: 2, announcement: 5, stage: 13, forum: 15, category: 4 };
const TEXT_LIKE = new Set(['text', 'support', 'announcement', 'forum']);

function flagName(s) {
  return s.split('_').map(w => w.charAt(0) + w.slice(1).toLowerCase()).join('');
}
function permsBits(list) {
  const names = (Array.isArray(list) ? list : []).map(flagName).filter(n => PermissionsBitField.Flags[n] !== undefined);
  return new PermissionsBitField(names).bitfield.toString();
}
function validHex(c) {
  return /^#[0-9a-fA-F]{6}$/.test(c || '') ? c.toLowerCase() : null;
}
function colorInt(c) {
  const v = validHex(c);
  return v ? parseInt(v.slice(1), 16) : 0;
}
function channelName(name, type) {
  const n = clip(name, 100) || 'canal';
  return TEXT_LIKE.has(type) ? n.toLowerCase().replace(/\s+/g, '-') : n;
}
async function auditStruct(a, category, action) {
  const r = await db.from('audit_logs').insert({
    category,
    action: clip(action, 200),
    details: { actionId: a.id, kind: a.kind, targetId: a.target_id || null },
    actor_id: a.actor_id || null,
    actor_name: clip(a.actor_name, 100) || 'Painel'
  });
  if (r.error) logErr('Log não gravado:', r.error.message);
}
async function executeStructure(a, actor) {
  const p = a.payload || {};
  const reason = clip(actor + ': ' + (a.reason || 'Ação administrativa'), 512);

  if (a.kind === 'role_create') {
    const name = clip(p.name, 100);
    if (!name) throw new Error('Nome do cargo ausente.');
    const created = await api.post(Routes.guildRoles(CFG.guildId), {
      body: { name, color: colorInt(p.color), permissions: permsBits(p.perms) },
      reason
    });
    ok(await db.from('roles').upsert({
      id: created.id,
      name,
      color: validHex(p.color) || '#71717a',
      position: created.position || 0,
      perms: Array.isArray(p.perms) ? p.perms : []
    }));
    await auditStruct(a, 'Cargos', 'Criou o cargo ' + name);
    return;
  }

  if (a.kind === 'role_update') {
    const roleId = a.target_id;
    if (!SNOWFLAKE.test(roleId || '')) throw new Error('Cargo sem ID válido do Discord.');
    const name = clip(p.name, 100);
    const color = validHex(p.color);
    const body = {};
    if (name) body.name = name;
    if (color) body.color = colorInt(color);
    if (Array.isArray(p.perms)) body.permissions = permsBits(p.perms);
    await api.patch(Routes.guildRole(CFG.guildId, roleId), { body, reason });
    const upd = {};
    if (name) upd.name = name;
    if (color) upd.color = color;
    if (Array.isArray(p.perms)) upd.perms = p.perms;
    if (Object.keys(upd).length) ok(await db.from('roles').update(upd).eq('id', roleId));
    await auditStruct(a, 'Cargos', 'Editou o cargo ' + (name || a.target_name || roleId));
    return;
  }

  if (a.kind === 'role_delete') {
    const roleId = a.target_id;
    if (!SNOWFLAKE.test(roleId || '')) throw new Error('Cargo sem ID válido do Discord.');
    await api.delete(Routes.guildRole(CFG.guildId, roleId), { reason });
    ok(await db.from('roles').delete().eq('id', roleId));
    await auditStruct(a, 'Cargos', 'Excluiu o cargo ' + (a.target_name || roleId));
    return;
  }

  if (a.kind === 'channel_create') {
    const type = Object.prototype.hasOwnProperty.call(DISCORD_CHANNEL_TYPE, p.type) ? p.type : null;
    if (!type) throw new Error('Tipo de canal inválido.');
    const name = channelName(p.name, type);
    const body = { name, type: DISCORD_CHANNEL_TYPE[type] };
    const parent = type !== 'category' && SNOWFLAKE.test(p.parent_id || '') ? p.parent_id : null;
    if (parent) body.parent_id = parent;
    const topic = TEXT_LIKE.has(type) && p.topic ? clip(p.topic, 200) : null;
    if (topic) body.topic = topic;
    const created = await api.post(Routes.guildChannels(CFG.guildId), { body, reason });
    ok(await db.from('channels').upsert({
      id: created.id,
      name,
      type,
      category_id: parent,
      topic,
      position: created.position || 0
    }));
    await auditStruct(a, 'Canais', 'Criou ' + (type === 'category' ? 'a categoria ' : 'o canal ') + name);
    return;
  }

  if (a.kind === 'channel_update') {
    const chId = a.target_id;
    if (!SNOWFLAKE.test(chId || '')) throw new Error('Canal sem ID válido do Discord.');
    const cur = ok(await db.from('channels').select('type').eq('id', chId).maybeSingle());
    const type = cur ? cur.type : (p.type || 'text');
    const body = {};
    const upd = {};
    if (p.name) {
      const n = channelName(p.name, type);
      body.name = n;
      upd.name = n;
    }
    if (TEXT_LIKE.has(type) && p.topic !== undefined) {
      body.topic = clip(p.topic, 1024);
      upd.topic = clip(p.topic, 200) || null;
    }
    if (type !== 'category' && p.parent_id !== undefined) {
      const parent = SNOWFLAKE.test(p.parent_id || '') ? p.parent_id : null;
      body.parent_id = parent;
      upd.category_id = parent;
    }
    if (Object.keys(body).length) await api.patch(Routes.channel(chId), { body, reason });
    if (Object.keys(upd).length) ok(await db.from('channels').update(upd).eq('id', chId));
    await auditStruct(a, 'Canais', 'Editou o canal ' + (upd.name || a.target_name || chId));
    return;
  }

  if (a.kind === 'channel_delete') {
    const chId = a.target_id;
    if (!SNOWFLAKE.test(chId || '')) throw new Error('Canal sem ID válido do Discord.');
    await api.delete(Routes.channel(chId), { reason });
    ok(await db.from('channels').delete().eq('id', chId));
    await auditStruct(a, 'Canais', 'Excluiu o canal ' + (a.target_name || chId));
    return;
  }

  throw new Error('Ação estrutural desconhecida: ' + a.kind);
}

async function executeAction(a) {
  const actor = clip(a.actor_name, 100) || 'Painel';
  const reason = clip(actor + ': ' + (a.reason || 'Ação administrativa'), 512);
  if (STRUCT.has(a.kind)) return executeStructure(a, actor);
  if (!SNOWFLAKE.test(a.member_id || '')) throw new Error('Membro sem ID válido do Discord.');

  if (a.kind === 'role_add' || a.kind === 'role_remove') {
    if (!SNOWFLAKE.test(a.role_id || '')) throw new Error('Cargo sem ID válido do Discord.');
    const name = await roleName(a.role_id);
    const route = Routes.guildMemberRole(CFG.guildId, a.member_id, a.role_id);
    if (a.kind === 'role_add') {
      await api.put(route, { reason });
      const r = await db.from('member_roles').upsert(
        { member_id: a.member_id, role_id: a.role_id },
        { onConflict: 'member_id,role_id', ignoreDuplicates: true }
      );
      if (r.error) logErr('member_roles não atualizado:', r.error.message);
    } else {
      await api.delete(route, { reason });
      const r = await db.from('member_roles').delete().eq('member_id', a.member_id).eq('role_id', a.role_id);
      if (r.error) logErr('member_roles não atualizado:', r.error.message);
    }
    await recordHistory(a, 'Cargo', (a.kind === 'role_add' ? 'Aplicado' : 'Removido') + ' o cargo ' + name);
    await recordAudit(a, 'Cargos', (a.kind === 'role_add' ? 'Aplicou' : 'Removeu') + ' o cargo ' + name + ' em ' + (a.target_name || a.member_id));
    return;
  }

  const p = PUNISHMENTS[a.kind];
  if (!p) throw new Error('Tipo de ação desconhecido: ' + a.kind);

  if (a.kind === 'timeout') {
    const minutes = Math.min(Math.max(Number(a.minutes) || 30, 1), 40320);
    await api.patch(Routes.guildMember(CFG.guildId, a.member_id), {
      body: { communication_disabled_until: new Date(Date.now() + minutes * 60000).toISOString() },
      reason
    });
  } else if (a.kind === 'kick') {
    await api.delete(Routes.guildMember(CFG.guildId, a.member_id), { reason });
  } else if (a.kind === 'ban') {
    await api.put(Routes.guildBan(CFG.guildId, a.member_id), {
      body: { delete_message_seconds: 0 },
      reason
    });
  }

  const label = clip(a.target_name, 100) || a.member_id;
  const modLog = await db.from('mod_logs').insert({
    type: p.type,
    target_id: a.member_id,
    target_name: label,
    mod_id: a.actor_id || null,
    mod_name: actor,
    reason: clip(a.reason, 500) || 'Sem motivo informado',
    status: p.status
  });
  if (modLog.error) throw modLog.error;
  await recordHistory(a, p.hist, p.type + ': ' + (clip(a.reason, 300) || 'Sem motivo informado'));
  if (a.kind === 'kick' || a.kind === 'ban') {
    const r = await db.from('members').update({ active: false }).eq('id', a.member_id);
    if (r.error) logErr('Membro não marcado como inativo:', r.error.message);
  }
  await recordAudit(a, 'Punições', p.type + ' aplicado em ' + label);
}

async function processActions() {
  const pending = ok(await db.from('bot_actions')
    .select('*')
    .eq('status', 'pendente')
    .order('created_at', { ascending: true })
    .limit(25));
  for (const a of pending) {
    const claimed = ok(await db.from('bot_actions')
      .update({ status: 'processando' })
      .eq('id', a.id)
      .eq('status', 'pendente')
      .select('id'));
    if (!claimed.length) continue;
    try {
      await executeAction(a);
      ok(await db.from('bot_actions')
        .update({ status: 'concluido', processed_at: stamp(), error: null })
        .eq('id', a.id));
      log('Ação concluída:', a.id, a.kind);
    } catch (err) {
      logErr('Falha na ação:', a.id, a.kind, err.message);
      await db.from('bot_actions')
        .update({ status: 'erro', processed_at: stamp(), error: clip(err.message, 500) })
        .eq('id', a.id);
    }
  }
}

async function processEmbeds() {
  const pending = ok(await db.from('embeds')
    .select('*')
    .eq('status', 'pendente')
    .order('sent_at', { ascending: true })
    .limit(10));
  for (const e of pending) {
    try {
      const content = clip(e.content, 2000);
      const title = clip(e.title, 256);
      const description = clip(e.description, 4096);
      const footer = clip(e.footer, 2048);
      if (MASS_MENTION.test(content + ' ' + description)) throw new Error('Menções a @everyone e @here não são permitidas.');
      const channel = await api.get(Routes.channel(e.channel_id));
      if (channel.guild_id !== CFG.guildId || !SEND_TYPES.has(channel.type)) throw new Error('Canal inválido para anúncio.');
      const body = { allowed_mentions: { parse: [] } };
      if (content) body.content = content;
      if (title || description || footer) {
        const embed = {};
        if (/^#[0-9a-fA-F]{6}$/.test(e.color || '')) embed.color = parseInt(e.color.slice(1), 16);
        if (title) embed.title = title;
        if (description) embed.description = description;
        if (footer) embed.footer = { text: footer };
        body.embeds = [embed];
      }
      if (!body.content && !body.embeds) throw new Error('Anúncio vazio.');
      await api.post(Routes.channelMessages(e.channel_id), { body });
      ok(await db.from('embeds').update({ status: 'enviado' }).eq('id', e.id));
      log('Anúncio enviado:', e.id);
    } catch (err) {
      logErr('Falha no anúncio:', e.id, err.message);
      await db.from('embeds').update({ status: 'erro' }).eq('id', e.id);
    }
  }
}

let running = false;

async function cycle() {
  if (running) return;
  running = true;
  let failed = false;
  try {
    await syncGuild();
  } catch (err) {
    failed = true;
    logErr('Sincronização falhou:', err.message);
  }
  try {
    await recoverStale();
    await processActions();
  } catch (err) {
    failed = true;
    logErr('Fila de ações falhou:', err.message);
  }
  try {
    await processEmbeds();
  } catch (err) {
    failed = true;
    logErr('Anúncios falharam:', err.message);
  }
  log(failed ? 'Ciclo concluído com erros.' : 'Ciclo concluído.');
  running = false;
}

const CYCLE_MS = Math.max(Number(process.env.CYCLE_INTERVAL_MS) || 300000, 60000);

async function main() {
  log('Bot iniciado. Ciclo a cada', CYCLE_MS / 1000, 'segundos.');
  await cycle();
  setInterval(cycle, CYCLE_MS);
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('nexus-bot ativo');
});
server.listen(Number(process.env.PORT) || 3000, () => {
  log('Servidor de saúde na porta', server.address().port);
});

process.on('SIGTERM', () => {
  log('Encerrando por SIGTERM.');
  server.close();
  process.exit(0);
});
process.on('unhandledRejection', err => logErr('Promessa rejeitada:', err && err.message ? err.message : err));

main().catch(err => {
  logErr('Execução abortada:', err.message);
  process.exit(1);
});
