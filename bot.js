'use strict';
const { Client, GatewayIntentBits, ChannelType, EmbedBuilder } = require('discord.js');
const { createClient } = require('@supabase/supabase-js');

function required(name) {
  const v = (process.env[name] || '').trim();
  if (!v) throw new Error('Variável de ambiente obrigatória ausente: ' + name);
  return v;
}
function interval(name, fallback) {
  const n = Number(process.env[name]);
  return Number.isFinite(n) && n >= 5000 ? n : fallback;
}

const CFG = {
  token: required('DISCORD_BOT_TOKEN'),
  guildId: required('GUILD_ID'),
  supabaseUrl: required('SUPABASE_URL'),
  serviceKey: required('SUPABASE_SERVICE_ROLE_KEY'),
  syncMs: interval('SYNC_INTERVAL_MS', 120000),
  actionMs: interval('ACTION_INTERVAL_MS', 5000),
  batch: 500
};
if (!/^\d{17,20}$/.test(CFG.guildId)) throw new Error('GUILD_ID inválido.');

const db = createClient(CFG.supabaseUrl, CFG.serviceKey, {
  auth: { persistSession: false, autoRefreshToken: false, detectSessionInUrl: false }
});

const client = new Client({
  intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildMembers, GatewayIntentBits.GuildPresences]
});

const CHANNEL_TYPES = new Map([
  [ChannelType.GuildText, 'text'],
  [ChannelType.GuildVoice, 'voice'],
  [ChannelType.GuildAnnouncement, 'announcement'],
  [ChannelType.GuildStageVoice, 'stage'],
  [ChannelType.GuildForum, 'forum'],
  [ChannelType.GuildCategory, 'category']
]);

const PUNISHMENTS = {
  warn: { type: 'Advertência', status: 'Registrado', hist: 'Aviso' },
  timeout: { type: 'Timeout', status: 'Ativo', hist: 'Timeout' },
  kick: { type: 'Expulsão', status: 'Concluído', hist: 'Kick' },
  ban: { type: 'Banimento', status: 'Ativo', hist: 'Ban' }
};

const PRESENCE = new Set(['online', 'idle', 'dnd', 'offline']);
const SNOWFLAKE = /^\d{17,20}$/;
const MASS_MENTION = /@(everyone|here)/i;

let syncing = false;
let acting = false;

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

async function syncGuild() {
  const guild = await client.guilds.fetch(CFG.guildId);
  const roles = await guild.roles.fetch();
  const channels = await guild.channels.fetch();
  const members = await guild.members.fetch();

  const roleRows = [...roles.values()]
    .filter(r => r.id !== guild.id)
    .map(r => ({
      id: r.id,
      name: clip(r.name, 60) || 'Sem nome',
      color: hex(r.color),
      position: r.position,
      perms: r.permissions.toArray().map(permName)
    }));
  await upsertAll('roles', roleRows);

  const typed = [...channels.values()]
    .map(c => ({ c, type: CHANNEL_TYPES.get(c.type) }))
    .filter(x => x.type);
  const catIds = new Set(typed.filter(x => x.type === 'category').map(x => x.c.id));
  const chanRows = typed.map(({ c, type }) => ({
    id: c.id,
    name: clip(c.name, 100) || 'canal',
    type,
    category_id: type !== 'category' && catIds.has(c.parentId) ? c.parentId : null,
    topic: c.topic ? clip(c.topic, 200) : null,
    position: c.rawPosition || 0,
    members: c.isVoiceBased() ? c.members.size : 0
  }));
  await upsertAll('channels', chanRows.filter(r => r.type === 'category'));
  await upsertAll('channels', chanRows.filter(r => r.type !== 'category'));

  const human = [...members.values()].filter(m => !m.user.bot);
  const memberRows = human.map(m => {
    const st = m.presence ? m.presence.status : 'offline';
    return {
      id: m.id,
      name: clip(m.displayName, 100) || m.user.username,
      tag: '@' + clip(m.user.username, 60),
      status: PRESENCE.has(st) ? st : 'offline',
      joined_at: m.joinedAt ? m.joinedAt.toISOString() : null,
      active: true
    };
  });
  await upsertAll('members', memberRows);

  const roleIds = new Set(roleRows.map(r => r.id));
  const desired = new Set();
  for (const m of human) {
    for (const rid of m.roles.cache.keys()) {
      if (roleIds.has(rid)) desired.add(m.id + '|' + rid);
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

  const currentIds = new Set(human.map(m => m.id));
  const known = await fetchAllRows('members', 'id,active');
  const gone = known.filter(r => r.active && !currentIds.has(r.id)).map(r => r.id);
  for (const part of chunks(gone, 200)) {
    ok(await db.from('members').update({ active: false, status: 'offline' }).in('id', part));
  }

  log('Sincronizado:', roleRows.length, 'cargos,', chanRows.length, 'canais,', human.length, 'membros');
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

async function executeAction(guild, a) {
  const actor = clip(a.actor_name, 100) || 'Painel';
  const reason = clip(actor + ': ' + (a.reason || 'Ação administrativa'), 512);
  if (!SNOWFLAKE.test(a.member_id || '')) throw new Error('Membro sem ID válido do Discord.');

  if (a.kind === 'role_add' || a.kind === 'role_remove') {
    if (!SNOWFLAKE.test(a.role_id || '')) throw new Error('Cargo sem ID válido do Discord.');
    const member = await guild.members.fetch(a.member_id);
    const role = guild.roles.cache.get(a.role_id);
    const roleName = role ? role.name : a.role_id;
    if (a.kind === 'role_add') {
      await member.roles.add(a.role_id, reason);
      const r = await db.from('member_roles').upsert(
        { member_id: a.member_id, role_id: a.role_id },
        { onConflict: 'member_id,role_id', ignoreDuplicates: true }
      );
      if (r.error) logErr('member_roles não atualizado:', r.error.message);
    } else {
      await member.roles.remove(a.role_id, reason);
      const r = await db.from('member_roles').delete().eq('member_id', a.member_id).eq('role_id', a.role_id);
      if (r.error) logErr('member_roles não atualizado:', r.error.message);
    }
    await recordHistory(a, 'Cargo', (a.kind === 'role_add' ? 'Aplicado' : 'Removido') + ' o cargo ' + roleName);
    await recordAudit(a, 'Cargos', (a.kind === 'role_add' ? 'Aplicou' : 'Removeu') + ' o cargo ' + roleName + ' em ' + (a.target_name || member.displayName));
    return;
  }

  const p = PUNISHMENTS[a.kind];
  if (!p) throw new Error('Tipo de ação desconhecido: ' + a.kind);

  if (a.kind === 'timeout') {
    const member = await guild.members.fetch(a.member_id);
    const minutes = Math.min(Math.max(Number(a.minutes) || 30, 1), 40320);
    await member.timeout(minutes * 60000, reason);
  } else if (a.kind === 'kick') {
    const member = await guild.members.fetch(a.member_id);
    await member.kick(reason);
  } else if (a.kind === 'ban') {
    await guild.members.ban(a.member_id, { reason, deleteMessageSeconds: 0 });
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
    const r = await db.from('members').update({ active: false, status: 'offline' }).eq('id', a.member_id);
    if (r.error) logErr('Membro não marcado como inativo:', r.error.message);
  }
  await recordAudit(a, 'Punições', p.type + ' aplicado em ' + label);
}

async function processActions(guild) {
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
      await executeAction(guild, a);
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

async function processEmbeds(guild) {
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
      const channel = await guild.channels.fetch(e.channel_id);
      if (!channel || !channel.isTextBased() || channel.guildId !== guild.id) throw new Error('Canal inválido.');
      const payload = { allowedMentions: { parse: [] } };
      if (content) payload.content = content;
      if (title || description || footer) {
        const embed = new EmbedBuilder();
        if (/^#[0-9a-fA-F]{6}$/.test(e.color || '')) embed.setColor(parseInt(e.color.slice(1), 16));
        if (title) embed.setTitle(title);
        if (description) embed.setDescription(description);
        if (footer) embed.setFooter({ text: footer });
        payload.embeds = [embed];
      }
      if (!payload.content && !payload.embeds) throw new Error('Anúncio vazio.');
      await channel.send(payload);
      ok(await db.from('embeds').update({ status: 'enviado' }).eq('id', e.id));
      log('Anúncio enviado:', e.id);
    } catch (err) {
      logErr('Falha no anúncio:', e.id, err.message);
      await db.from('embeds').update({ status: 'erro' }).eq('id', e.id);
    }
  }
}

async function cycleSync() {
  if (syncing) return;
  syncing = true;
  try {
    await syncGuild();
  } catch (err) {
    logErr('Sincronização falhou:', err.message);
  } finally {
    syncing = false;
  }
}

async function cycleActions() {
  if (acting) return;
  acting = true;
  try {
    const guild = await client.guilds.fetch(CFG.guildId);
    await processActions(guild);
    await processEmbeds(guild);
  } catch (err) {
    logErr('Ciclo de ações falhou:', err.message);
  } finally {
    acting = false;
  }
}

client.once('ready', async () => {
  log('Bot online como', client.user.tag);
  await cycleSync();
  await cycleActions();
  setInterval(cycleSync, CFG.syncMs);
  setInterval(cycleActions, CFG.actionMs);
});

client.on('error', err => logErr('Erro do cliente:', err.message));
process.on('unhandledRejection', err => logErr('Promessa rejeitada:', err && err.message ? err.message : err));
process.on('SIGTERM', () => {
  client.destroy();
  process.exit(0);
});

client.login(CFG.token).catch(err => {
  logErr('Falha no login:', err.message);
  process.exit(1);
});
