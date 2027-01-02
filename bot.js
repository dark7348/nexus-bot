'use strict';
const http = require('http');
const ws = require('ws');
const {
  Client, GatewayIntentBits, REST, Routes, ChannelType, PermissionFlagsBits,
  PermissionsBitField, EmbedBuilder, ActionRowBuilder, ButtonBuilder, ButtonStyle,
  SlashCommandBuilder, MessageFlags, StringSelectMenuBuilder, StringSelectMenuOptionBuilder,
  ModalBuilder, TextInputBuilder, TextInputStyle, AttachmentBuilder
} = require('discord.js');
const { createClient } = require('@supabase/supabase-js');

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
  batch: 500,
  cycleMs: Math.max(Number(process.env.CYCLE_INTERVAL_MS) || 300000, 60000),
  port: Number(process.env.PORT) || 3000
};
if (!/^\d{17,20}$/.test(CFG.guildId)) throw new Error('GUILD_ID inválido.');

const db = createClient(CFG.supabaseUrl, CFG.serviceKey, {
  auth: { persistSession: false, autoRefreshToken: false, detectSessionInUrl: false },
  realtime: { transport: ws }
});
const api = new REST({ version: '10' }).setToken(CFG.token);
const client = new Client({
  intents: [
    GatewayIntentBits.Guilds,
    GatewayIntentBits.GuildMembers,
    GatewayIntentBits.GuildPresences,
    GatewayIntentBits.GuildMessages,
    GatewayIntentBits.MessageContent,
    GatewayIntentBits.GuildModeration
  ]
});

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
const PRESENCE = new Set(['online', 'idle', 'dnd', 'offline']);
const SNOWFLAKE = /^\d{17,20}$/;
const MASS_MENTION = /@(everyone|here)/i;
const STALE_MINUTES = 15;
const STRUCT = new Set(['role_create', 'role_update', 'role_delete', 'channel_create', 'channel_update', 'channel_delete']);
const DISCORD_CHANNEL_TYPE = { text: 0, support: 0, voice: 2, announcement: 5, stage: 13, forum: 15, category: 4 };
const TEXT_LIKE = new Set(['text', 'support', 'announcement', 'forum']);
const INVITE = /(discord\.gg|discord(app)?\.com\/invite)\//i;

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
const validHex = c => (/^#[0-9a-fA-F]{6}$/.test(c || '') ? c.toLowerCase() : null);
const colorInt = c => {
  const v = validHex(c);
  return v ? parseInt(v.slice(1), 16) : 0;
};
const flagName = s => s.split('_').map(w => w.charAt(0) + w.slice(1).toLowerCase()).join('');
const permsBits = list => {
  const names = (Array.isArray(list) ? list : []).map(flagName).filter(n => PermissionsBitField.Flags[n] !== undefined);
  return new PermissionsBitField(names).bitfield.toString();
};
const channelName = (name, type) => {
  const n = clip(name, 100) || 'canal';
  return TEXT_LIKE.has(type) ? n.toLowerCase().replace(/\s+/g, '-') : n;
};

const state = {
  settings: {},
  modules: {},
  ticketChannels: new Map(),
  lockdownUntil: 0,
  joins: [],
  spam: new Map()
};
const presenceMap = new Map();
const presenceDirty = new Set();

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

async function loadState() {
  const prevIds = [...state.ticketChannels.keys()];
  const rows = ok(await db.from('bot_settings').select('key,value'));
  state.settings = {};
  for (const r of rows) state.settings[r.key] = r.value || {};
  state.panelState = state.settings.ticket_panel || {};
  const mods = ok(await db.from('bot_modules').select('key,enabled'));
  state.modules = {};
  for (const m of mods) state.modules[m.key] = !!m.enabled;
  const tk = ok(await db.from('tickets')
    .select('id,channel_id,opener_id,staff_name,status,last_activity_at,last_sender_id,warned_at')
    .neq('status', 'Encerrado')
    .not('channel_id', 'is', null));
  state.ticketChannels = new Map(tk.map(t => [t.channel_id, t]));
  for (const id of prevIds) {
    if (state.ticketChannels.has(id)) continue;
    const ch = client.channels.cache.get(id);
    if (ch) await closeManagedChannel(ch, ticketRules().closeMode);
  }
}
const on = key => state.modules[key] !== false;

function normName(s) {
  return String(s || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '');
}

function ticketRules() {
  const cfg = state.settings.tickets || {};
  const cats = (Array.isArray(cfg.category_ids) ? cfg.category_ids : []).filter(x => SNOWFLAKE.test(x)).slice(0, 3);
  const manual = new Set((Array.isArray(cfg.manual_channel_ids) ? cfg.manual_channel_ids : []).filter(x => SNOWFLAKE.test(x)));
  const idle = Math.min(Math.max(Number(cfg.idle_minutes) || 10, 5), 120);
  return {
    cats,
    pattern: normName(cfg.pattern),
    manual,
    idle,
    closeMode: cfg.close_mode === 'delete' ? 'delete' : 'lock'
  };
}

function isManagedChannel(ch, rules) {
  if (ch.type !== ChannelType.GuildText && ch.type !== ChannelType.GuildAnnouncement) return false;
  if (rules.manual.has(ch.id)) return true;
  const inCat = rules.cats.length === 0 || rules.cats.includes(ch.parentId);
  if (rules.pattern) return inCat && normName(ch.name).includes(rules.pattern);
  return rules.cats.length > 0 && rules.cats.includes(ch.parentId);
}

async function closeManagedChannel(ch, mode) {
  if (mode === 'delete') {
    await ch.delete('Ticket encerrado').catch(e => logErr('Canal não removido:', e.message));
    return;
  }
  await ch.permissionOverwrites.edit(ch.guild.id, { SendMessages: false })
    .catch(e => logErr('Bloqueio do canal falhou:', e.message));
  for (const ow of [...ch.permissionOverwrites.cache.values()]) {
    if (ow.id === client.user.id || ow.id === ch.guild.id) continue;
    await ch.permissionOverwrites.edit(ow.id, { SendMessages: false }).catch(() => {});
  }
}

async function scanManagedTickets() {
  if (!on('tickets')) return;
  const rules = ticketRules();
  if (!rules.pattern && !rules.cats.length && !rules.manual.size) return;
  const known = new Set((await fetchAllRows('tickets', 'channel_id')).map(r => r.channel_id));
  for (const ch of client.channels.cache.values()) {
    if (ch.guildId !== CFG.guildId || known.has(ch.id) || !isManagedChannel(ch, rules)) continue;
    const parent = ch.parentId ? client.channels.cache.get(ch.parentId) : null;
    const row = ok(await db.from('tickets').insert({
      title: clip(ch.name, 200),
      user_name: 'Sem autor',
      category: clip(parent ? parent.name : 'Canal', 60),
      priority: 'Média',
      status: 'Aberto',
      staff_name: 'Não atribuído',
      channel_id: ch.id,
      last_activity_at: stamp()
    }).select('id,channel_id,opener_id,staff_name,status,last_activity_at,last_sender_id,warned_at').single());
    known.add(ch.id);
    state.ticketChannels.set(ch.id, row);
    await audit('Tickets', 'Canal de atendimento assumido pelo bot: #' + ch.name);
  }
}

async function checkIdleTickets() {
  if (!on('tickets')) return;
  const rules = ticketRules();
  const rows = ok(await db.from('tickets')
    .select('id,channel_id,opener_id,last_sender_id,last_activity_at,warned_at,type_id,source')
    .neq('status', 'Encerrado')
    .not('channel_id', 'is', null));
  const now = Date.now();
  for (const t of rows) {
    try {
      const ch = client.channels.cache.get(t.channel_id);
      if (!ch) continue;
      if (t.source === 'menu') continue;
      if (!t.type_id && !isManagedChannel(ch, rules)) continue;
      const last = t.last_activity_at ? new Date(t.last_activity_at).getTime() : now;
      const idle = (now - last) / 60000;
      if (idle >= rules.idle) {
        ok(await db.from('tickets').update({ status: 'Encerrado' }).eq('id', t.id));
        state.ticketChannels.delete(t.channel_id);
        await closeManagedChannel(ch, rules.closeMode);
        await audit('Tickets', 'Ticket fechado por inatividade: #' + ch.name);
        continue;
      }
      if (idle >= rules.idle - 1 && !t.warned_at) {
        const ids = [t.opener_id, t.last_sender_id].filter((v, i, a) => v && a.indexOf(v) === i);
        await ch.send({
          content: 'Este ticket está sem mensagens há ' + (rules.idle - 1) + ' minutos. Respondam em 1 minuto ou ele será fechado. ' + ids.map(x => '<@' + x + '>').join(' '),
          allowedMentions: { users: ids }
        });
        ok(await db.from('tickets').update({ warned_at: stamp() }).eq('id', t.id));
      }
    } catch (err) {
      logErr('Verificação de inatividade falhou:', err.message);
    }
  }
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

  if (roleRows.length) {
    const keepRoles = new Set(roleRows.map(r => r.id));
    const staleRoles = (await fetchAllRows('roles', 'id')).map(r => r.id).filter(id => !keepRoles.has(id));
    for (const part of chunks(staleRoles, 200)) ok(await db.from('roles').delete().in('id', part));
  }
  if (chanRows.length) {
    const keepChans = new Set(chanRows.map(r => r.id));
    const staleChans = (await fetchAllRows('channels', 'id')).map(r => r.id).filter(id => !keepChans.has(id));
    for (const part of chunks(staleChans, 200)) ok(await db.from('channels').delete().in('id', part));
  }
  ok(await db.from('bot_settings').upsert({
    key: 'sync_stats',
    value: { humans: humans.length, bots: members.length - humans.length, roles: roleRows.length, channels: chanRows.length, at: stamp() },
    updated_at: stamp()
  }));
  log('Sincronizado:', roleRows.length, 'cargos,', chanRows.length, 'canais,', humans.length, 'membros');
}

async function flushPresence() {
  const ids = [...presenceDirty];
  presenceDirty.clear();
  for (const id of ids) {
    const r = await db.from('members').update({ status: presenceMap.get(id) || 'offline' }).eq('id', id);
    if (r.error) logErr('Status não gravado:', r.error.message);
  }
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
    details: { actionId: a.id, kind: a.kind, memberId: a.member_id || null, roleId: a.target_id || a.role_id || null },
    actor_id: a.actor_id || null,
    actor_name: clip(a.actor_name, 100) || 'Painel'
  });
  if (r.error) logErr('Log não gravado:', r.error.message);
}

async function roleName(roleId) {
  const { data } = await db.from('roles').select('name').eq('id', roleId).maybeSingle();
  return data ? data.name : roleId;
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
    await recordAudit(a, 'Cargos', 'Criou o cargo ' + name);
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
    if (Object.keys(body).length) await api.patch(Routes.guildRole(CFG.guildId, roleId), { body, reason });
    const upd = {};
    if (name) upd.name = name;
    if (color) upd.color = color;
    if (Array.isArray(p.perms)) upd.perms = p.perms;
    if (Object.keys(upd).length) ok(await db.from('roles').update(upd).eq('id', roleId));
    await recordAudit(a, 'Cargos', 'Editou o cargo ' + (name || a.target_name || roleId));
    return;
  }

  if (a.kind === 'role_delete') {
    const roleId = a.target_id;
    if (!SNOWFLAKE.test(roleId || '')) throw new Error('Cargo sem ID válido do Discord.');
    await api.delete(Routes.guildRole(CFG.guildId, roleId), { reason });
    ok(await db.from('roles').delete().eq('id', roleId));
    await recordAudit(a, 'Cargos', 'Excluiu o cargo ' + (a.target_name || roleId));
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
    await recordAudit(a, 'Canais', 'Criou ' + (type === 'category' ? 'a categoria ' : 'o canal ') + name);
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
    await recordAudit(a, 'Canais', 'Editou o canal ' + (upd.name || a.target_name || chId));
    return;
  }

  if (a.kind === 'channel_delete') {
    const chId = a.target_id;
    if (!SNOWFLAKE.test(chId || '')) throw new Error('Canal sem ID válido do Discord.');
    await api.delete(Routes.channel(chId), { reason });
    ok(await db.from('channels').delete().eq('id', chId));
    await recordAudit(a, 'Canais', 'Excluiu o canal ' + (a.target_name || chId));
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

async function resolveMentions(text) {
  const userTokens = [...text.matchAll(/\[@(?!&)([^\]\n]{1,64})\]/g)].map(m => m[1].trim());
  const roleTokens = [...text.matchAll(/\[@&([^\]\n]{1,64})\]/g)].map(m => m[1].trim());
  const members = userTokens.some(n => !SNOWFLAKE.test(n)) ? await fetchAllRows('members', 'id,name,tag') : [];
  const roleRows = roleTokens.some(n => !SNOWFLAKE.test(n)) ? await fetchAllRows('roles', 'id,name') : [];
  const users = new Set();
  const roles = new Set([...text.matchAll(/<@&(\d{17,20})>/g)].map(m => m[1]));
  let out = text.replace(/\[@&([^\]\n]{1,64})\]/g, (full, raw) => {
    const q = raw.trim();
    let id = null;
    if (SNOWFLAKE.test(q)) {
      id = q;
    } else {
      const low = q.toLowerCase();
      const hit = roleRows.find(r => String(r.name || '').toLowerCase() === low);
      if (hit) id = hit.id;
    }
    if (!id) return full;
    roles.add(id);
    return '<@&' + id + '>';
  });
  out = out.replace(/\[@(?!&)([^\]\n]{1,64})\]/g, (full, raw) => {
    const q = raw.trim();
    let id = null;
    if (SNOWFLAKE.test(q)) {
      id = q;
    } else {
      const low = q.replace(/^@/, '').toLowerCase();
      const hit = members.find(m => String(m.name || '').toLowerCase() === low || String(m.tag || '').toLowerCase() === '@' + low);
      if (hit) id = hit.id;
    }
    if (!id) return full;
    users.add(id);
    return '<@' + id + '>';
  });
  return { text: out, users: [...users], roles: [...roles] };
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
      const resolved = await resolveMentions(content);
      if (resolved.text.length > 2000) throw new Error('Texto com menções passou de 2000 caracteres.');
      const body = { allowed_mentions: { parse: [], users: resolved.users, roles: resolved.roles } };
      if (resolved.text) body.content = resolved.text;
      if (title || description || footer) {
        const embed = {};
        if (validHex(e.color)) embed.color = parseInt(e.color.slice(1), 16);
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

async function audit(category, text) {
  const r = await db.from('audit_logs').insert({ category, action: clip(text, 200), details: {}, actor_name: 'Bot' });
  if (r.error) logErr('Log não gravado:', r.error.message);
  const cfg = state.settings.audit || {};
  if (!on('logs') || !SNOWFLAKE.test(cfg.channel_id || '')) return;
  const ch = client.channels.cache.get(cfg.channel_id);
  if (!ch || !ch.isTextBased()) {
    logErr('Canal de logs não encontrado ou sem permissão de visualização:', cfg.channel_id);
    return;
  }
  await ch.send({
    embeds: [new EmbedBuilder().setTitle(clip(category, 60)).setDescription(clip(text, 2000)).setTimestamp()],
    allowedMentions: { parse: [] }
  }).catch(e => logErr('Canal de logs falhou:', e.message));
}

function isStaffMember(member) {
  if (!member) return false;
  if (member.permissions.has(PermissionFlagsBits.Administrator)) return true;
  const ids = (state.settings.tickets && state.settings.tickets.support_role_ids) || [];
  return ids.some(id => member.roles.cache.has(id));
}

async function sendWelcome(member) {
  if (!on('welcome')) return;
  const cfg = state.settings.welcome || {};
  if (SNOWFLAKE.test(cfg.role_id || '')) {
    await member.roles.add(cfg.role_id, 'Boas-vindas automáticas').catch(e => logErr('Cargo de boas-vindas falhou:', e.message));
  }
  if (!SNOWFLAKE.test(cfg.channel_id || '')) return;
  const ch = client.channels.cache.get(cfg.channel_id);
  if (!ch || !ch.isTextBased()) return;
  const text = clip(cfg.message || 'Bem-vindo(a), {usuario}!', 1500).replace(/\{usuario\}/g, '<@' + member.id + '>');
  await ch.send({ content: text, allowedMentions: { users: [member.id] } }).catch(e => logErr('Boas-vindas falhou:', e.message));
}

const fold = s => String(s || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '');

const LEET = { '0': 'o', '1': 'i', '3': 'e', '4': 'a', '5': 's', '7': 't', '@': 'a', '$': 's', '!': 'i', '+': 't' };

function unleet(s) {
  return String(s || '').replace(/[013457@$!+]/g, c => LEET[c]);
}

function escapeRe(s) {
  return s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function bannedHit(content, words) {
  const banned = words.map(w => fold(unleet(w)).replace(/[^a-z]/g, '')).filter(Boolean);
  if (!banned.length) return false;
  const folded = fold(unleet(content));
  const letters = folded.replace(/[^a-z]/g, '');
  if (banned.some(w => letters.includes(w))) return true;
  const tokens = folded.split(/[^a-z#*]+/).filter(Boolean);
  for (let i = 0; i < tokens.length; i++) {
    let joined = '';
    for (let j = i; j < Math.min(tokens.length, i + 5); j++) {
      joined += tokens[j];
      if (!/[#*]/.test(joined)) continue;
      const literal = joined.replace(/[#*]/g, '');
      if (literal.length < 3) continue;
      const pattern = joined
        .split(/([#*]+)/)
        .map(part => (/^[#*]+$/.test(part) ? '[a-z]{1,12}' : escapeRe(part)))
        .join('');
      const re = new RegExp('^' + pattern + '$');
      if (banned.some(w => re.test(w))) return true;
    }
  }
  return false;
}

async function logMod(message, type, reason, status) {
  const r = await db.from('mod_logs').insert({
    type,
    target_id: message.author.id,
    target_name: clip(message.author.username, 100),
    mod_id: null,
    mod_name: 'AutoMod',
    reason: clip(reason + ' em #' + (message.channel.name || '?'), 500),
    status
  });
  if (r.error) logErr('Log do AutoMod não gravado:', r.error.message);
}

async function warnRoleIds() {
  const rows = ok(await db.from('roles').select('id,name'));
  const map = {};
  for (const n of [1, 2, 3]) {
    const want = fold('Advertência ' + n + '/3');
    const hit = rows.find(r => fold(r.name) === want);
    if (hit) map[n] = hit.id;
  }
  return map;
}

async function warnCount(memberId) {
  const r = await db.from('mod_logs')
    .select('id', { count: 'exact', head: true })
    .eq('target_id', memberId)
    .eq('type', 'Advertência')
    .eq('mod_name', 'AutoMod');
  if (r.error) throw r.error;
  return r.count || 0;
}

async function applyWarning(message, reasonLabel) {
  const member = message.member;
  const prior = await warnCount(message.author.id);
  const shown = prior + 1;
  const n = Math.min(shown, 3);
  const roles = await warnRoleIds();
  if (!roles[1] || !roles[2] || !roles[3]) {
    logErr('Cargos de advertência ausentes: crie Advertência 1/3, 2/3 e 3/3 no Discord.');
  }
  if (member) {
    const others = Object.entries(roles)
      .filter(([k]) => Number(k) !== n)
      .map(([, id]) => id)
      .filter(id => member.roles.cache.has(id));
    if (others.length) await member.roles.remove(others, 'AutoMod: atualiza advertência').catch(e => logErr('Remoção de advertência falhou:', e.message));
    if (roles[n] && !member.roles.cache.has(roles[n])) {
      await member.roles.add(roles[n], 'AutoMod: advertência ' + n + '/3').catch(e => logErr('Cargo de advertência falhou:', e.message));
    }
    if (n < 3) {
      await member.timeout(3 * 60000, 'AutoMod: ' + reasonLabel).catch(e => logErr('Timeout de advertência falhou:', e.message));
    } else {
      await member.kick('AutoMod: 3ª advertência').catch(e => logErr('Expulsão por advertência falhou:', e.message));
      await db.from('members').update({ active: false, status: 'offline' }).eq('id', message.author.id);
    }
  }
  const status = n < 3 ? 'Ativo' : 'Concluído';
  await logMod(message, 'Advertência', reasonLabel + ' (advertência ' + shown + '/3)', status);
  await audit('AutoMod', reasonLabel + ' de ' + message.author.username + ' (advertência ' + n + '/3) em #' + (message.channel.name || '?'));
}

async function automodCore(message, editing) {
  if (!on('automod')) return;
  const cfg = state.settings.automod || {};
  const content = message.content || '';
  if (cfg.block_invites !== false && INVITE.test(content)) {
    await message.delete().catch(e => logErr('Mensagem não apagada:', e.message));
    await applyWarning(message, 'Convite de outro servidor');
    return;
  }
  if (bannedHit(content, cfg.words || [])) {
    await message.delete().catch(e => logErr('Mensagem não apagada:', e.message));
    await applyWarning(message, 'Palavra proibida');
    return;
  }
  if (editing) return;
  const now = Date.now();
  const limit = cfg.spam_limit || 5;
  const win = (cfg.spam_seconds || 5) * 1000;
  const arr = (state.spam.get(message.author.id) || []).filter(t => now - t < win);
  arr.push(now);
  state.spam.set(message.author.id, arr);
  if (arr.length < limit) return;
  state.spam.delete(message.author.id);
  await message.delete().catch(e => logErr('Mensagem não apagada:', e.message));
  let punished = true;
  if (message.member) {
    punished = await message.member.timeout(5 * 60000, 'AutoMod: spam')
      .then(() => true)
      .catch(e => {
        logErr('Timeout do AutoMod falhou:', e.message);
        return false;
      });
  }
  const label = punished ? 'Spam' : 'Spam (timeout não aplicado)';
  await logMod(message, 'Timeout', label, punished ? 'Ativo' : 'Registrado');
  await audit('AutoMod', label + ' de ' + message.author.username + ' em #' + (message.channel.name || '?'));
}

let autoQueue = Promise.resolve();
function automod(message, editing) {
  autoQueue = autoQueue
    .then(() => automodCore(message, editing))
    .catch(e => logErr('AutoMod falhou:', e.message));
  return autoQueue;
}

const TICKET_MAX_TYPES = 25;
const SUPPORT_PERMS = [PermissionFlagsBits.ViewChannel, PermissionFlagsBits.SendMessages, PermissionFlagsBits.ReadMessageHistory];

function ticketTypes() {
  const cfg = state.settings.tickets || {};
  return (Array.isArray(cfg.types) ? cfg.types : [])
    .filter(t => t && t.enabled !== false && clip(t.label, 100) && clip(t.id, 40) && SNOWFLAKE.test(t.category_id || ''))
    .slice(0, TICKET_MAX_TYPES);
}

function supportRoles() {
  const cfg = state.settings.tickets || {};
  return (cfg.support_role_ids || []).filter(x => SNOWFLAKE.test(x));
}

function ticketWelcome(openerId, support, type, text) {
  const embed = new EmbedBuilder()
    .setTitle('Ticket: ' + clip(type.label, 200))
    .setDescription(clip(text || 'Explique o motivo e aguarde a equipe.', 1000))
    .setColor(0x8b5cf6);
  const row = new ActionRowBuilder().addComponents(
    new ButtonBuilder().setCustomId('ticket:claim').setLabel('Assumir').setStyle(ButtonStyle.Secondary),
    new ButtonBuilder().setCustomId('ticket:close').setLabel('Fechar').setStyle(ButtonStyle.Danger)
  );
  const mentions = ['<@' + openerId + '>'].concat(support.map(x => '<@&' + x + '>')).join(' ');
  return {
    content: mentions,
    embeds: [embed],
    components: [row],
    allowedMentions: { users: [openerId], roles: support }
  };
}

async function openTicket(i, typeId) {
  if (!on('tickets')) return i.reply({ content: 'O sistema de tickets está desligado.', flags: MessageFlags.Ephemeral });
  const type = ticketTypes().find(t => t.id === typeId);
  if (!type) return i.reply({ content: 'Este tipo de ticket não está disponível.', flags: MessageFlags.Ephemeral });
  await i.deferReply({ flags: MessageFlags.Ephemeral });
  const existing = [...state.ticketChannels.values()].find(t => t.opener_id === i.user.id);
  if (existing) return i.editReply('Você já tem um ticket aberto: <#' + existing.channel_id + '>.');
  const support = supportRoles();
  const base = clip(i.user.username, 30).toLowerCase().replace(/[^a-z0-9-]/g, '-') || 'usuario';
  const name = clip('ticket-' + type.id + '-' + base, 100);
  const overwrites = [
    { id: i.guild.id, deny: [PermissionFlagsBits.ViewChannel] },
    { id: i.user.id, allow: SUPPORT_PERMS },
    { id: client.user.id, allow: [...SUPPORT_PERMS, PermissionFlagsBits.ManageChannels] }
  ];
  for (const rid of support) overwrites.push({ id: rid, allow: SUPPORT_PERMS });
  const channel = await i.guild.channels.create({
    name,
    type: ChannelType.GuildText,
    parent: type.category_id,
    permissionOverwrites: overwrites,
    topic: clip('Ticket ' + type.label + ' de ' + i.user.id, 1024),
    reason: 'Ticket aberto por ' + i.user.username
  });
  const row = ok(await db.from('tickets').insert({
    title: clip(type.label + ' de ' + i.user.username, 200),
    user_name: clip(i.user.username, 100),
    user_id: i.user.id,
    category: clip(type.label, 60),
    priority: 'Média',
    status: 'Aberto',
    staff_name: 'Não atribuído',
    channel_id: channel.id,
    opener_id: i.user.id,
    type_id: type.id
  }).select('id,channel_id,opener_id,staff_name,status').single());
  state.ticketChannels.set(channel.id, row);
  await channel.send(ticketWelcome(i.user.id, support, type, state.settings.tickets && state.settings.tickets.open_message));
  await audit('Tickets', 'Ticket ' + type.label + ' aberto por ' + i.user.username + ' em #' + channel.name);
  return i.editReply('Ticket criado: <#' + channel.id + '>');
}

async function claimTicket(i) {
  const t = state.ticketChannels.get(i.channelId);
  if (!t) return i.reply({ content: 'Este canal não é um ticket aberto.', flags: MessageFlags.Ephemeral });
  if (!isStaffMember(i.member)) return i.reply({ content: 'Somente a equipe de suporte pode assumir tickets.', flags: MessageFlags.Ephemeral });
  const name = clip(i.member.displayName || i.user.username, 100);
  ok(await db.from('tickets').update({ staff_name: name, status: 'Em andamento' }).eq('id', t.id));
  t.staff_name = name;
  t.status = 'Em andamento';
  await i.reply({ content: name + ' assumiu este ticket.' });
  await audit('Tickets', name + ' assumiu o ticket em #' + i.channel.name);
}

async function closeTicket(i) {
  const t = state.ticketChannels.get(i.channelId);
  if (!t) return i.reply({ content: 'Este canal não é um ticket aberto.', flags: MessageFlags.Ephemeral });
  if (!isStaffMember(i.member) && i.user.id !== t.opener_id) {
    return i.reply({ content: 'Somente o autor do ticket ou a equipe pode fechá-lo.', flags: MessageFlags.Ephemeral });
  }
  ok(await db.from('tickets').update({ status: 'Encerrado' }).eq('id', t.id));
  state.ticketChannels.delete(i.channelId);
  await i.reply({ content: 'Ticket encerrado.' });
  await audit('Tickets', 'Ticket encerrado em #' + i.channel.name + ' por ' + i.user.username);
  await closeManagedChannel(i.channel, ticketRules().closeMode);
}

async function sendPanel(channel, types, text) {
  const embed = new EmbedBuilder().setTitle('Central de atendimento').setDescription(text).setColor(0x8b5cf6);
  const menu = new StringSelectMenuBuilder()
    .setCustomId('ticket:type')
    .setPlaceholder('Escolha o tipo de atendimento')
    .addOptions(types.map(t => new StringSelectMenuOptionBuilder()
      .setLabel(clip(t.label, 100))
      .setValue(t.id)
      .setDescription(clip(t.description || 'Abrir ticket', 100))));
  return channel.send({
    embeds: [embed],
    components: [new ActionRowBuilder().addComponents(menu)],
    allowedMentions: { parse: [] }
  });
}

async function ensurePanel(force) {
  if (!on('tickets')) return;
  const cfg = state.settings.tickets || {};
  if (!SNOWFLAKE.test(cfg.panel_channel_id || '')) return;
  const types = ticketTypes();
  if (!types.length) return;
  const text = clip(cfg.open_message || 'Escolha o tipo de atendimento abaixo.', 1000);
  const hash = JSON.stringify([types.map(t => [t.id, t.label, t.description || '', t.category_id]), text]);
  const prev = state.panelState || {};
  if (!force && prev.hash === hash && prev.channel_id === cfg.panel_channel_id && prev.message_id) return;
  const ch = client.channels.cache.get(cfg.panel_channel_id);
  if (!ch || !ch.isTextBased()) return;
  if (prev.message_id && prev.channel_id) {
    const old = client.channels.cache.get(prev.channel_id);
    if (old && old.isTextBased()) await old.messages.delete(prev.message_id).catch(() => {});
  }
  const msg = await sendPanel(ch, types, text);
  const value = { message_id: msg.id, channel_id: ch.id, hash };
  ok(await db.from('bot_settings').upsert({ key: 'ticket_panel', value, updated_at: stamp() }));
  state.panelState = value;
  log('Painel de tickets publicado em', ch.name);
}

async function publishTicketPanel(i) {
  if (!i.memberPermissions || !i.memberPermissions.has(PermissionFlagsBits.Administrator)) {
    return i.reply({ content: 'Somente administradores podem publicar o painel.', flags: MessageFlags.Ephemeral });
  }
  const cfg = state.settings.tickets || {};
  if (!SNOWFLAKE.test(cfg.panel_channel_id || '')) {
    return i.reply({ content: 'Escolha o canal do painel no site.', flags: MessageFlags.Ephemeral });
  }
  if (!ticketTypes().length) {
    return i.reply({ content: 'Cadastre pelo menos um tipo de ticket no site, com categoria.', flags: MessageFlags.Ephemeral });
  }
  await ensurePanel(true);
  return i.reply({ content: 'Painel publicado em <#' + cfg.panel_channel_id + '>.', flags: MessageFlags.Ephemeral });
}

function closeChannel(channel, note) {
  return channel.send({ content: note + '. Este canal será removido em 5 segundos.', allowedMentions: { parse: [] } })
    .catch(() => {})
    .then(() => {
      setTimeout(() => {
        channel.delete(note).catch(e => logErr('Canal de ticket não removido:', e.message));
      }, 5000);
    });
}

async function deliverStaffMessages() {
  const rows = ok(await db.from('ticket_messages')
    .select('id,sender_name,body,ticket_id,tickets(channel_id)')
    .eq('delivered', false)
    .eq('sender_kind', 'staff')
    .order('created_at', { ascending: true })
    .limit(50));
  for (const r of rows) {
    const chId = r.tickets ? r.tickets.channel_id : null;
    const ch = chId ? client.channels.cache.get(chId) : null;
    if (ch && ch.isTextBased()) {
      await ch.send({
        content: '**' + clip(r.sender_name, 40) + '** (painel): ' + clip(r.body, 1800),
        allowedMentions: { parse: [] }
      }).catch(e => logErr('Mensagem do painel não enviada:', e.message));
    }
    await db.from('ticket_messages').update({ delivered: true }).eq('id', r.id);
  }
}

const verifyAttempts = new Map();

async function publishVerifyPanels() {
  const rows = ok(await db.from('verify_panels').select('*').eq('status', 'pendente').limit(10));
  for (const p of rows) {
    try {
      let target;
      if (p.target_type === 'member') {
        target = await client.users.fetch(p.member_id).catch(() => null);
        if (!target) throw new Error('Membro não encontrado.');
      } else {
        target = client.channels.cache.get(p.channel_id);
        if (!target || !target.isTextBased()) throw new Error('Canal inválido ou sem permissão de visualização.');
      }
      const embed = new EmbedBuilder()
        .setTitle(clip(p.title || p.name, 256))
        .setDescription(clip(p.description || 'Clique no botão e informe o código.', 4000))
        .setColor(validHex(p.color) ? parseInt(p.color.slice(1), 16) : 0x8b5cf6);
      if (p.footer) embed.setFooter({ text: clip(p.footer, 2048) });
      const row = new ActionRowBuilder().addComponents(
        new ButtonBuilder().setCustomId('verify:' + p.id).setLabel('Verificar').setStyle(ButtonStyle.Success)
      );
      const msg = await target.send({ embeds: [embed], components: [row], allowedMentions: { parse: [] } })
        .catch(e => { throw new Error('Envio falhou (privado fechado?): ' + e.message); });
      ok(await db.from('verify_panels').update({ status: 'enviado', message_id: msg.id, error: null }).eq('id', p.id));
      log('Painel de verificação enviado:', p.id);
    } catch (err) {
      logErr('Painel de verificação falhou:', p.id, err.message);
      await db.from('verify_panels').update({ status: 'erro', error: clip(err.message, 500) }).eq('id', p.id);
    }
  }
}

async function verifyButton(i) {
  const id = i.customId.split(':')[1];
  const modal = new ModalBuilder().setCustomId('verify_modal:' + id).setTitle('Verificação');
  modal.addComponents(
    new ActionRowBuilder().addComponents(
      new TextInputBuilder()
        .setCustomId('code')
        .setLabel('Código')
        .setStyle(TextInputStyle.Short)
        .setRequired(true)
        .setMaxLength(64)
    )
  );
  return i.showModal(modal);
}

async function verifySubmit(i) {
  const id = i.customId.split(':')[1];
  await i.deferReply({ flags: MessageFlags.Ephemeral });
  const key = i.user.id;
  const now = Date.now();
  const hist = (verifyAttempts.get(key) || []).filter(t => now - t < 600000);
  if (hist.length >= 5) return i.editReply('Muitas tentativas. Aguarde 10 minutos.');
  if (!/^\d+$/.test(id)) return i.editReply('Este painel não está disponível.');
  const p = ok(await db.from('verify_panels').select('*').eq('id', id).maybeSingle());
  if (!p || p.status !== 'enviado') return i.editReply('Este painel não está disponível.');
  const typed = clip(i.fields.getTextInputValue('code'), 64);
  if (typed.toLowerCase() !== String(p.code).toLowerCase()) {
    hist.push(now);
    verifyAttempts.set(key, hist);
    return i.editReply('Código inválido.');
  }
  verifyAttempts.delete(key);
  const guild = client.guilds.cache.get(CFG.guildId);
  if (!guild) return i.editReply('Servidor indisponível no momento.');
  const member = await guild.members.fetch(i.user.id);
  if (member.roles.cache.has(p.role_id)) return i.editReply('Você já está verificado.');
  await member.roles.add(p.role_id, 'Verificação por painel ' + p.name);
  await audit('Verificação', i.user.username + ' verificou-se pelo painel ' + p.name);
  return i.editReply('Verificado. O cargo foi aplicado.');
}


function menuCfg() {
  const c = state.settings.ticket_menu || {};
  const types = (Array.isArray(c.types) ? c.types : []).filter(t => t && clip(t.label, 80) && clip(t.id, 20)).slice(0, 5);
  return Object.assign({}, c, { types });
}

function isStaffFor(member, cfg) {
  if (!member) return false;
  if (member.permissions.has(PermissionFlagsBits.Administrator)) return true;
  return SNOWFLAKE.test(cfg.staff_role_id || '') && member.roles.cache.has(cfg.staff_role_id);
}

async function ensureMenuPanel(force) {
  const cfg = menuCfg();
  if (!SNOWFLAKE.test(cfg.channel_id || '') || !cfg.types.length || !SNOWFLAKE.test(cfg.category_id || '') || !SNOWFLAKE.test(cfg.staff_role_id || '')) return;
  const hash = JSON.stringify([cfg.channel_id, cfg.title, cfg.description, cfg.color, cfg.footer, cfg.types]);
  const prev = state.settings.ticket_menu_state || {};
  if (!force && prev.hash === hash && prev.message_id) return;
  const ch = client.channels.cache.get(cfg.channel_id);
  if (!ch || !ch.isTextBased()) return;
  if (prev.message_id && prev.channel_id) {
    const old = client.channels.cache.get(prev.channel_id);
    if (old && old.isTextBased()) await old.messages.delete(prev.message_id).catch(() => {});
  }
  const embed = new EmbedBuilder()
    .setTitle(clip(cfg.title || 'Atendimento', 256))
    .setDescription(clip(cfg.description || 'Escolha um tipo de atendimento.', 4000))
    .setColor(validHex(cfg.color) ? parseInt(cfg.color.slice(1), 16) : 0x8b5cf6);
  if (cfg.footer) embed.setFooter({ text: clip(cfg.footer, 2048) });
  const menu = new StringSelectMenuBuilder()
    .setCustomId('tmenu:type')
    .setPlaceholder('Escolha o tipo de atendimento')
    .addOptions(cfg.types.map(t => new StringSelectMenuOptionBuilder()
      .setLabel(clip(t.label, 100))
      .setValue(String(t.id))
      .setDescription(clip(t.description || 'Abrir ticket', 100))));
  const msg = await ch.send({ embeds: [embed], components: [new ActionRowBuilder().addComponents(menu)], allowedMentions: { parse: [] } });
  const value = { message_id: msg.id, channel_id: ch.id, hash };
  ok(await db.from('bot_settings').upsert({ key: 'ticket_menu_state', value, updated_at: stamp() }));
  state.settings.ticket_menu_state = value;
  log('Painel de tickets (menu) publicado em', ch.name);
}

async function openMenuTicketFor(userId) {
  return ok(await db.from('tickets').select('id,channel_id').eq('opener_id', userId).eq('source', 'menu').neq('status', 'Encerrado').limit(1));
}

async function menuSelectType(i) {
  const cfg = menuCfg();
  const type = cfg.types.find(t => String(t.id) === i.values[0]);
  if (!type) return i.reply({ content: 'Este tipo não está disponível.', flags: MessageFlags.Ephemeral });
  const open = await openMenuTicketFor(i.user.id);
  if (open.length) return i.reply({ content: 'Você já tem um ticket aberto: <#' + open[0].channel_id + '>.', flags: MessageFlags.Ephemeral });
  const modal = new ModalBuilder().setCustomId('tmenu:reason:' + type.id).setTitle(clip(type.label, 45));
  modal.addComponents(new ActionRowBuilder().addComponents(
    new TextInputBuilder().setCustomId('reason').setLabel('Motivo do ticket').setStyle(TextInputStyle.Paragraph).setRequired(true).setMaxLength(500)
  ));
  return i.showModal(modal);
}

async function menuCreateTicket(i, typeId) {
  const cfg = menuCfg();
  const type = cfg.types.find(t => String(t.id) === typeId);
  if (!type) return i.reply({ content: 'Este tipo não está disponível.', flags: MessageFlags.Ephemeral });
  await i.deferReply({ flags: MessageFlags.Ephemeral });
  const open = await openMenuTicketFor(i.user.id);
  if (open.length) return i.editReply('Você já tem um ticket aberto: <#' + open[0].channel_id + '>.');
  const reason = clip(i.fields.getTextInputValue('reason'), 500);
  const base = clip(i.user.username, 30).toLowerCase().replace(/[^a-z0-9-]/g, '-') || 'usuario';
  const channel = await i.guild.channels.create({
    name: clip('ticket-' + base + '-' + Date.now().toString(36).slice(-4), 100),
    type: ChannelType.GuildText,
    parent: cfg.category_id,
    permissionOverwrites: [
      { id: i.guild.id, deny: [PermissionFlagsBits.ViewChannel] },
      { id: i.user.id, allow: [PermissionFlagsBits.ViewChannel, PermissionFlagsBits.SendMessages, PermissionFlagsBits.ReadMessageHistory] },
      { id: cfg.staff_role_id, allow: [PermissionFlagsBits.ViewChannel, PermissionFlagsBits.SendMessages, PermissionFlagsBits.ReadMessageHistory] },
      { id: client.user.id, allow: [PermissionFlagsBits.ViewChannel, PermissionFlagsBits.SendMessages, PermissionFlagsBits.ReadMessageHistory, PermissionFlagsBits.ManageChannels] }
    ],
    reason: 'Ticket de ' + i.user.username
  });
  const row = ok(await db.from('tickets').insert({
    title: clip(type.label + ' de ' + i.user.username, 200),
    user_name: clip(i.user.username, 100),
    user_id: i.user.id,
    opener_id: i.user.id,
    category: clip(type.label, 60),
    priority: 'Média',
    status: 'Aberto',
    staff_name: 'Não atribuído',
    channel_id: channel.id,
    type_id: String(type.id),
    source: 'menu',
    reason,
    last_activity_at: stamp()
  }).select('id,channel_id,opener_id,staff_name,status,type_id,reason').single());
  state.ticketChannels.set(channel.id, row);
  const embed = new EmbedBuilder()
    .setTitle('Ticket: ' + clip(type.label, 200))
    .setDescription('**Motivo:** ' + reason)
    .addFields(
      { name: 'Aberto por', value: '<@' + i.user.id + '>', inline: true },
      { name: 'Assumido por', value: 'Ninguém ainda', inline: true }
    )
    .setColor(0x8b5cf6);
  const buttons = new ActionRowBuilder().addComponents(
    new ButtonBuilder().setCustomId('tmenu:claim:' + row.id).setLabel('Assumir').setStyle(ButtonStyle.Success),
    new ButtonBuilder().setCustomId('tmenu:close:' + row.id).setLabel('Fechar').setStyle(ButtonStyle.Danger)
  );
  await channel.send({
    content: '<@' + i.user.id + '> <@&' + cfg.staff_role_id + '>',
    embeds: [embed],
    components: [buttons],
    allowedMentions: { users: [i.user.id], roles: [cfg.staff_role_id] }
  });
  await audit('Tickets', 'Ticket ' + type.label + ' aberto por ' + i.user.username + ' em #' + channel.name);
  return i.editReply('Ticket criado: <#' + channel.id + '>');
}

async function menuClaim(i, ticketId) {
  const cfg = menuCfg();
  if (!isStaffFor(i.member, cfg)) return i.reply({ content: 'Somente a equipe pode assumir tickets.', flags: MessageFlags.Ephemeral });
  const row = ok(await db.from('tickets').select('id,status,staff_id').eq('id', ticketId).maybeSingle());
  if (!row || row.status === 'Encerrado') return i.reply({ content: 'Este ticket não está mais aberto.', flags: MessageFlags.Ephemeral });
  if (row.staff_id && row.staff_id !== i.user.id) return i.reply({ content: 'Este ticket já foi assumido por outro membro.', flags: MessageFlags.Ephemeral });
  const name = clip(i.member.displayName || i.user.username, 100);
  ok(await db.from('tickets').update({ staff_id: i.user.id, staff_name: name, status: 'Em andamento' }).eq('id', ticketId));
  const old = i.message.embeds[0];
  const embed = EmbedBuilder.from(old).setFields(
    { name: 'Aberto por', value: old.fields[0].value, inline: true },
    { name: 'Assumido por', value: '<@' + i.user.id + '>', inline: true }
  );
  await i.update({ embeds: [embed], components: i.message.components });
  await audit('Tickets', name + ' assumiu o ticket #' + i.channel.name);
}

async function buildTranscript(channel) {
  const all = [];
  let before;
  for (let page = 0; page < 10; page++) {
    const batch = await channel.messages.fetch({ limit: 100, before });
    if (!batch.size) break;
    all.push(...batch.values());
    before = batch.last().id;
    if (batch.size < 100) break;
  }
  all.reverse();
  return all.map(m => {
    const time = m.createdAt.toISOString().replace('T', ' ').slice(0, 19);
    const author = (m.author ? (m.author.bot ? '[BOT] ' : '') + m.author.username : 'desconhecido');
    const content = m.content || '';
    const files = m.attachments.size ? ' [anexos: ' + [...m.attachments.values()].map(x => x.url).join(', ') + ']' : '';
    const embeds = m.embeds.length ? ' [embed]' : '';
    return '[' + time + '] ' + author + ': ' + content + files + embeds;
  }).join('\n');
}

async function menuClose(i, ticketId) {
  const cfg = menuCfg();
  const row = ok(await db.from('tickets').select('*').eq('id', ticketId).maybeSingle());
  if (!row || row.status === 'Encerrado') return i.reply({ content: 'Este ticket já está encerrado.', flags: MessageFlags.Ephemeral });
  if (!isStaffFor(i.member, cfg) && i.user.id !== row.opener_id) {
    return i.reply({ content: 'Somente o autor do ticket ou a equipe pode fechá-lo.', flags: MessageFlags.Ephemeral });
  }
  ok(await db.from('tickets').update({ status: 'Encerrado', closed_at: stamp(), closed_by: clip(i.user.username, 100) }).eq('id', ticketId));
  state.ticketChannels.delete(i.channelId);
  await i.reply({ content: 'Ticket encerrado. Gerando o transcript e removendo o canal em 5 segundos.' });
  await audit('Tickets', 'Ticket encerrado em #' + i.channel.name + ' por ' + i.user.username);

  const logsCh = SNOWFLAKE.test(cfg.logs_channel_id || '') ? client.channels.cache.get(cfg.logs_channel_id) : null;
  if (logsCh && logsCh.isTextBased()) {
    const transcript = await buildTranscript(i.channel).catch(e => {
      logErr('Transcript falhou:', e.message);
      return 'Falha ao gerar o transcript: ' + e.message;
    });
    const file = new AttachmentBuilder(Buffer.from(transcript, 'utf8'), { name: 'transcript-' + ticketId + '.txt' });
    await logsCh.send({
      embeds: [new EmbedBuilder()
        .setTitle('Ticket encerrado')
        .setColor(0x8b5cf6)
        .addFields(
          { name: 'Tipo', value: clip(row.category || '-', 100), inline: true },
          { name: 'Aberto por', value: row.opener_id ? '<@' + row.opener_id + '>' : '-', inline: true },
          { name: 'Assumido por', value: clip(row.staff_name || 'Ninguém', 100), inline: true },
          { name: 'Fechado por', value: clip(i.user.username, 100), inline: true },
          { name: 'Motivo', value: clip(row.reason || '-', 1000) }
        )
        .setTimestamp()],
      files: [file],
      allowedMentions: { parse: [] }
    }).catch(e => logErr('Log de ticket falhou:', e.message));
  }

  if (row.opener_id) {
    const user = await client.users.fetch(row.opener_id).catch(() => null);
    if (user) {
      const rate = new StringSelectMenuBuilder()
        .setCustomId('tmenu:rate:' + ticketId)
        .setPlaceholder('Avalie o atendimento')
        .addOptions([1, 2, 3, 4, 5].map(n => new StringSelectMenuOptionBuilder()
          .setLabel(n + (n === 1 ? ' estrela' : ' estrelas'))
          .setValue(String(n))));
      const who = row.staff_name && row.staff_name !== 'Não atribuído' ? row.staff_name : 'quem atendeu';
      await user.send({
        content: 'Seu ticket foi encerrado. Como você avalia o atendimento de ' + who + '?',
        components: [new ActionRowBuilder().addComponents(rate)]
      }).catch(e => logErr('Avaliação não enviada:', e.message));
    }
  }

  setTimeout(() => {
    i.channel.delete('Ticket encerrado').catch(e => logErr('Canal de ticket não removido:', e.message));
  }, 5000);
}

async function menuRate(i, ticketId) {
  const rating = Number(i.values[0]);
  const row = ok(await db.from('tickets').select('id,rating,staff_name,opener_id').eq('id', ticketId).maybeSingle());
  if (!row) return i.update({ content: 'Avaliação indisponível.', components: [] });
  if (row.rating) return i.update({ content: 'Você já avaliou este atendimento.', components: [] });
  ok(await db.from('tickets').update({ rating }).eq('id', ticketId));
  const cfg = menuCfg();
  const ev = SNOWFLAKE.test(cfg.eval_channel_id || '') ? client.channels.cache.get(cfg.eval_channel_id) : null;
  if (ev && ev.isTextBased()) {
    await ev.send({
      embeds: [new EmbedBuilder()
        .setTitle('Avaliação de atendimento')
        .setColor(0x8b5cf6)
        .addFields(
          { name: 'Staff', value: clip(row.staff_name || 'Ninguém', 100), inline: true },
          { name: 'Nota', value: '\u2605'.repeat(rating) + '\u2606'.repeat(5 - rating), inline: true },
          { name: 'Cliente', value: '<@' + row.opener_id + '>', inline: true }
        )
        .setTimestamp()],
      allowedMentions: { parse: [] }
    }).catch(e => logErr('Avaliação não publicada:', e.message));
  }
  return i.update({ content: 'Obrigado pela avaliação!', components: [] });
}

async function registerCommands() {
  const guild = await client.guilds.fetch(CFG.guildId);
  await guild.commands.set([]);
}

client.once('ready', async c => {
  log('Gateway online como', c.user.tag);
  try {
    await registerCommands();
    log('Comandos registrados.');
  } catch (err) {
    logErr('Comandos falharam:', err.message);
  }
  await cycle();
  setInterval(cycle, CFG.cycleMs);
});

client.on('presenceUpdate', (oldP, newP) => {
  const p = newP || oldP;
  if (!p || !p.guild || p.guild.id !== CFG.guildId || !p.userId) return;
  const st = newP && newP.status ? newP.status : 'offline';
  presenceMap.set(p.userId, PRESENCE.has(st) ? st : 'offline');
  presenceDirty.add(p.userId);
});

client.on('guildMemberAdd', async member => {
  if (member.guild.id !== CFG.guildId || member.user.bot) return;
  try {
    const now = Date.now();
    const cfg = state.settings.antiraid || {};
    const win = (cfg.seconds || 15) * 1000;
    state.joins = state.joins.filter(t => now - t < win);
    state.joins.push(now);
    if (on('antiraid') && state.joins.length >= (cfg.joins || 10) && state.lockdownUntil < now) {
      state.lockdownUntil = now + (cfg.lockdown_minutes || 10) * 60000;
      await audit('Anti-Raid', 'Modo bloqueio ativado após ' + state.joins.length + ' entradas em pouco tempo.');
    }
    if (on('antiraid') && state.lockdownUntil > now) {
      await member.kick('Anti-Raid: modo bloqueio ativo').catch(e => logErr('Expulsão no bloqueio falhou:', e.message));
      await audit('Anti-Raid', 'Entrada bloqueada: ' + member.user.username);
      return;
    }
    await audit('Entrada', member.user.username + ' entrou no servidor.');
    await sendWelcome(member);
  } catch (err) {
    logErr('Entrada de membro falhou:', err.message);
  }
});

client.on('guildMemberRemove', async member => {
  if (member.guild.id !== CFG.guildId || member.user.bot) return;
  await audit('Saída', member.user.username + ' saiu do servidor.').catch(e => logErr('Log de saída falhou:', e.message));
});

client.on('guildBanAdd', async ban => {
  if (ban.guild.id !== CFG.guildId) return;
  await audit('Banimento', ban.user.username + ' foi banido.').catch(e => logErr('Log de banimento falhou:', e.message));
});

client.on('messageDelete', async message => {
  if (!message.guild || message.guild.id !== CFG.guildId) return;
  if (message.author && message.author.bot) return;
  if (state.ticketChannels.has(message.channelId)) return;
  const who = message.author ? message.author.username : 'desconhecido';
  const text = clip(message.content || '[sem texto]', 200);
  await audit('Mensagens', 'Mensagem apagada em #' + (message.channel ? message.channel.name : '?') + ' por ' + who + ': ' + text)
    .catch(e => logErr('Log de mensagem falhou:', e.message));
});

client.on('channelCreate', async channel => {
  if (!channel.guild || channel.guild.id !== CFG.guildId || channel.name.startsWith('ticket-')) return;
  await audit('Canais', 'Canal criado: #' + channel.name).catch(e => logErr('Log de canal falhou:', e.message));
});

client.on('channelDelete', async channel => {
  if (!channel.guild || channel.guild.id !== CFG.guildId || channel.name.startsWith('ticket-')) return;
  await audit('Canais', 'Canal excluído: #' + channel.name).catch(e => logErr('Log de canal falhou:', e.message));
});

client.on('roleCreate', async role => {
  if (role.guild.id !== CFG.guildId) return;
  await audit('Cargos', 'Cargo criado: ' + role.name).catch(e => logErr('Log de cargo falhou:', e.message));
});

client.on('roleDelete', async role => {
  if (role.guild.id !== CFG.guildId) return;
  await audit('Cargos', 'Cargo excluído: ' + role.name).catch(e => logErr('Log de cargo falhou:', e.message));
});

client.on('messageCreate', async message => {
  if (!message.guild || message.guild.id !== CFG.guildId || message.author.bot) return;
  try {
    const ticket = state.ticketChannels.get(message.channelId);
    if (ticket) {
      const staff = isStaffMember(message.member);
      const name = clip(message.author.username, 100);
      const update = {
        last_activity_at: stamp(),
        last_sender_id: message.author.id,
        last_sender_name: name,
        warned_at: null
      };
      if (!ticket.opener_id && !staff) {
        update.opener_id = message.author.id;
        update.user_name = name;
        ticket.opener_id = message.author.id;
      }
      ticket.last_sender_id = message.author.id;
      ticket.warned_at = null;
      const u = await db.from('tickets').update(update).eq('id', ticket.id);
      if (u.error) logErr('Atividade do ticket não gravada:', u.error.message);
      const r = await db.from('ticket_messages').insert({
        ticket_id: ticket.id,
        sender_name: name,
        sender_kind: staff ? 'staff' : 'user',
        body: clip(message.content, 1500) || '[sem texto]',
        delivered: true
      });
      if (r.error) logErr('Mensagem do ticket não gravada:', r.error.message);
    }
    if (message.member && !message.member.permissions.has(PermissionFlagsBits.ManageMessages)) {
      await automod(message);
    }
  } catch (err) {
    logErr('Processamento de mensagem falhou:', err.message);
  }
});

client.on('messageUpdate', async (oldMessage, newMessage) => {
  try {
    const m = newMessage.partial ? await newMessage.fetch() : newMessage;
    if (!m.guild || m.guild.id !== CFG.guildId || m.author.bot) return;
    if (m.member && !m.member.permissions.has(PermissionFlagsBits.ManageMessages)) {
      await automod(m, true);
    }
  } catch (err) {
    logErr('Edição não analisada:', err.message);
  }
});

client.on('interactionCreate', async i => {
  try {
    if (!i.guild) {
      if (i.isButton() && i.customId.startsWith('verify:')) return verifyButton(i);
      if (i.isModalSubmit() && i.customId.startsWith('verify_modal:')) return verifySubmit(i);
      if (i.isStringSelectMenu() && i.customId.startsWith('tmenu:rate:')) return menuRate(i, i.customId.split(':')[2]);
      return;
    }
    if (i.guild.id !== CFG.guildId) return;
    if (i.isChatInputCommand() && i.commandName === 'painel-tickets') return publishTicketPanel(i);
    if (i.isStringSelectMenu() && i.customId === 'ticket:type') return openTicket(i, i.values[0]);
    if (i.isButton() && i.customId.startsWith('verify:')) return verifyButton(i);
    if (i.isModalSubmit() && i.customId.startsWith('verify_modal:')) return verifySubmit(i);
    if (i.isStringSelectMenu() && i.customId === 'tmenu:type') return menuSelectType(i);
    if (i.isModalSubmit() && i.customId.startsWith('tmenu:reason:')) return menuCreateTicket(i, i.customId.split(':')[2]);
    if (i.isButton() && i.customId.startsWith('tmenu:claim:')) return menuClaim(i, i.customId.split(':')[2]);
    if (i.isButton() && i.customId.startsWith('tmenu:close:')) return menuClose(i, i.customId.split(':')[2]);
    if (i.isButton() && i.customId.startsWith('ticket:')) {
      const action = i.customId.split(':')[1];
      if (action === 'claim') return claimTicket(i);
      if (action === 'close') return closeTicket(i);
    }
  } catch (err) {
    logErr('Interação falhou:', err.message);
    if (i.isRepliable() && !i.replied && !i.deferred) {
      await i.reply({ content: 'Erro ao executar. Avise a administração.', flags: MessageFlags.Ephemeral }).catch(() => {});
    } else if (i.isRepliable()) {
      await i.followUp({ content: 'Erro ao executar. Avise a administração.', flags: MessageFlags.Ephemeral }).catch(() => {});
    }
  }
});

let running = false;
async function cycle() {
  if (running) return;
  running = true;
  let failed = false;
  const step = async (name, fn) => {
    try {
      await fn();
    } catch (err) {
      failed = true;
      logErr(name + ' falhou:', err.message);
    }
  };
  await step('Configurações', loadState);
  await step('Painel de tickets', () => ensurePanel(false));
  await step('Menu de tickets', () => ensureMenuPanel(false));
  await step('Canais de atendimento', scanManagedTickets);
  await step('Inatividade de tickets', checkIdleTickets);
  await step('Mensagens de tickets', deliverStaffMessages);
  await step('Presença', flushPresence);
  await step('Sincronização', syncGuild);
  await step('Fila de ações', async () => {
    await recoverStale();
    await processActions();
  });
  await step('Painéis de verificação', publishVerifyPanels);
  await step('Anúncios', processEmbeds);
  log(failed ? 'Ciclo concluído com erros.' : 'Ciclo concluído.');
  running = false;
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('nexus-bot ativo');
});
server.listen(CFG.port, () => log('Servidor de saúde na porta', CFG.port));

process.on('SIGTERM', () => {
  log('Encerrando por SIGTERM.');
  server.close();
  client.destroy();
  process.exit(0);
});
process.on('unhandledRejection', err => logErr('Promessa rejeitada:', err && err.message ? err.message : err));
client.on('error', err => logErr('Erro do cliente:', err.message));
client.on('shardError', err => logErr('Erro de conexão:', err.message));

client.login(CFG.token).catch(err => {
  logErr('Falha no login:', err.message);
  process.exit(1);
});
