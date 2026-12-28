import crypto from 'crypto';

// Rate limiting for POST /login — in-memory, resets on restart (acceptable for self-hosted)
const loginAttempts = new Map(); // ip -> { failures: number, windowStart: ms }

const PIN_MAX_AGE_MS = 15 * 60 * 1000; // Plex PIN valid for 15 minutes
const HOME_USER_PENDING_MAX_AGE_MS = 5 * 60 * 1000; // 5 minutes to complete selection
const homeUserSelections = new Map();
const pendingPlexHomeSessions = new Map();
const HOME_USER_SELECTION_TTL_MS = 15 * 1000;

function isValidPlexPinId(v) {
  const s = String(v || '').trim();
  return /^\d+$/.test(s) && s.length > 0 && s.length <= 20;
}

const RATE_LIMIT_MAX = 10;
const RATE_LIMIT_WINDOW_MS = 15 * 60 * 1000; // 15 minutes

setInterval(() => {
  const now = Date.now();
  for (const [ip, entry] of loginAttempts) {
    if (now - entry.windowStart > RATE_LIMIT_WINDOW_MS) loginAttempts.delete(ip);
  }
}, 30 * 60 * 1000).unref();

function getClientIp(req) {
  return req.ip || req.socket?.remoteAddress || 'unknown';
}

// Returns minutes remaining if blocked, null if not blocked.
function checkLoginRateLimit(ip) {
  const now = Date.now();
  const entry = loginAttempts.get(ip);
  if (!entry || now - entry.windowStart > RATE_LIMIT_WINDOW_MS) return null;
  if (entry.failures >= RATE_LIMIT_MAX) {
    return Math.max(1, Math.ceil((RATE_LIMIT_WINDOW_MS - (now - entry.windowStart)) / 60000));
  }
  return null;
}

function recordLoginFailure(ip) {
  const now = Date.now();
  const entry = loginAttempts.get(ip);
  if (!entry || now - entry.windowStart > RATE_LIMIT_WINDOW_MS) {
    loginAttempts.set(ip, { failures: 1, windowStart: now });
  } else {
    entry.failures += 1;
  }
}

function clearLoginFailures(ip) {
  loginAttempts.delete(ip);
}

function buildHomeUserSelectionKey(mainToken, userId) {
  return crypto.createHash('sha256')
    .update(String(mainToken || ''))
    .update('\0')
    .update(String(userId || ''))
    .digest('hex');
}

function getHomeUserSelectionEntry(selectionKey) {
  const entry = homeUserSelections.get(selectionKey);
  if (!entry) return null;
  const age = Date.now() - Number(entry.completedAt || entry.startedAt || 0);
  if (age > HOME_USER_SELECTION_TTL_MS) {
    homeUserSelections.delete(selectionKey);
    return null;
  }
  return entry;
}

function rememberHomeUserSelection(selectionKey, promise) {
  const entry = {
    startedAt: Date.now(),
    promise,
    result: null,
  };
  homeUserSelections.set(selectionKey, entry);
  promise.then((result) => {
    const current = homeUserSelections.get(selectionKey);
    if (!current || current.promise !== promise) return;
    current.result = result;
    current.completedAt = Date.now();
    delete current.promise;
  }).catch(() => {
    const current = homeUserSelections.get(selectionKey);
    if (current && current.promise === promise) homeUserSelections.delete(selectionKey);
  });
  return entry;
}

function completeHomeUserSelectionResponse(res, result) {
  const authMode = String(result?.authMode || 'redirect').trim().toLowerCase();
  const redirectTarget = String(result?.redirectTarget || '/overview').trim() || '/overview';
  if (authMode === 'popup') {
    return res.render('plex-auth-complete', {
      title: 'Plex Login Complete',
      redirectTarget,
    });
  }
  return res.redirect(redirectTarget);
}

function rememberPendingHomeSession(req, mainToken, homeUsers) {
  const sessionId = crypto.randomBytes(18).toString('hex');
  pendingPlexHomeSessions.set(sessionId, {
    mainToken: String(mainToken || '').trim(),
    homeUsers: Array.isArray(homeUsers) ? homeUsers : [],
    issuedAt: Date.now(),
  });
  if (req?.session) {
    req.session.pendingHomeSessionId = sessionId;
    delete req.session.pendingHomeUsers;
    delete req.session.pendingHomeUsersAt;
  }
  return sessionId;
}

function clearPendingHomeSessionCookie(req) {
  if (!req?.session) return;
  delete req.session.pendingHomeSessionId;
  delete req.session.pendingHomeUserId;
  delete req.session.pendingHomeUsers;
  delete req.session.pendingHomeUsersAt;
}

// Rate limiting for POST /setup — 5 failures per 15 min per IP
const setupAttempts = new Map();
const SETUP_RATE_LIMIT_MAX = 5;

setInterval(() => {
  const now = Date.now();
  for (const [ip, entry] of setupAttempts) {
    if (now - entry.windowStart > RATE_LIMIT_WINDOW_MS) setupAttempts.delete(ip);
  }
}, 30 * 60 * 1000).unref();

setInterval(() => {
  const now = Date.now();
  for (const [selectionKey, entry] of homeUserSelections) {
    const age = now - Number(entry?.completedAt || entry?.startedAt || 0);
    if (age > HOME_USER_SELECTION_TTL_MS) homeUserSelections.delete(selectionKey);
  }
}, 60 * 1000).unref();

setInterval(() => {
  const now = Date.now();
  for (const [sessionId, entry] of pendingPlexHomeSessions) {
    const age = now - Number(entry?.issuedAt || 0);
    if (age > HOME_USER_PENDING_MAX_AGE_MS) pendingPlexHomeSessions.delete(sessionId);
  }
}, 60 * 1000).unref();

function checkSetupRateLimit(ip) {
  const now = Date.now();
  const entry = setupAttempts.get(ip);
  if (!entry || now - entry.windowStart > RATE_LIMIT_WINDOW_MS) return null;
  if (entry.failures >= SETUP_RATE_LIMIT_MAX) {
    return Math.max(1, Math.ceil((RATE_LIMIT_WINDOW_MS - (now - entry.windowStart)) / 60000));
  }
  return null;
}

function recordSetupFailure(ip) {
  const now = Date.now();
  const entry = setupAttempts.get(ip);
  if (!entry || now - entry.windowStart > RATE_LIMIT_WINDOW_MS) {
    setupAttempts.set(ip, { failures: 1, windowStart: now });
  } else {
    entry.failures += 1;
  }
}

// Rate limiting for GET /api/plex/pin/status — 120 requests per 5 min per IP
const plexPinStatusAttempts = new Map();
const PLEX_PIN_STATUS_RATE_MAX = 120;
const PLEX_PIN_STATUS_WINDOW_MS = 5 * 60 * 1000;

setInterval(() => {
  const now = Date.now();
  for (const [ip, entry] of plexPinStatusAttempts) {
    if (now - entry.windowStart > PLEX_PIN_STATUS_WINDOW_MS) plexPinStatusAttempts.delete(ip);
  }
}, 10 * 60 * 1000).unref();

function checkPlexPinStatusRateLimit(ip) {
  const now = Date.now();
  const entry = plexPinStatusAttempts.get(ip);
  if (!entry || now - entry.windowStart > PLEX_PIN_STATUS_WINDOW_MS) return null;
  if (entry.count >= PLEX_PIN_STATUS_RATE_MAX) {
    return Math.max(1, Math.ceil((PLEX_PIN_STATUS_WINDOW_MS - (now - entry.windowStart)) / 60000));
  }
  return null;
}

function recordPlexPinStatusRequest(ip) {
  const now = Date.now();
  const entry = plexPinStatusAttempts.get(ip);
  if (!entry || now - entry.windowStart > PLEX_PIN_STATUS_WINDOW_MS) {
    plexPinStatusAttempts.set(ip, { count: 1, windowStart: now });
  } else {
    entry.count += 1;
  }
}

// Exported for testing only
export function resetLoginAttempts() { loginAttempts.clear(); }
export { checkLoginRateLimit, recordLoginFailure, clearLoginFailures };

function normalizePostLoginRedirectPath(value, fallback = '/overview') {
  const raw = String(value || '').trim();
  if (!raw) return fallback;
  if (!raw.startsWith('/') || raw.startsWith('//')) return fallback;
  const normalized = raw;
  const lowerPath = normalized.split('?')[0].toLowerCase();
  if (['/login', '/logout', '/setup', '/auth/plex'].includes(lowerPath)) return fallback;
  return normalized;
}

function setPostLoginRedirect(req, value) {
  try {
    if (!req?.session) return;
    req.session.postLoginRedirect = normalizePostLoginRedirectPath(value, '/overview');
  } catch (err) {
    /* ignore session write failures */
  }
}

function consumePostLoginRedirect(req, fallback = '/overview') {
  try {
    const next = normalizePostLoginRedirectPath(req?.session?.postLoginRedirect, fallback);
    if (req?.session) delete req.session.postLoginRedirect;
    return next;
  } catch (err) {
    return fallback;
  }
}

function normalizePlexHomeFlag(value) {
  if (typeof value === 'boolean') return value;
  if (typeof value === 'number') return value > 0;
  const raw = String(value || '').trim().toLowerCase();
  if (!raw) return false;
  if (['1', 'true', 'yes', 'on'].includes(raw)) return true;
  if (['0', 'false', 'no', 'off'].includes(raw)) return false;
  return Boolean(raw);
}

function firstPlexHomeValue(...values) {
  for (const value of values) {
    const raw = String(value || '').trim();
    if (raw) return raw;
  }
  return '';
}

function resolvePlexHomeThumbUrl(value) {
  const raw = String(value || '').trim();
  if (!raw) return '';
  if (/^https?:\/\//i.test(raw)) return raw;
  if (raw.startsWith('//')) return `https:${raw}`;
  if (raw.startsWith('/')) return `https://plex.tv${raw}`;
  return raw;
}

function buildAuthorizedPlexHomeThumbUrl(value, token) {
  const resolved = resolvePlexHomeThumbUrl(value);
  const authToken = String(token || '').trim();
  if (!resolved || !authToken) return resolved;
  try {
    const url = new URL(resolved);
    if (!url.searchParams.get('X-Plex-Token')) url.searchParams.set('X-Plex-Token', authToken);
    return url.toString();
  } catch (_err) {
    return resolved;
  }
}

function resolvePublicPlexHomeThumbUrl(value) {
  const resolved = resolvePlexHomeThumbUrl(value);
  if (!resolved) return '';
  try {
    const url = new URL(resolved);
    const host = String(url.hostname || '').trim().toLowerCase();
    const hasToken = Boolean(String(url.searchParams.get('X-Plex-Token') || '').trim());
    const isPlexHost = host === 'plex.tv' || host.endsWith('.plex.tv');
    if (!isPlexHost || hasToken) return '';
    return url.toString();
  } catch (_err) {
    return '';
  }
}

function normalizePlexHomeIdentityList(user) {
  return [
    user?.title,
    user?.username,
    user?.email,
    String(user?.id || ''),
    String(user?.uuid || ''),
  ]
    .map((value) => String(value || '').trim())
    .filter(Boolean);
}

function parsePlexUserThumbEntries(xmlText) {
  const blocks = String(xmlText || '').match(/<User\b[^>]*\/>|<User\b[^>]*>[\s\S]*?<\/User>/g) || [];
  return blocks.map((block) => {
    const tagMatch = block.match(/<User\b[^>]*>/);
    if (!tagMatch) return null;
    const attrs = {};
    tagMatch[0].replace(/(\w+)="([^"]*)"/g, (_m, key, value) => {
      attrs[key] = value;
      return '';
    });
    return {
      id: String(attrs.id || attrs.uuid || '').trim(),
      uuid: String(attrs.uuid || '').trim(),
      username: String(attrs.username || '').trim(),
      email: String(attrs.email || '').trim(),
      title: String(attrs.title || '').trim(),
      thumb: firstPlexHomeValue(attrs.thumb, attrs.avatar, attrs.avatarUrl, attrs.avatar_url, attrs.thumbUrl, attrs.image),
    };
  }).filter(Boolean);
}

async function enrichPendingPlexHomeUsers(homeUsers, mainToken) {
  const list = Array.isArray(homeUsers) ? homeUsers : [];
  if (!list.length) return [];
  if (list.every((user) => String(user?.thumb || '').trim())) return list;
  try {
    const res = await fetch('https://plex.tv/api/users', {
      method: 'GET',
      headers: { Accept: 'application/xml', 'X-Plex-Token': mainToken, ...plexHeaders() },
    });
    if (!res.ok) return list;
    const xmlText = await res.text();
    const thumbByKey = new Map();
    parsePlexUserThumbEntries(xmlText).forEach((entry) => {
      const thumb = String(entry?.thumb || '').trim();
      if (!thumb) return;
      normalizePlexHomeIdentityList(entry).forEach((value) => {
        const key = String(value || '').trim().toLowerCase();
        if (!key || thumbByKey.has(key)) return;
        thumbByKey.set(key, thumb);
      });
    });
    return list.map((user) => {
      const existingThumb = String(user?.thumb || '').trim();
      if (existingThumb) return user;
      const matchedThumb = normalizePlexHomeIdentityList(user)
        .map((value) => thumbByKey.get(String(value || '').trim().toLowerCase()))
        .find(Boolean) || '';
      return matchedThumb ? { ...user, thumb: matchedThumb } : user;
    });
  } catch (_err) {
    return list;
  }
}

function serializePendingPlexHomeUsers(homeUsers) {
  if (!Array.isArray(homeUsers)) return [];
  return homeUsers
    .map((user) => {
      const id = String(user?.uuid || user?.id || '').trim();
      if (!id) return null;
      return {
        id,
        title: String(user?.title || user?.username || 'User').trim() || 'User',
        thumb: firstPlexHomeValue(user?.thumb, user?.avatar, user?.avatarUrl, user?.avatar_url, user?.thumbUrl, user?.image),
        protected: normalizePlexHomeFlag(
          user?.protected ?? user?.restricted ?? user?.hasPassword ?? user?.pinRequired ?? user?.requiresPassword
        ),
        admin: normalizePlexHomeFlag(user?.admin ?? user?.homeAdmin ?? user?.owner ?? user?.isAdmin),
      };
    })
    .filter(Boolean);
}

export async function completePlexWizardTokenFetch(ctx, req, authToken) {
  const {
    loadConfig,
    saveConfig,
    fetchPlexResources,
    resolvePlexServerToken,
    resolvePlexMachineIdentifier,
    fetchPlexMusicLibraries,
    pushLog,
    safeMessage,
  } = ctx;

  const config = loadConfig();
  const plexCfg = (config?.plex && typeof config.plex === 'object') ? config.plex : {};
  const plexUrl = String(plexCfg.url || plexCfg.localUrl || plexCfg.remoteUrl || '').trim();
  if (!plexUrl) {
    return { ok: false, step: 2, message: 'Set your Plex server URL first, then fetch the token again.' };
  }

  try {
    const lookup = { machineId: plexCfg.machineId || '', plexUrl };
    const resources = await fetchPlexResources(authToken);
    const machineId = resolvePlexMachineIdentifier(resources, lookup) || String(plexCfg.machineId || '').trim();
    const serverToken = String(
      resolvePlexServerToken(resources, { machineId, plexUrl })
      || plexCfg.token
      || ''
    ).trim();

    if (!serverToken) {
      return {
        ok: false,
        step: 2,
        message: 'Could not resolve a Plex server token for this server. Sign in with the Plex server owner account.',
      };
    }

    let libraries = [];
    try {
      libraries = await fetchPlexMusicLibraries(plexUrl, serverToken);
    } catch (err) {
      saveConfig({
        ...config,
        mediaServer: { ...config.mediaServer, type: 'plex' },
        plex: {
          ...plexCfg,
          url: plexUrl,
          token: serverToken,
          machineId,
        },
      });
      pushLog({
        level: 'warn',
        app: 'wizard',
        action: 'plex.token-fetch.libraries.error',
        message: 'Plex token saved, but libraries could not be fetched: ' + safeMessage(err),
      });
      return {
        ok: false,
        step: 2,
        message: 'Plex token saved, but Curatorr could not fetch your music libraries yet. Check the server URL and try again.',
      };
    }

    saveConfig({
      ...config,
      mediaServer: { ...config.mediaServer, type: 'plex' },
      plex: {
        ...plexCfg,
        url: plexUrl,
        token: serverToken,
        machineId,
        availableLibraries: libraries,
      },
    });

    if (!libraries.length) {
      return {
        ok: false,
        step: 2,
        message: 'Plex token saved, but no music libraries were found. Add a music library in Plex first.',
      };
    }

    req.session.plexServerToken = serverToken;
    pushLog({
      level: 'info',
      app: 'wizard',
      action: 'plex.token-fetch.success',
      message: 'Plex token fetched from owner login and saved for the setup wizard.',
    });
    return {
      ok: true,
      step: 3,
      message: 'Plex connected. Token saved. Select the music libraries Curatorr should use.',
    };
  } catch (err) {
    pushLog({
      level: 'error',
      app: 'wizard',
      action: 'plex.token-fetch.error',
      message: safeMessage(err),
    });
    return {
      ok: false,
      step: 2,
      message: 'Could not fetch a Plex token: ' + safeMessage(err),
    };
  }
}

export function registerAuth(app, ctx) {
  const {
    loadConfig,
    saveConfig,
    hasLocalAdmin,
    resolveLocalUsers,
    serializeLocalUsers,
    verifyPassword,
    hashPassword,
    setSessionUser,
    updateUserLogins,
    resolvePublicBaseUrl,
    pushLog,
    buildAppApiUrl,
    exchangePinWithRetry,
    exchangePin,
    completePlexLogin,
    completePlexPasswordLogin,
    findPlexPasswordLogin,
    fetchPlexHomeUsers,
    fetchPlexResources,
    fetchPlexMusicLibraries,
    switchPlexHomeUser,
    resolvePlexServerToken,
    resolvePlexMachineIdentifier,
    safeMessage,
    PRODUCT,
    PLATFORM,
    DEVICE_NAME,
    CLIENT_ID,
    LOCAL_AUTH_MIN_PASSWORD,
    validateLocalPasswordStrength,
    db,
  } = ctx;

  function canUseWizardTokenFetch(req) {
    if (loadConfig()?.wizard?.completed) return false;
    return String(req.session?.user?.role || '').trim().toLowerCase() === 'admin';
  }

  app.get('/', (req, res) => {
    const user = req.session?.user || null;
    if (!user) return res.redirect('/login');
    return res.redirect('/overview');
  });

  app.get('/login', (req, res) => {
    const user = req.session?.user || null;
    if (user) return res.redirect(consumePostLoginRedirect(req, '/overview'));
    if (req.query?.next) setPostLoginRedirect(req, req.query.next);
    const config = loadConfig();
    if (!hasLocalAdmin(config)) return res.redirect('/setup');
    res.render('login', {
      title: 'Curatorr',
      product: PRODUCT,
      allowLocalLogin: true,
      mediaServerType: String(config?.mediaServer?.type || 'plex'),
      error: null,
      info: null,
    });
  });

  app.post('/login', (req, res) => {
    const user = req.session?.user || null;
    if (user) return res.redirect(consumePostLoginRedirect(req, '/overview'));
    if (req.body?.next) setPostLoginRedirect(req, req.body.next);

    const ip = getClientIp(req);
    const blockedMinutes = checkLoginRateLimit(ip);
    if (blockedMinutes !== null) {
      pushLog({ level: 'warn', app: 'system', action: 'login.ratelimit', message: `Rate limit reached from ${ip}.` });
      return res.status(429).render('login', {
        title: 'Curatorr',
        product: PRODUCT,
        allowLocalLogin: true,
        error: `Too many failed login attempts. Try again in ${blockedMinutes} minute${blockedMinutes === 1 ? '' : 's'}.`,
        info: null,
      });
    }

    const config = loadConfig();
    const users = resolveLocalUsers(config);
    if (!users.length) return res.redirect('/setup');
    const identifier = String(req.body?.username || '').trim();
    const password = String(req.body?.password || '');
    const match = users.find((entry) => {
      const username = String(entry.username || '').trim().toLowerCase();
      const email = String(entry.email || '').trim().toLowerCase();
      const candidate = identifier.toLowerCase();
      return candidate && (candidate === username || candidate === email);
    });

    // No local account with this name: try a password added to a Plex account.
    // A local account always takes precedence, and the two can't share a name.
    const plexMatch = !match ? findPlexPasswordLogin?.(config, identifier) : null;
    if (plexMatch && verifyPassword(password, plexMatch.entry)) {
      try {
        completePlexPasswordLogin(req, plexMatch);
      } catch (err) {
        if (err?.code !== 'disabled') throw err;
        return res.status(403).render('login', {
          title: 'Curatorr',
          product: PRODUCT,
          allowLocalLogin: true,
          error: 'This account is disabled.',
          info: null,
        });
      }
      clearLoginFailures(ip);
      return res.redirect(consumePostLoginRedirect(req, '/overview'));
    }

    if (!match || !verifyPassword(password, match)) {
      recordLoginFailure(ip);
      const nowBlocked = checkLoginRateLimit(ip);
      const suffix = nowBlocked !== null
        ? ` Too many failed attempts — try again in ${nowBlocked} minute${nowBlocked === 1 ? '' : 's'}.`
        : '';
      return res.status(401).render('login', {
        title: 'Curatorr',
        product: PRODUCT,
        allowLocalLogin: true,
        error: `Invalid username/email or password.${suffix}`,
        info: null,
      });
    }

    if (String(match.role || '').trim().toLowerCase() === 'disabled') {
      return res.status(403).render('login', {
        title: 'Curatorr',
        product: PRODUCT,
        allowLocalLogin: true,
        error: 'This account is disabled.',
        info: null,
      });
    }

    clearLoginFailures(ip);
    setSessionUser(req, match, 'local');
    const loginConfig = updateUserLogins(config, {
      identifier: match.email || match.username,
      curatorr: true,
    });
    if (loginConfig !== config) saveConfig(loginConfig);
    return res.redirect(consumePostLoginRedirect(req, '/overview'));
  });

  app.get('/setup', (req, res) => {
    const user = req.session?.user || null;
    if (user) return res.redirect('/overview');
    const config = loadConfig();
    if (hasLocalAdmin(config)) return res.redirect('/login');
    res.render('setup', {
      title: 'Curatorr Setup',
      minPassword: LOCAL_AUTH_MIN_PASSWORD,
      error: null,
      values: {
        username: '',
        email: '',
      },
    });
  });

  app.post('/setup', (req, res) => {
    const user = req.session?.user || null;
    if (user) return res.redirect('/overview');
    const config = loadConfig();
    if (hasLocalAdmin(config)) return res.redirect('/login');

    const ip = getClientIp(req);
    const setupBlocked = checkSetupRateLimit(ip);
    if (setupBlocked !== null) {
      return res.status(429).render('setup', {
        title: 'Curatorr Setup',
        minPassword: LOCAL_AUTH_MIN_PASSWORD,
        error: `Too many failed attempts. Try again in ${setupBlocked} minute${setupBlocked === 1 ? '' : 's'}.`,
        values: { username: '', email: '' },
      });
    }

    const username = String(req.body?.username || '').trim();
    const email = String(req.body?.email || '').trim();
    const password = String(req.body?.password || '');
    const confirm = String(req.body?.confirmPassword || '');
    const values = { username, email };

    if (!username) {
      recordSetupFailure(ip);
      return res.status(400).render('setup', {
        title: 'Curatorr Setup',
        minPassword: LOCAL_AUTH_MIN_PASSWORD,
        error: 'Username is required.',
        values,
      });
    }
    if (!email || !email.includes('@')) {
      recordSetupFailure(ip);
      return res.status(400).render('setup', {
        title: 'Curatorr Setup',
        minPassword: LOCAL_AUTH_MIN_PASSWORD,
        error: 'A valid email is required.',
        values,
      });
    }
    const passwordStrengthError = validateLocalPasswordStrength(password);
    if (passwordStrengthError) {
      recordSetupFailure(ip);
      return res.status(400).render('setup', {
        title: 'Curatorr Setup',
        minPassword: LOCAL_AUTH_MIN_PASSWORD,
        error: passwordStrengthError,
        values,
      });
    }
    if (password !== confirm) {
      recordSetupFailure(ip);
      return res.status(400).render('setup', {
        title: 'Curatorr Setup',
        minPassword: LOCAL_AUTH_MIN_PASSWORD,
        error: 'Passwords do not match.',
        values,
      });
    }

    const users = resolveLocalUsers(config);
    const exists = users.find((entry) => String(entry.username || '').toLowerCase() === username.toLowerCase());
    if (exists) {
      recordSetupFailure(ip);
      return res.status(400).render('setup', {
        title: 'Curatorr Setup',
        minPassword: LOCAL_AUTH_MIN_PASSWORD,
        error: 'Username already exists.',
        values,
      });
    }

    const salt = crypto.randomBytes(16).toString('hex');
    const passwordHash = hashPassword(password, salt);
    const newUser = {
      username,
      email,
      role: 'admin',
      passwordHash,
      salt,
      avatar: '',
      createdBy: 'setup',
      setupAccount: true,
      systemCreated: true,
      createdAt: new Date().toISOString(),
    };

    const nextConfig = { ...config, users: serializeLocalUsers([...users, newUser]) };
    saveConfig(nextConfig);
    setSessionUser(req, newUser, 'local');
    if (!nextConfig.wizard?.completed) return res.redirect('/wizard');
    return res.redirect('/overview');
  });

  app.get('/auth/plex', async (req, res) => {
    try {
      const popupRequested = String(req.query?.popup || '').trim() === '1';
      const requestedPurpose = String(req.query?.purpose || '').trim().toLowerCase();
      // The wizard token fetch overwrites the server's Plex token, so it is only
      // honoured for the admin while the server wizard is still in progress.
      const authPurpose = requestedPurpose === 'wizard-server-token' && !canUseWizardTokenFetch(req)
        ? ''
        : requestedPurpose;
      if (req.query?.next) setPostLoginRedirect(req, req.query.next);
      // Always use the request's actual Host header for the callback URL so the
      // forwardUrl matches the origin the browser is accessing from.  This keeps
      // the session cookie in scope when Plex redirects back.  Fall back to the
      // configured public base URL only when no Host header is present.
      const reqProto = (String(req.headers?.['x-forwarded-proto'] || '').split(',')[0].trim()) || req.protocol || 'http';
      const reqHost  = (String(req.headers?.['x-forwarded-host'] || '').split(',')[0].trim()) || req.get('host') || '';
      const authBaseUrl = reqHost ? `${reqProto}://${reqHost}` : resolvePublicBaseUrl(req);
      // Generate a per-flow nonce to protect the callback against login CSRF.
      // Stored in session; client embeds it in forwardUrl; we verify on callback.
      const plexState = crypto.randomBytes(20).toString('hex');
      if (req.session) {
        req.session.plexState = plexState;
        req.session.pinIssuedAt = null; // reset any stale pin from a previous flow
        req.session.pinId = null;
        req.session.plexAuthMode = popupRequested ? 'popup' : 'redirect';
        req.session.plexAuthPurpose = authPurpose;
      }
      pushLog({
        level: 'info',
        app: 'plex',
        action: 'login.start',
        message: 'Plex login started.',
        meta: null,
      });
      return res.render('plex-auth', {
        title: 'Plex Login',
        callbackUrl: buildAppApiUrl(authBaseUrl, 'oauth/callback').toString(),
        plexState,
        client: {
          id: CLIENT_ID,
          product: PRODUCT,
          platform: PLATFORM,
          deviceName: DEVICE_NAME,
        },
      });
    } catch (err) {
      pushLog({
        level: 'error',
        app: 'plex',
        action: 'login.start',
        message: safeMessage(err) || 'Plex login failed.',
      });
      return res.status(500).send(`Login failed: ${safeMessage(err)}`);
    }
  });

  app.post('/api/plex/pin', (req, res) => {
    try {
      const pinId = String(req.body?.pinId || '').trim();
      if (!isValidPlexPinId(pinId)) return res.status(400).json({ error: 'Invalid pinId.' });
      req.session.pinId = pinId;
      req.session.pinIssuedAt = Date.now();
      return res.json({ ok: true });
    } catch (err) {
      return res.status(500).json({ error: safeMessage(err) || 'Failed to store PIN.' });
    }
  });

  app.get('/oauth/callback', async (req, res) => {
    try {
      // ── Session / CSRF check ───────────────────────────────────────────────
      // Plex's auth SPA does not forward arbitrary query params through forwardUrl,
      // so we cannot use a state-in-URL round-trip. Instead we verify that this
      // session legitimately started a Plex login (plexState was set by /auth/plex).
      // Primary CSRF protection: sessionPin must match queryPin (below).
      const sessionState = String(req.session?.plexState || '').trim();
      if (!sessionState) {
        pushLog({
          level: 'warn',
          app: 'plex',
          action: 'login.callback',
          message: 'Plex callback rejected: no active login session.',
        });
        return res.status(400).send('No active login session. Please start the login again.');
      }

      // ── PIN validation ─────────────────────────────────────────────────────
      // Session is authoritative; query-string pinId is not accepted.
      const pinId = String(req.session?.pinId || '').trim();

      if (!isValidPlexPinId(pinId)) {
        pushLog({ level: 'error', app: 'plex', action: 'login.callback', message: 'Missing or invalid PIN.' });
        return res.status(400).send('Missing PIN session. Start login again.');
      }

      // ── PIN expiry check ───────────────────────────────────────────────────
      const issuedAt = Number(req.session?.pinIssuedAt || 0);
      if (!issuedAt || Date.now() - issuedAt > PIN_MAX_AGE_MS) {
        pushLog({ level: 'warn', app: 'plex', action: 'login.callback', message: 'Plex PIN expired.' });
        return res.status(400).send('Login session expired. Please start the login again.');
      }

      // ── Exchange PIN for token ─────────────────────────────────────────────
      const pinResult = await exchangePinWithRetry(pinId);
      const authToken = pinResult?.token || null;
      if (!authToken) {
        pushLog({
          level: 'error',
          app: 'plex',
          action: 'login.callback',
          message: 'Plex login not completed.',
          meta: {
            pinId: String(pinId || ''),
            attempts: pinResult?.attempts || 0,
            lastError: pinResult?.error || '',
          },
        });
        return res.status(401).send('Plex login not completed. Try again.');
      }

      const authPurpose = String(req.session?.plexAuthPurpose || '').trim().toLowerCase();
      if (authPurpose === 'wizard-server-token' && canUseWizardTokenFetch(req)) {
        const result = await completePlexWizardTokenFetch({
          loadConfig,
          saveConfig,
          fetchPlexResources,
          resolvePlexServerToken,
          resolvePlexMachineIdentifier,
          fetchPlexMusicLibraries,
          pushLog,
          safeMessage,
        }, req, authToken);
        if (req.session) {
          req.session.serverWizardNotice = {
            type: result.ok ? 'info' : 'error',
            message: result.message,
          };
          req.session.plexState = null;
          req.session.pinId = null;
          req.session.pinIssuedAt = null;
          delete req.session.plexAuthMode;
          delete req.session.plexAuthPurpose;
        }
        return res.redirect(consumePostLoginRedirect(req, `/wizard?step=${result.step}`));
      }

      // ── Check for Plex Home users ──────────────────────────────────────────
      let homeUsers = [];
      try {
        homeUsers = await fetchPlexHomeUsers(authToken);
      } catch (_err) {
        // Non-fatal: if home users can't be fetched, fall through to normal login
      }

      if (homeUsers.length > 1) {
        const pendingHomeUsers = await enrichPendingPlexHomeUsers(
          serializePendingPlexHomeUsers(homeUsers),
          authToken
        );
        // Store home-user selection state server-side to keep the session cookie small.
        rememberPendingHomeSession(req, authToken, pendingHomeUsers);
        // Clean up PIN/state (preserve plexAuthMode and postLoginRedirect)
        req.session.plexState = null;
        req.session.pinId = null;
        req.session.pinIssuedAt = null;
        pushLog({ level: 'info', app: 'plex', action: 'login.homeusers', message: `Plex home: ${homeUsers.length} users found, showing selection.` });
        return res.redirect('/auth/plex/home-users');
      }

      await completePlexLogin(req, authToken);
      const authMode = String(req.session?.plexAuthMode || 'redirect').trim().toLowerCase();
      if (req.session) delete req.session.plexAuthMode;
      const redirectTarget = consumePostLoginRedirect(req, '/overview');
      if (authMode === 'popup') {
        return res.render('plex-auth-complete', {
          title: 'Plex Login Complete',
          redirectTarget,
        });
      }
      return res.redirect(redirectTarget);
    } catch (err) {
      pushLog({
        level: 'error',
        app: 'plex',
        action: 'login.callback',
        message: safeMessage(err) || 'Plex login callback failed.',
      });
      const status = err?.status || 500;
      res.status(status).send(`Login failed: ${safeMessage(err)}`);
    }
  });

  // Popup completion checks must not exchange a PIN or write a stale session
  // cookie over the profile selected in the popup.
  app.get('/api/plex/session/status', (req, res) => {
    res.set('Cache-Control', 'no-store');
    return res.json({
      ok: Boolean(req.session?.user),
      redirect: normalizePostLoginRedirectPath(req.query?.next, '/overview'),
    });
  });

  app.get('/api/plex/pin/status', async (req, res) => {
    try {
      const redirectFallback = normalizePostLoginRedirectPath(req.query?.next, '/overview');
      const ip = getClientIp(req);
      const plexPinBlocked = checkPlexPinStatusRateLimit(ip);
      if (plexPinBlocked !== null) {
        return res.status(429).json({ error: `Too many requests. Try again in ${plexPinBlocked} minute${plexPinBlocked === 1 ? '' : 's'}.` });
      }
      recordPlexPinStatusRequest(ip);

      if (req.session?.user) {
        return res.json({ ok: true, redirect: redirectFallback });
      }

      const pinId = String(req.session?.pinId || '').trim();
      if (!isValidPlexPinId(pinId)) return res.status(400).json({ error: 'Missing pinId.' });

      const issuedAt = Number(req.session?.pinIssuedAt || 0);
      if (issuedAt && Date.now() - issuedAt > PIN_MAX_AGE_MS) {
        return res.status(400).json({ error: 'PIN expired.' });
      }

      // If the home-users selection flow is already in progress (set by /oauth/callback),
      // don't touch the session — let the popup window complete it.
      if (validatePendingHomeSession(req)) return res.json({ ok: false });

      const authToken = await exchangePin(pinId);
      if (!authToken) return res.json({ ok: false });

      // Check for Plex Home users — same logic as /oauth/callback — so the poll
      // doesn't bypass home-user selection and log the user in as the main admin.
      let homeUsers = [];
      try { homeUsers = await fetchPlexHomeUsers(authToken); } catch (_err) { /* non-fatal */ }
      if (homeUsers.length > 1) {
        // Home-user selection is required; the popup will handle it.
        // Return ok:false so the login page keeps waiting.
        return res.json({ ok: false });
      }

      await completePlexLogin(req, authToken);
      return res.json({ ok: true, redirect: consumePostLoginRedirect(req, redirectFallback) });
    } catch (err) {
      const status = err?.status || 500;
      return res.status(status).json({ error: safeMessage(err) || 'PIN status check failed.' });
    }
  });

  // ─── Plex Home User flow ─────────────────────────────────────────────────────

  // Rate limiting for home user PIN attempts — 5 failures per 15 min per IP
  const homeUserPinAttempts = new Map();
  const HOME_USER_PIN_RATE_MAX = 5;

  setInterval(() => {
    const now = Date.now();
    for (const [ip, entry] of homeUserPinAttempts) {
      if (now - entry.windowStart > RATE_LIMIT_WINDOW_MS) homeUserPinAttempts.delete(ip);
    }
  }, 30 * 60 * 1000).unref();

  function checkHomeUserPinRateLimit(ip) {
    const now = Date.now();
    const entry = homeUserPinAttempts.get(ip);
    if (!entry || now - entry.windowStart > RATE_LIMIT_WINDOW_MS) return null;
    if (entry.failures >= HOME_USER_PIN_RATE_MAX) {
      return Math.max(1, Math.ceil((RATE_LIMIT_WINDOW_MS - (now - entry.windowStart)) / 60000));
    }
    return null;
  }

  function recordHomeUserPinFailure(ip) {
    const now = Date.now();
    const entry = homeUserPinAttempts.get(ip);
    if (!entry || now - entry.windowStart > RATE_LIMIT_WINDOW_MS) {
      homeUserPinAttempts.set(ip, { failures: 1, windowStart: now });
    } else {
      entry.failures += 1;
    }
  }

  function validatePendingHomeSession(req, explicitSessionId = '') {
    const sessionId = String(explicitSessionId || req.session?.pendingHomeSessionId || '').trim();
    if (!sessionId) return null;
    const entry = pendingPlexHomeSessions.get(sessionId);
    if (!entry) {
      if (!explicitSessionId) clearPendingHomeSessionCookie(req);
      return null;
    }
    const issuedAt = Number(entry.issuedAt || 0);
    if (issuedAt && Date.now() - issuedAt > HOME_USER_PENDING_MAX_AGE_MS) {
      pendingPlexHomeSessions.delete(sessionId);
      if (!explicitSessionId) clearPendingHomeSessionCookie(req);
      return null;
    }
    const mainToken = String(entry.mainToken || '').trim();
    const homeUsers = Array.isArray(entry.homeUsers) ? entry.homeUsers : [];
    if (!mainToken || !homeUsers.length) {
      if (!explicitSessionId) clearPendingHomeSessionCookie(req);
      return null;
    }
    return { mainToken, homeUsers, sessionId };
  }

  app.get('/auth/plex/home-users', (req, res) => {
    const pending = validatePendingHomeSession(req);
    if (!pending) {
      req.session = null;
      return res.redirect('/login');
    }
    const homeUsers = pending.homeUsers.map((entry) => {
      const thumb = String(entry?.thumb || '').trim();
      return {
        ...entry,
        publicThumbUrl: resolvePublicPlexHomeThumbUrl(thumb),
        proxyThumbUrl: `/auth/plex/home-users/avatar/${encodeURIComponent(pending.sessionId)}/${encodeURIComponent(String(entry?.id || ''))}`,
      };
    });
    return res.render('plex-home-users', {
      title: "Who's watching?",
      pendingSessionId: pending.sessionId,
      homeUsers,
    });
  });

  async function handlePlexHomeAvatarRequest(req, res, explicitSessionId = '') {
    try {
      const pending = validatePendingHomeSession(req, explicitSessionId);
      if (!pending) return res.status(404).end();
      const userId = String(req.params?.id || '').trim();
      if (!userId) return res.status(404).end();
      let user = pending.homeUsers.find((entry) => String(entry?.id || '') === userId);
      if (!String(user?.thumb || '').trim()) {
        const enrichedHomeUsers = await enrichPendingPlexHomeUsers(pending.homeUsers, pending.mainToken);
        const pendingEntry = pendingPlexHomeSessions.get(pending.sessionId);
        if (pendingEntry) pendingEntry.homeUsers = enrichedHomeUsers;
        user = enrichedHomeUsers.find((entry) => String(entry?.id || '') === userId) || user;
      }
      const thumbUrl = buildAuthorizedPlexHomeThumbUrl(user?.thumb, pending.mainToken);
      if (!thumbUrl) return res.status(404).end();

      const imageRes = await fetch(thumbUrl, {
        method: 'GET',
        headers: {
          Accept: 'image/*,*/*;q=0.8',
          'X-Plex-Token': pending.mainToken,
          ...plexHeaders(),
        },
      });
      if (!imageRes.ok) return res.status(imageRes.status || 404).end();

      const contentType = String(imageRes.headers.get('content-type') || '').trim() || 'image/jpeg';
      const cacheControl = String(imageRes.headers.get('cache-control') || '').trim() || 'private, max-age=300';
      const buffer = Buffer.from(await imageRes.arrayBuffer());
      res.set('Content-Type', contentType);
      res.set('Cache-Control', cacheControl);
      return res.send(buffer);
    } catch (_err) {
      return res.status(404).end();
    }
  }

  app.get('/auth/plex/home-users/avatar/:id', async (req, res) => handlePlexHomeAvatarRequest(req, res));
  app.get('/auth/plex/home-users/avatar/:sessionId/:id', async (req, res) => {
    const explicitSessionId = String(req.params?.sessionId || '').trim();
    return handlePlexHomeAvatarRequest(req, res, explicitSessionId);
  });

  app.post('/auth/plex/home-users/select', async (req, res) => {
    try {
      const currentSource = String(req.session?.user?.source || '').trim().toLowerCase();
      if (req.session?.user && currentSource && currentSource !== 'local') return res.redirect('/overview');

      const pending = validatePendingHomeSession(req);
      if (!pending) {
        return res.redirect('/login');
      }
      const { mainToken, homeUsers } = pending;

      const userId = String(req.body?.userId || '').trim();
      const selectedUser = userId ? homeUsers.find((u) => String(u.uuid || u.id || '') === userId) : null;
      if (!selectedUser) return res.redirect('/auth/plex/home-users');

      if (selectedUser.protected) {
        req.session.pendingHomeUserId = userId;
        return res.redirect('/auth/plex/home-users/pin');
      }

      const selectionKey = buildHomeUserSelectionKey(mainToken, userId);
      const existingSelection = getHomeUserSelectionEntry(selectionKey);
      if (existingSelection?.result) {
        return completeHomeUserSelectionResponse(res, existingSelection.result);
      }
      if (existingSelection?.promise) {
        const result = await existingSelection.promise;
        return completeHomeUserSelectionResponse(res, result);
      }

      const authMode = String(req.session?.plexAuthMode || 'redirect').trim().toLowerCase();
      const selectionPromise = (async () => {
        // Admin (home owner) already authenticated — use main token directly.
        // Non-admin without PIN: switch using uuid.
        const homeUserToken = selectedUser.admin
          ? mainToken
          : await switchPlexHomeUser(mainToken, userId, null);
        await completePlexLogin(req, homeUserToken);
        req.session.plexMainToken = mainToken;
        if (req.session) {
          clearPendingHomeSessionCookie(req);
          delete req.session.plexAuthMode;
        }
        return {
          authMode,
          redirectTarget: consumePostLoginRedirect(req, '/overview'),
        };
      })();
      rememberHomeUserSelection(selectionKey, selectionPromise);
      const result = await selectionPromise;
      return completeHomeUserSelectionResponse(res, result);
    } catch (err) {
      pushLog({ level: 'error', app: 'plex', action: 'login.homeuser.select', message: safeMessage(err) || 'Home user selection failed.' });
      return res.status(err?.status || 500).send(`Login failed: ${safeMessage(err)}`);
    }
  });

  app.get('/auth/plex/home-users/pin', (req, res) => {
    const pending = validatePendingHomeSession(req);
    if (!pending) {
      req.session = null;
      return res.redirect('/login');
    }
    const pendingHomeUserId = String(req.session?.pendingHomeUserId || '').trim();
    const selectedUser = pendingHomeUserId
      ? pending.homeUsers.find((u) => String(u.uuid || u.id || '') === pendingHomeUserId)
      : null;
    if (!selectedUser) return res.redirect('/auth/plex/home-users');

    return res.render('plex-home-pin', {
      title: 'Enter PIN',
      user: {
        id: pendingHomeUserId,
        sessionId: pending.sessionId,
        title: selectedUser.title,
        thumb: selectedUser.thumb || null,
        publicThumbUrl: resolvePublicPlexHomeThumbUrl(selectedUser.thumb),
        proxyThumbUrl: `/auth/plex/home-users/avatar/${encodeURIComponent(pending.sessionId)}/${encodeURIComponent(pendingHomeUserId)}`,
      },
      error: null,
    });
  });

  app.post('/auth/plex/home-users/pin', async (req, res) => {
    try {
      const ip = getClientIp(req);
      const blockedMinutes = checkHomeUserPinRateLimit(ip);
      if (blockedMinutes !== null) {
        return res.status(429).send(`Too many PIN attempts. Try again in ${blockedMinutes} minute${blockedMinutes === 1 ? '' : 's'}.`);
      }

      const pending = validatePendingHomeSession(req);
      if (!pending) {
        req.session = null;
        return res.redirect('/login');
      }
      const { mainToken, homeUsers } = pending;

      const pendingHomeUserId = String(req.session?.pendingHomeUserId || '').trim();
      const selectedUser = pendingHomeUserId
        ? homeUsers.find((u) => String(u.uuid || u.id || '') === pendingHomeUserId)
        : null;
      if (!selectedUser) return res.redirect('/auth/plex/home-users');

      const pin = String(req.body?.pin || '').trim();
      const userRenderData = {
        id: pendingHomeUserId,
        sessionId: pending.sessionId,
        title: selectedUser.title,
        thumb: selectedUser.thumb || null,
        publicThumbUrl: resolvePublicPlexHomeThumbUrl(selectedUser.thumb),
        proxyThumbUrl: `/auth/plex/home-users/avatar/${encodeURIComponent(pending.sessionId)}/${encodeURIComponent(pendingHomeUserId)}`,
      };

      if (!pin) {
        return res.render('plex-home-pin', { title: 'Enter PIN', user: userRenderData, error: 'PIN is required.' });
      }

      let homeUserToken;
      try {
        homeUserToken = await switchPlexHomeUser(mainToken, pendingHomeUserId, pin);
      } catch (err) {
        if (err?.status === 401) {
          recordHomeUserPinFailure(ip);
          const nowBlocked = checkHomeUserPinRateLimit(ip);
          const suffix = nowBlocked !== null
            ? ` Too many failed attempts — try again in ${nowBlocked} minute${nowBlocked === 1 ? '' : 's'}.`
            : '';
          return res.status(401).render('plex-home-pin', {
            title: 'Enter PIN',
            user: userRenderData,
            error: `Incorrect PIN.${suffix}`,
          });
        }
        throw err;
      }

      const authMode = String(req.session?.plexAuthMode || 'redirect').trim().toLowerCase();
      if (req.session) {
        clearPendingHomeSessionCookie(req);
        delete req.session.plexAuthMode;
      }
      await completePlexLogin(req, homeUserToken);
      req.session.plexMainToken = mainToken;

      const redirectTarget = consumePostLoginRedirect(req, '/overview');
      if (authMode === 'popup') return res.render('plex-auth-complete', { title: 'Plex Login Complete', redirectTarget });
      return res.redirect(redirectTarget);
    } catch (err) {
      pushLog({ level: 'error', app: 'plex', action: 'login.homeuser.pin', message: safeMessage(err) || 'Home user PIN login failed.' });
      return res.status(err?.status || 500).send(`Login failed: ${safeMessage(err)}`);
    }
  });

  // ─── Jellyfin / Emby auth ────────────────────────────────────────────────────
  //
  // Unlike Plex, Jellyfin and Emby use a direct username+password form rather than
  // an OAuth popup. The password is validated against the media server API and is
  // never stored — only the returned API key is kept in config (already done in wizard).
  // Here we just authenticate the user for this session.

  async function handleMediaServerLogin(req, res, serverType) {
    const serverLabel = serverType === 'navidrome' ? 'Navidrome' : (serverType === 'jellyfin' ? 'Jellyfin' : 'Emby');
    const ip = getClientIp(req);
    const blockedMinutes = checkLoginRateLimit(ip);
    if (blockedMinutes !== null) {
      return res.status(429).render(`${serverType}-login`, {
        title: `${serverLabel} Sign In`,
        error: `Too many failed login attempts. Try again in ${blockedMinutes} minute${blockedMinutes === 1 ? '' : 's'}.`,
      });
    }

    const config = loadConfig();
    const serverCfg = config[serverType] || {};
    const { url: serverUrl, apiKey } = serverCfg;
    if (!serverUrl || !apiKey) {
      return res.status(400).render(`${serverType}-login`, {
        title: `${serverLabel} Sign In`,
        error: `${serverLabel} is not configured. Contact your administrator.`,
      });
    }

    const username = String(req.body?.username || '').trim();
    const password = String(req.body?.password || '');
    if (!username || !password) {
      return res.status(400).render(`${serverType}-login`, {
        title: `${serverLabel} Sign In`,
        error: 'Username and password are required.',
      });
    }

    let authResult;
    try {
      const { getAdapter } = await import('../services/media-servers/index.js');
      const adapter = getAdapter(serverType);
      authResult = await adapter.authenticate(serverUrl, username, password);
    } catch (err) {
      recordLoginFailure(ip);
      const nowBlocked = checkLoginRateLimit(ip);
      const suffix = nowBlocked !== null ? ` Too many failed attempts — try again in ${nowBlocked} minute${nowBlocked === 1 ? '' : 's'}.` : '';
      return res.status(401).render(`${serverType}-login`, {
        title: `${serverLabel} Sign In`,
        error: `Invalid username or password.${suffix}`,
      });
    }

    clearLoginFailures(ip);

    const { userId } = authResult;
    req.session.user = {
      username,
      email: '',
      avatar: '',
      avatarFallback: '/icons/user-profile.svg',
      role: 'member',
      source: serverType,
      serverId: userId,
    };
    req.session.viewRole = null;
    req.session.previewUserId = null;

    // Route first-time users to the personal wizard
    try {
      const { getUserPreferences } = await import('../db.js');
      const prefs = getUserPreferences(db, username);
      if (!prefs.userWizardCompleted) req.session.postLoginRedirect = '/wizard/user';
    } catch (_err) { /* non-fatal */ }

    let identityConfig = config;
    if (serverType === 'navidrome') {
      const { saveUserCredential } = await import('../services/media-servers/navidrome.js');
      identityConfig = { ...config, navidrome: { ...config.navidrome, apiKey: saveUserCredential(config.navidrome.apiKey, authResult.token) } };
    }
    const loginConfig = updateUserLogins(identityConfig, { identifier: username, curatorr: true });
    if (loginConfig !== config) saveConfig(loginConfig);

    pushLog({ level: 'info', app: serverType, action: 'login.success', message: `${serverLabel} login successful.`, meta: { user: username } });
    return res.redirect(consumePostLoginRedirect(req, '/overview'));
  }

  app.get('/auth/jellyfin', (req, res) => {
    if (req.session?.user) return res.redirect(consumePostLoginRedirect(req, '/overview'));
    const config = loadConfig();
    if (String(config?.mediaServer?.type || 'plex') !== 'jellyfin') return res.redirect('/login');
    return res.render('jellyfin-login', { title: 'Jellyfin Sign In', error: null });
  });

  app.post('/auth/jellyfin', async (req, res) => {
    if (req.session?.user) return res.redirect(consumePostLoginRedirect(req, '/overview'));
    const config = loadConfig();
    if (String(config?.mediaServer?.type || 'plex') !== 'jellyfin') return res.redirect('/login');
    return handleMediaServerLogin(req, res, 'jellyfin');
  });

  app.get('/auth/emby', (req, res) => {
    if (req.session?.user) return res.redirect(consumePostLoginRedirect(req, '/overview'));
    const config = loadConfig();
    if (String(config?.mediaServer?.type || 'plex') !== 'emby') return res.redirect('/login');
    return res.render('emby-login', { title: 'Emby Sign In', error: null });
  });

  app.post('/auth/emby', async (req, res) => {
    if (req.session?.user) return res.redirect(consumePostLoginRedirect(req, '/overview'));
    const config = loadConfig();
    if (String(config?.mediaServer?.type || 'plex') !== 'emby') return res.redirect('/login');
    return handleMediaServerLogin(req, res, 'emby');
  });


  app.get('/auth/navidrome', (req, res) => {
    if (req.session?.user) return res.redirect(consumePostLoginRedirect(req, '/overview'));
    const config = loadConfig();
    if (String(config?.mediaServer?.type || 'plex') !== 'navidrome') return res.redirect('/login');
    return res.render('navidrome-login', { title: 'Navidrome Sign In', error: null });
  });

  app.post('/auth/navidrome', async (req, res) => {
    if (req.session?.user) return res.redirect(consumePostLoginRedirect(req, '/overview'));
    const config = loadConfig();
    if (String(config?.mediaServer?.type || 'plex') !== 'navidrome') return res.redirect('/login');
    return handleMediaServerLogin(req, res, 'navidrome');
  });

  const logoutHandler = (req, res) => {
    const user = req.session?.user || {};
    pushLog({
      level: 'info',
      app: 'system',
      action: 'logout',
      message: 'User logged out.',
      meta: { user: user.username || user.email || '' },
    });
    req.session = null;
    return res.redirect('/');
  };

  app.post('/logout', logoutHandler);
  app.get('/logout', (_req, res) => {
    return res.status(405).send('Method Not Allowed. Use POST /logout.');
  });
}
