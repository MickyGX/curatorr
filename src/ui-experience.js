// Presentation preference only. Authentication, data scope and permissions are unchanged.
export function uiExperience(req, res, next) {
  const requested = req.method === 'GET' && ['classic', 'next'].includes(req.query?.ui) ? req.query.ui : '';
  const stored = String(req.headers.cookie || '').split(';').map(value => value.trim()).find(value => value.startsWith('curatorr_ui='))?.slice('curatorr_ui='.length);
  const selected = requested || (stored === 'classic' ? 'classic' : 'next');
  res.locals.uiNext = selected === 'next';
  if (requested) res.cookie('curatorr_ui', requested, { maxAge: 31536000000, sameSite: 'lax', httpOnly: true, secure: Boolean(req.secure) });
  const url = new URL(req.originalUrl || '/', 'http://curatorr.local');
  url.searchParams.set('ui', res.locals.uiNext ? 'classic' : 'next');
  res.locals.uiToggleUrl = url.pathname + url.search;
  next();
}
